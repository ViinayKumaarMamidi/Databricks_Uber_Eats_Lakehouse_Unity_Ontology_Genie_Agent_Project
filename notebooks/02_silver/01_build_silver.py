# Databricks notebook source
# Silver tables standardize datatypes, remove exact duplicates, and expose conformed
# business entities. The core order, payment, and order-item transforms live in
# src/ so local Spark tests validate the same logic deployed to Databricks.
# The remaining transformations are expressed as Spark SQL below so their table
# definitions and deduplication rules are visible in this notebook.

# COMMAND ----------

# `sys.path` controls where Python looks for importable modules. `Path` helps build
# filesystem paths without manually joining path strings.
import sys
from pathlib import Path

# A widget lets a job provide the catalog at runtime; the default supports a manual
# development run from the Databricks notebook UI.
dbutils.widgets.text("catalog", "ue_marketplace_lakehouse_dev", "Unity Catalog catalog")
catalog = dbutils.widgets.get("catalog")

# Bundle deployment uploads notebooks under the workspace bundle folder. The next few
# lines derive that uploaded project root so imports work from Databricks UI runs and
# bundle-triggered job runs.
# `notebookPath()` returns this notebook's workspace path. Prefixing `/Workspace` turns
# it into a filesystem path that Python's `Path` class can inspect.
workspace_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
workspace_file = Path(f"/Workspace{workspace_path}")
# This notebook is nested under the project root; parents[2] walks up two directories
# from the notebook file to find that root.
project_root = workspace_file.parents[2]

# Add likely project locations to Python's import search path. This allows the shared
# transformation module to be imported whether the notebook is bundle-deployed or run
# from a local Databricks workspace folder.
for candidate in [str(project_root), str(project_root / "src"), str(Path.cwd()), str(Path.cwd() / "src")]:
    # The fallback entries support local Databricks notebook testing where the current
    # working directory can differ from the bundle workspace path.
    if candidate not in sys.path:
        sys.path.append(candidate)

# Reuse the transformations that are also covered by local Spark unit tests.
from uber_eats_lakehouse.silver_transforms import clean_order_items, clean_orders, clean_payments

# COMMAND ----------

def table_exists(table_name: str) -> bool:
    """Check whether a table exists without relying on workspace-specific catalog APIs."""

    # Querying a single row is slower than metadata lookup, but it works consistently
    # across Free Edition workspace variations and keeps the notebook portable.
    try:
        # spark.table resolves the fully qualified table name; count() is an action,
        # so Spark executes a small query rather than merely building a lazy plan.
        spark.table(table_name).limit(1).count()
        return True
    except Exception:
        # Any exception is treated as "not found" here, including errors unrelated to
        # existence (for example permissions). If the later CREATE TABLE fails, inspect
        # that failure rather than assuming the target was simply absent.
        return False


def merge_view_into_table(view_name: str, target_table: str, key_columns: list[str]) -> None:
    """Create a Delta target if needed, then merge rows from a temp view."""

    # A temporary view supplies the output column names and data types. `WHERE 1 = 0`
    # creates the Delta table with that schema but copies no rows on the first run.
    if not table_exists(target_table):
        spark.sql(f"CREATE TABLE {target_table} USING DELTA AS SELECT * FROM {view_name} WHERE 1 = 0")

    # Build one equality condition per key column. SQL `<=>` is null-safe equality:
    # two NULL key values compare as equal, unlike ordinary `=`.
    join_expr = " AND ".join([f"t.{column} <=> s.{column}" for column in key_columns])
    spark.sql(
        f"""
MERGE INTO {target_table} t
USING {view_name} s
ON {join_expr}
-- Replace every target column when a matching business key already exists.
WHEN MATCHED THEN UPDATE SET *
-- Add every source column when the key is new.
WHEN NOT MATCHED THEN INSERT *
"""
    )

# COMMAND ----------

# The shared function casts fields to the silver contract and keeps the latest ingested
# record for each event_id. The result is a Spark DataFrame, not a persisted table yet.
clean_orders(spark.table(f"{catalog}.bronze.orders_raw")).createOrReplaceTempView("v_orders_clean")
# Registering the DataFrame as a temporary SQL view makes it available to the merge
# helper for this Spark session; the view itself is not a permanent table.
merge_view_into_table("v_orders_clean", f"{catalog}.silver.orders", ["event_id"])

# COMMAND ----------

# Standardize order-event fields with SQL. `cast` sets explicit string types, while
# `to_timestamp` converts the source event time into Spark's timestamp type.
spark.sql(
    f"""
CREATE OR REPLACE TEMP VIEW v_order_events_clean AS
SELECT
  cast(event_id AS STRING) AS event_id,
  cast(order_id AS STRING) AS order_id,
  cast(status AS STRING) AS status,
  to_timestamp(event_ts) AS event_ts,
  cast(actor_type AS STRING) AS actor_type,
  _ingest_ts,
  _source_file
FROM {catalog}.bronze.order_events_raw
-- Keep the most recently ingested copy of each event_id.
QUALIFY row_number() OVER (PARTITION BY event_id ORDER BY _ingest_ts DESC) = 1
"""
)
# Event streams are standardized in SQL here because the logic is simple and keeping it
# visible in the notebook helps readers compare raw and refined shapes.
merge_view_into_table("v_order_events_clean", f"{catalog}.silver.order_status_events", ["event_id"])

# COMMAND ----------

# The shared function casts item fields (including fixed-precision prices) and keeps
# the latest version of each order line, identified by order_id plus line_number.
clean_order_items(spark.table(f"{catalog}.bronze.order_items_raw")).createOrReplaceTempView(
    "v_order_items_clean"
)
merge_view_into_table("v_order_items_clean", f"{catalog}.silver.order_items", ["order_id", "line_number"])

# COMMAND ----------

# Standardize payment money and timestamp fields, then keep the newest ingested version
# for each payment_id before merging it into the silver table.
clean_payments(spark.table(f"{catalog}.bronze.payments_raw")).createOrReplaceTempView("v_payments_clean")
merge_view_into_table("v_payments_clean", f"{catalog}.silver.payments", ["payment_id"])

# COMMAND ----------

# These feeds are periodic snapshots. The loop describes four similar transformations
# as data instead of repeating nearly identical SQL blocks:
#   source_name = bronze input table suffix
#   target_name = silver table and temporary-view suffix
#   natural_key = business identifier for the entity
for source_name, target_name, natural_key in [
    ("merchant_snapshots_raw", "merchant_changes", "merchant_id"),
    ("customer_snapshots_raw", "customer_changes", "customer_id"),
    ("courier_snapshots_raw", "courier_changes", "courier_id"),
    ("menu_item_snapshots_raw", "menu_item_changes", "menu_item_id"),
]:
    # Snapshot feeds become silver change tables. Gold SCD2 logic consumes these
    # changes and decides whether a new historical dimension row is needed.
    # Convert the snapshot's effective time and keep the latest ingested copy for each
    # entity/effective-time pair. `QUALIFY` filters after the window row number is made.
    spark.sql(
        f"""
CREATE OR REPLACE TEMP VIEW v_{target_name} AS
SELECT
  *,
  to_timestamp(effective_ts) AS effective_from_ts
FROM {catalog}.bronze.{source_name}
QUALIFY row_number() OVER (
  PARTITION BY {natural_key}, to_timestamp(effective_ts)
  ORDER BY _ingest_ts DESC
) = 1
"""
    )
    # The merge key includes effective_from_ts so different historical change points
    # for the same entity remain separate rows.
    merge_view_into_table(f"v_{target_name}", f"{catalog}.silver.{target_name}", [natural_key, "effective_from_ts"])

# COMMAND ----------

# Refunds, ratings, and support tickets are sparse event feeds. For each, the loop uses
# its own identifier to select the latest-ingested copy and merge it into silver.
for source_name, target_name, key_column in [
    ("refunds_raw", "refunds", "refund_id"),
    ("ratings_raw", "ratings", "rating_id"),
    ("support_tickets_raw", "support_tickets", "ticket_id"),
]:
    # Sparse exception feeds use straightforward latest-record merges by their own
    # source identifiers.
    # `SELECT *` preserves the source columns; QUALIFY removes older copies with the
    # same refund_id, rating_id, or ticket_id.
    spark.sql(
        f"""
CREATE OR REPLACE TEMP VIEW v_{target_name} AS
SELECT *
FROM {catalog}.bronze.{source_name}
QUALIFY row_number() OVER (PARTITION BY {key_column} ORDER BY _ingest_ts DESC) = 1
"""
    )
    merge_view_into_table(f"v_{target_name}", f"{catalog}.silver.{target_name}", [key_column])

# Courier locations are telemetry points. Cast coordinates and measurements to numeric
# types, then retain one latest-ingested row per courier/order/event timestamp.
spark.sql(
    f"""
CREATE OR REPLACE TEMP VIEW v_courier_locations AS
SELECT
  cast(courier_id AS STRING) AS courier_id,
  cast(order_id AS STRING) AS order_id,
  to_timestamp(event_ts) AS event_ts,
  cast(latitude AS DOUBLE) AS latitude,
  cast(longitude AS DOUBLE) AS longitude,
  cast(speed_mph AS DOUBLE) AS speed_mph,
  cast(battery_pct AS INT) AS battery_pct,
  _ingest_ts,
  _source_file
FROM {catalog}.bronze.courier_locations_raw
-- This three-column key identifies a telemetry point at its intended grain.
QUALIFY row_number() OVER (
  PARTITION BY courier_id, order_id, to_timestamp(event_ts)
  ORDER BY _ingest_ts DESC
) = 1
"""
)
# Courier telemetry has a naturally high row count, so silver keeps only clean typed
# points at the finest grain. Gold will aggregate this for efficient analysis.
merge_view_into_table(
    "v_courier_locations",
    f"{catalog}.silver.courier_locations",
    ["courier_id", "order_id", "event_ts"],
)

# COMMAND ----------

# `SHOW TABLES` lists tables in this catalog's silver schema. `display` renders the
# resulting DataFrame in the Databricks notebook UI for a quick completion check.
display(spark.sql(f"SHOW TABLES IN {catalog}.silver"))
