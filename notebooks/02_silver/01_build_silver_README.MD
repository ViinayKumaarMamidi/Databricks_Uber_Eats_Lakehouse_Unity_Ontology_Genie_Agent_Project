# Build Silver Tables - Beginner's Guide

This guide explains [`01_build_silver.py`](./01_build_silver.py), a Databricks notebook that reads raw bronze tables, standardizes selected fields, removes duplicate versions of records, and merges the resulting data into silver Delta tables.

The notebook uses a combination of:

- PySpark DataFrames and shared Python transformations.
- Spark SQL temporary views and `MERGE`.
- Unity Catalog names built from a runtime `catalog` parameter.

## What the notebook does

```text
Bronze raw tables
       |
       | cast / normalize / deduplicate
       v
Temporary Spark views
       |
       | Delta MERGE by business key
       v
Silver tables
```

Bronze retains ingested source data. Silver gives downstream quality checks and gold transformations more consistent columns, types, and record keys.

This notebook is a **batch notebook**, not a streaming query. It reads the bronze tables with `spark.table()` and does not filter by `batch_date` or use a streaming checkpoint. Its merge logic inserts new keys and updates keys already in silver. The source transformations can therefore read the bronze table contents again on a later run.

## Databricks notebook environment and catalog

The `# COMMAND ----------` markers divide the Python file into cells when Databricks displays it as a notebook. `dbutils.widgets.text` creates a notebook parameter named `catalog`; `dbutils.widgets.get` reads the value. The default is `ue_marketplace_lakehouse_dev`, while a job can pass another catalog.

The notebook also locates the project folder and adds likely project directories to `sys.path`. Python uses `sys.path` to find importable packages. This is needed so the notebook can import the shared code from:

[`../../src/uber_eats_lakehouse/silver_transforms.py`](../../src/uber_eats_lakehouse/silver_transforms.py)

The notebook expects a Databricks environment with `spark`, `dbutils`, and `display` available.

## Input and output tables

All tables use the selected catalog and the `bronze` or `silver` schema:

| Bronze input | Silver output | Main record key |
|---|---|---|
| `orders_raw` | `orders` | `event_id` |
| `order_events_raw` | `order_status_events` | `event_id` |
| `order_items_raw` | `order_items` | `order_id`, `line_number` |
| `payments_raw` | `payments` | `payment_id` |
| `merchant_snapshots_raw` | `merchant_changes` | `merchant_id`, `effective_from_ts` |
| `customer_snapshots_raw` | `customer_changes` | `customer_id`, `effective_from_ts` |
| `courier_snapshots_raw` | `courier_changes` | `courier_id`, `effective_from_ts` |
| `menu_item_snapshots_raw` | `menu_item_changes` | `menu_item_id`, `effective_from_ts` |
| `refunds_raw` | `refunds` | `refund_id` |
| `ratings_raw` | `ratings` | `rating_id` |
| `support_tickets_raw` | `support_tickets` | `ticket_id` |
| `courier_locations_raw` | `courier_locations` | `courier_id`, `order_id`, `event_ts` |

For example, with the development catalog, the orders table is:

```text
ue_marketplace_lakehouse_dev.silver.orders
```

## The main processing steps

### 1. Import the shared transformations

The notebook imports `clean_orders`, `clean_order_items`, and `clean_payments` from the project's silver transformation module. Keeping these transformations in regular Python functions lets the project test them locally as well as use them in Databricks.

Those functions use PySpark's DataFrame API:

- `spark.table("catalog.schema.table")` creates a DataFrame that represents a table.
- `select`, `withColumn`, `cast`, and `to_timestamp` describe column transformations.
- DataFrame operations are generally **lazy**: Spark builds a query plan and runs it when an action or a write/merge needs results.

The shared functions apply explicit output types and keep the latest ingested copy:

- **Orders:** fills optional fields (`app_version`, `order_surface`, and `_rescued_data`) with null when older bronze data does not contain them; casts fields to stable string, timestamp, decimal, and integer types; keeps the latest `_ingest_ts` per `event_id`.
- **Order items:** casts the order-line fields, including `quantity` to integer and prices to `DECIMAL(12,2)`; keeps the latest `_ingest_ts` per `(order_id, line_number)`.
- **Payments:** casts money fields to `DECIMAL(12,2)` and timestamps to timestamp; keeps the latest `_ingest_ts` per `payment_id`.

The full column-by-column logic is in `silver_transforms.py`, and focused tests are in [`../../tests/test_silver_transforms.py`](../../tests/test_silver_transforms.py).

### 2. Create temporary views

The notebook registers transformed DataFrames with `createOrReplaceTempView`, and SQL blocks use `CREATE OR REPLACE TEMP VIEW`. A temporary view:

- Gives a DataFrame a name that Spark SQL can query.
- Exists only in the current Spark session; it is not a permanent table.
- Does not by itself write or materialize the data.

The views are intermediate results that the merge helper reads.

### 3. Standardize and deduplicate event feeds with SQL

For `order_events`, the SQL explicitly casts identifiers/status/actor fields to strings, converts `event_ts` with `to_timestamp`, and carries `_ingest_ts` and `_source_file` forward. It then uses:

```sql
QUALIFY row_number() OVER (
  PARTITION BY event_id
  ORDER BY _ingest_ts DESC
) = 1
```

The window function numbers rows separately for each `event_id`, newest ingestion timestamp first. `QUALIFY` filters the result of that window calculation, leaving row number 1 for each event.

Snapshot feeds use the same pattern with a different grain: `(natural key, effective_from_ts)`. The notebook converts `effective_ts` to `effective_from_ts`, then keeps the latest ingested version for each entity at each effective time. It writes these as `*_changes` tables; the later gold SCD Type 2 processing uses the changes to build historical dimension records.

Refunds, ratings, and support tickets use their own record identifiers (`refund_id`, `rating_id`, and `ticket_id`) to select the most recently ingested row. They use `SELECT *`, so their source columns are retained rather than individually cast in this notebook.

Courier location telemetry explicitly casts coordinates and speed to `DOUBLE`, battery percentage to `INT`, and event time to a timestamp. It keeps one row per `(courier_id, order_id, event_ts)`, the intended grain of a location point.

**Important:** these window rules sort by `_ingest_ts`, not by the business event time. If two versions of the same key have identical `_ingest_ts` values, there is no secondary tie-breaker, so which tied row is selected is not specified.

### 4. Create a target table on its first run

`merge_view_into_table` calls `table_exists` to check whether the target table is present. If not, it runs:

```sql
CREATE TABLE <target> USING DELTA AS
SELECT * FROM <temporary_view> WHERE 1 = 0
```

`WHERE 1 = 0` returns no rows. The statement creates an empty Delta table using the temporary view's column names and data types. The next step can then merge rows into it.

The existence check uses `spark.table(...).limit(1).count()`. A Spark action such as `count()` executes a query; it is not just a declaration of a DataFrame plan. The helper catches any exception and returns `False`, so a permissions or connectivity problem can also be interpreted as "table not found." If table creation then fails, inspect the creation error to find the actual cause.

### 5. Upsert rows with Delta `MERGE`

The helper builds a matching condition from the key columns and executes:

```sql
MERGE INTO <target> t
USING <temporary_view> s
ON <key match>
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

- `t` is an alias for the existing target table; `s` is an alias for the source view.
- The keys determine whether a source row matches an existing silver row.
- `UPDATE SET *` replaces all target columns for a match.
- `INSERT *` adds a new row when there is no match.
- `<=>` is Spark SQL's null-safe equality operator. Unlike `=`, it treats two null values as equal.

The helper assumes source and target columns are compatible for the `*` update/insert actions. The merge does not delete target rows that are missing from the source.

The business key is chosen separately for each table. For example, an order item uses the composite key `(order_id, line_number)` because one order can contain multiple lines. A snapshot change table includes `effective_from_ts` so changes for different effective times remain distinct.

## PySpark and Spark SQL concepts used

### DataFrame versus table

A Spark DataFrame is a distributed, schema-aware description of data and transformations. It is not the same thing as a saved table. `spark.table(...)` reads a table into a DataFrame; transformations build a plan; the `MERGE` is where the result is written into the silver Delta table.

### DataFrame API versus SQL

The shared functions use the PySpark DataFrame API, while several other transforms are written as Spark SQL strings passed to `spark.sql()`. Both approaches execute on Spark. SQL is useful here for visible `QUALIFY` and window logic; the DataFrame API is useful for reusable, unit-tested transformations.

### Window functions and deduplication

`row_number()` assigns a sequence within each `PARTITION BY` group. `ORDER BY _ingest_ts DESC` makes the newest ingested row number 1. The notebook keeps only that row to resolve repeated versions of a key.

This is a "latest ingested version wins" rule. It is not the same as selecting the latest business event time. If ingestion timestamps tie for the same key, add an additional stable ordering column if deterministic tie resolution is required.

### `CAST`, `to_timestamp`, and decimal types

- `CAST(... AS STRING/INT/DOUBLE)` converts values into a declared type.
- `to_timestamp(...)` parses a value into Spark's timestamp type.
- `DECIMAL(12,2)` represents fixed-precision amounts with 12 total digits and 2 digits after the decimal point. It is preferable to binary floating-point types for monetary values.

Explicit types make silver output more predictable for downstream joins, data-quality rules, and aggregations. A value that cannot be converted may become null or produce an error depending on the expression, input, and runtime settings; inspect the output and job error when casts behave unexpectedly.

### Natural keys and grain

A **key** identifies which source records refer to the same entity or event. The **grain** describes what one row represents. For example:

- `event_id`: one order event.
- `(order_id, line_number)`: one line item within one order.
- `(courier_id, order_id, event_ts)`: one courier location point for an order at a particular event time.
- `(entity_id, effective_from_ts)`: one version/change point for an entity.

Choosing a key that is too broad can collapse different records; a key that is too narrow can leave duplicates.

## Run and inspect the notebook

Run the notebook with a catalog that has the required bronze tables and permissions. When invoked by a bundle job, the job passes the catalog parameter. A manual run uses the widget's development default unless it is changed.

At the end, `SHOW TABLES IN <catalog>.silver` lists the tables in the silver schema, and Databricks `display(...)` renders the result in the notebook UI. This confirms which silver tables are visible; it does not validate row counts, data quality, or correctness of every transformation.

## Troubleshooting and review checklist

- Confirm the selected catalog and the required bronze input tables exist.
- Confirm the notebook's execution identity can read bronze and create/update silver tables.
- If an import fails, check that the bundle/local project root and `src` directory were added to `sys.path`.
- If an output is missing, find the first failed notebook command; execution stops when an uncaught error occurs.
- If a duplicate row survives, verify that the configured key matches the intended grain and that `_ingest_ts` values distinguish the versions.
- If a `MERGE` fails, compare source-view and target-table schemas, especially when `UPDATE SET *` or `INSERT *` is used.
- Remember that this notebook does not filter a specific `batch_date`; it reads from the bronze tables and applies the defined key-based deduplication and merge logic.

