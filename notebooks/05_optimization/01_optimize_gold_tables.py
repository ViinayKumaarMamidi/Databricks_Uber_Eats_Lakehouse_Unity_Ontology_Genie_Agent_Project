# Databricks notebook source
# This notebook applies Databricks table optimizations to the trusted serving layer.
# Permission-sensitive commands are wrapped so Free Edition users can still complete
# the pipeline when a feature is unavailable in their workspace.
# Run it as a separate maintenance task after the gold tables have been created; it is
# not part of the recurring bronze-to-gold ingestion job.

# COMMAND ----------

# The job can supply a dev or prod catalog. This value is interpolated into the SQL
# statements below so the same maintenance notebook can target either environment.
dbutils.widgets.text("catalog", "ue_marketplace_lakehouse_dev", "Unity Catalog catalog")
catalog = dbutils.widgets.get("catalog")

# These commands are meant for initial setup or an explicit maintenance run, not for
# every incremental ingestion run. Predictive Optimization, once enabled, lets
# Databricks manage future maintenance where the workspace supports it.
optimization_statements = [
    # Configure liquid-clustering keys for common fact_order filters. ALTER TABLE sets
    # the layout strategy; OPTIMIZE below performs an initial data-file rewrite.
    f"ALTER TABLE {catalog}.gold.fact_order CLUSTER BY (order_date, city_id, merchant_id)",
    # Optimize delivery lookups by date, city, and courier.
    f"ALTER TABLE {catalog}.gold.fact_delivery CLUSTER BY (delivery_date, city_id, courier_id)",
    # Optimize payment lookups by payment date and merchant surrogate key.
    f"ALTER TABLE {catalog}.gold.fact_payment CLUSTER BY (payment_date, merchant_sk)",
    # Optimize daily merchant reporting by its date and merchant grouping columns.
    f"ALTER TABLE {catalog}.gold.agg_merchant_daily_performance CLUSTER BY (order_date, merchant_id)",
    # OPTIMIZE rewrites files for compaction and, for clustered tables, clustering.
    # These explicit commands request initial maintenance on the selected tables.
    f"OPTIMIZE {catalog}.gold.fact_order",
    f"OPTIMIZE {catalog}.gold.fact_delivery",
    f"OPTIMIZE {catalog}.gold.fact_payment",
    f"OPTIMIZE {catalog}.gold.agg_merchant_daily_performance",
    # Enable automatic maintenance where the workspace, table type, and permissions
    # support it. The list is intentionally explicit; not every table is included.
    f"ALTER TABLE {catalog}.gold.fact_order ENABLE PREDICTIVE OPTIMIZATION",
    f"ALTER TABLE {catalog}.gold.fact_delivery ENABLE PREDICTIVE OPTIMIZATION",
    f"ALTER TABLE {catalog}.gold.agg_merchant_daily_performance ENABLE PREDICTIVE OPTIMIZATION",
    # UniForm generates Iceberg-compatible metadata for the same underlying Delta data
    # files. Column mapping and the IcebergCompatV2 table feature are prerequisites.
    f"""
ALTER TABLE {catalog}.gold.fact_order SET TBLPROPERTIES (
  'delta.columnMapping.mode' = 'name',
  'delta.enableIcebergCompatV2' = 'true',
  'delta.universalFormat.enabledFormats' = 'iceberg'
)
""",
    f"""
ALTER TABLE {catalog}.gold.agg_merchant_daily_performance SET TBLPROPERTIES (
  'delta.columnMapping.mode' = 'name',
  'delta.enableIcebergCompatV2' = 'true',
  'delta.universalFormat.enabledFormats' = 'iceberg'
)
""",
]

# COMMAND ----------

# Execute commands one at a time. A rejected statement is logged and skipped, but does
# not stop later statements in this list.
for statement in optimization_statements:
    try:
        # Free Edition feature availability can vary. Skipping rejected statements keeps
        # the project runnable while still showing the production-grade commands.
        print(f"Running: {statement}")
        spark.sql(statement)
    except Exception as exc:
        print(f"Skipped optimization statement because the workspace rejected it: {exc}")

# Show row counts for three key serving tables as a lightweight post-run inventory.
# These counts do not prove that clustering, predictive optimization, or UniForm worked.
display(
    spark.sql(
        f"""
SELECT 'fact_order' AS table_name, count(*) AS rows FROM {catalog}.gold.fact_order
UNION ALL
SELECT 'fact_delivery' AS table_name, count(*) AS rows FROM {catalog}.gold.fact_delivery
UNION ALL
SELECT 'agg_merchant_daily_performance' AS table_name, count(*) AS rows
FROM {catalog}.gold.agg_merchant_daily_performance
"""
    )
)
