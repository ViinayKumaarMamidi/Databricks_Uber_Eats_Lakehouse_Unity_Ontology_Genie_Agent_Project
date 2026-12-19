# Databricks notebook source
# Bronze ingestion uses Auto Loader in incremental batch mode. Each dataset has its own
# checkpoint and schema tracking directory so re-execution does not duplicate rows.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "ue_marketplace_lakehouse_dev", "Unity Catalog catalog")
catalog = dbutils.widgets.get("catalog")

# The job passes the target catalog at runtime. All volume paths are derived from that
# catalog so the same notebook works for dev and prod deployments.
landing_root = f"/Volumes/{catalog}/bronze/landing_volume"
checkpoint_root = f"/Volumes/{catalog}/bronze/checkpoint_volume"
schema_root = f"/Volumes/{catalog}/bronze/schema_volume"

# JSON feeds represent operational events and snapshots. Each dataset is processed
# independently to isolate schema evolution and checkpoint state.
json_datasets = [
    "orders",
    "order_events",
    "order_items",
    "refunds",
    "ratings",
    "courier_locations",
    "support_tickets",
    "merchant_snapshots",
    "customer_snapshots",
    "courier_snapshots",
    "menu_item_snapshots",
]

# Payments intentionally use CSV to demonstrate that Auto Loader can support
# dataset-specific file formats inside the same workflow.
csv_datasets = ["payments"]

# COMMAND ----------

def ingest_json_dataset(dataset_name: str) -> None:
    """Ingest one JSON source dataset into a raw Delta table."""

    # Each dataset has a dedicated checkpoint. Once a file is committed, a later
    # workflow run will skip it and process only newly uploaded date folders.
    source_path = f"{landing_root}/{dataset_name}"
    target_table = f"{catalog}.bronze.{dataset_name}_raw"
    checkpoint_path = f"{checkpoint_root}/autoloader/{dataset_name}" #This path is used to store the checkpoint information for the streaming ingestion process. It allows the ingestion job to keep track of which files have already been processed, ensuring that only new files are ingested in subsequent runs.
    schema_path = f"{schema_root}/autoloader/{dataset_name}" #This path is used to store the inferred schema for the JSON files being ingested. It allows the ingestion job to maintain a consistent schema across multiple runs, even if new fields are added or existing fields change types in the source data.

    raw_df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", schema_path)
        .option("cloudFiles.inferColumnTypes", "true") #This option enables automatic inference of column data types based on the content of the JSON files. It allows the schema to evolve as new fields are added or existing fields change types, without requiring manual intervention.
        # `addNewColumns` handles late-arriving fields such as app_version without
        # requiring a manual bronze table rebuild.
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns") #This option allows the schema of the target Delta table to evolve by adding new columns when they are detected in the incoming JSON files. It enables the ingestion process to adapt to changes in the source data without requiring manual schema updates or table rebuilds.
        # Malformed or unexpected payload fragments are preserved for investigation
        # instead of being silently dropped.
        .option("rescuedDataColumn", "_rescued_data") # This column will contain any malformed JSON records that could not be parsed.
        .load(source_path)
        .withColumn("_ingest_ts", F.current_timestamp()) #This column will contain the timestamp when the record was ingested into the bronze table.
        .withColumn("_source_file", F.col("_metadata.file_path")) #This column will contain the path of the source file from which the record was ingested.
        .withColumn("_source_dataset", F.lit(dataset_name)) #This column will contain the name of the source dataset from which the record was ingested.
    )

    (
        raw_df.writeStream.option("checkpointLocation", checkpoint_path)
        # availableNow gives incremental batch behavior: run until current files are
        # consumed, then stop. It is not a continuously running streaming job.
        .trigger(availableNow=True) #This trigger option will process all available files in the source directory and then stop the stream. It is useful for batch processing of data that arrives in discrete batches rather than a continuous stream.
        .toTable(target_table) #This method will write the streaming DataFrame to a Delta table specified by the target_table variable. The table will be created if it does not exist, and new data will be appended to the existing table if it does exist.
    )


def ingest_csv_dataset(dataset_name: str) -> None:
    """Ingest one CSV source dataset into a raw Delta table."""

    # CSV ingestion follows the same checkpoint pattern as JSON so re-execution is
    # deterministic across both source formats.
    source_path = f"{landing_root}/{dataset_name}"
    target_table = f"{catalog}.bronze.{dataset_name}_raw"
    checkpoint_path = f"{checkpoint_root}/autoloader/{dataset_name}"
    schema_path = f"{schema_root}/autoloader/{dataset_name}"

    raw_df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", schema_path)
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .option("rescuedDataColumn", "_rescued_data")
        .load(source_path)
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_source_dataset", F.lit(dataset_name))
    )

    (
        raw_df.writeStream.option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .toTable(target_table)
    )


# COMMAND ----------

for dataset in json_datasets:
    # Databricks executes these source ingestions sequentially inside this notebook.
    # Parallelism is controlled at the job-task level when separate notebooks/tasks are
    # declared in the bundle.
    ingest_json_dataset(dataset)

for dataset in csv_datasets:
    ingest_csv_dataset(dataset)

# COMMAND ----------

display(
    spark.sql(
        f"""
            SELECT table_schema, table_name
            FROM {catalog}.information_schema.tables
            WHERE table_schema = 'bronze'
            ORDER BY table_name
        """
        )
)
