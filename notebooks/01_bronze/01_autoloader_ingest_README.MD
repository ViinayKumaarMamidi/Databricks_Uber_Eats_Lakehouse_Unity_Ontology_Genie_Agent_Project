# Auto Loader Bronze Ingestion — Beginner's Guide

This guide explains [`01_autoloader_ingest.py`](./01_autoloader_ingest.py), a Databricks notebook that reads marketplace source files from a Unity Catalog volume and writes them to raw tables in the bronze layer.

## What this notebook does

The notebook uses Databricks Auto Loader to discover and incrementally process JSON and CSV files. It writes the input records to bronze Delta tables and adds metadata that helps identify when and where each record was ingested.

```text
Landing volume files
        |
        v
   Auto Loader
        |
        v
Bronze raw Delta tables
```

Bronze is the first lakehouse layer. This notebook focuses on ingestion; it does not clean, standardize, or apply business rules to the data. Those transformations happen in later notebooks.

## Where the files and tables are

The notebook builds its paths from a `catalog` parameter:

| Purpose | Path pattern |
|---|---|
| Incoming files | `/Volumes/<catalog>/bronze/landing_volume/<dataset>/` |
| Auto Loader checkpoints | `/Volumes/<catalog>/bronze/checkpoint_volume/autoloader/<dataset>/` |
| Auto Loader schema history | `/Volumes/<catalog>/bronze/schema_volume/autoloader/<dataset>/` |
| Output table | `<catalog>.bronze.<dataset>_raw` |

For example, with catalog `ue_marketplace_lakehouse_dev`, the `orders` input is read from:

```text
/Volumes/ue_marketplace_lakehouse_dev/bronze/landing_volume/orders/
```

and written to:

```text
ue_marketplace_lakehouse_dev.bronze.orders_raw
```

The input directory can contain date-partition folders such as `batch_date=2026-11-01`. The notebook reads from the dataset directory; it does **not** contain a filter that selects a particular `batch_date`.

## How the catalog is selected

At the top of the notebook:

```python
dbutils.widgets.text("catalog", "ue_marketplace_lakehouse_dev", "Unity Catalog catalog")
catalog = dbutils.widgets.get("catalog")
```

The widget makes `catalog` a notebook parameter. When the notebook runs interactively, the default is `ue_marketplace_lakehouse_dev`. A Databricks Job can pass a different value, such as a production catalog. The notebook uses the value to build its input, checkpoint, schema, and table names.

The notebook expects to run in Databricks, where `spark`, `dbutils`, and `display` are available.

## Which datasets are processed

The notebook separates the input datasets by file format:

- **JSON:** `orders`, `order_events`, `order_items`, `refunds`, `ratings`, `courier_locations`, `support_tickets`, `merchant_snapshots`, `customer_snapshots`, `courier_snapshots`, and `menu_item_snapshots`.
- **CSV:** `payments`.

Each dataset is ingested independently and gets its own target table, checkpoint directory, and schema directory.

## What Auto Loader means here

Auto Loader is Databricks' incremental file-ingestion mechanism. In the notebook, it is selected with:

```python
spark.readStream.format("cloudFiles")
```

Although this uses Spark's streaming API, the notebook is configured for an **incremental batch-style run**. It processes files that are available when the run starts and then stops; it is not intended to keep running continuously.

## How JSON ingestion works

The `ingest_json_dataset(dataset_name)` function processes one JSON dataset:

1. Builds the source path, output table name, checkpoint path, and schema path from the dataset name and catalog.
2. Configures Auto Loader to read JSON and infer column types.
3. Sets `cloudFiles.schemaLocation` so Auto Loader can store and track the discovered schema.
4. Enables `cloudFiles.schemaEvolutionMode = addNewColumns`, allowing newly discovered JSON columns to be added as the source evolves.
5. Configures `_rescued_data` so Auto Loader can preserve fields that do not match the inferred schema, rather than silently dropping them. This is a schema-rescue column, not file metadata; see [Rescued data](#rescued-data-is-not-file-metadata).
6. Adds ingestion metadata columns:
   - `_ingest_ts`: timestamp when the record is ingested.
   - `_source_file`: source file path, taken from Databricks' `_metadata.file_path` field.
   - `_source_dataset`: dataset name, such as `orders`.
7. Writes the records to the dataset's bronze raw table.

For example, the JSON `orders` dataset is written to `<catalog>.bronze.orders_raw`.

## How CSV ingestion works

The `ingest_csv_dataset(dataset_name)` function follows the same general pattern, but configures Auto Loader for CSV:

- `cloudFiles.format = csv` selects the CSV reader.
- `header = true` tells Spark to use the first row as column names.
- `cloudFiles.inferColumnTypes = true` asks Spark to infer data types.
- `_rescued_data` preserves fields that cannot be parsed into the expected schema.
- The same three ingestion metadata columns are added.
- The records are written to `<catalog>.bronze.<dataset>_raw`.

The notebook currently uses this function for `payments`, producing `<catalog>.bronze.payments_raw`.

## Databricks file metadata: the `_metadata` struct

Databricks makes a hidden `_metadata` struct available when reading files, including with Auto Loader. It describes the **source file**, not the order, payment, or other business record. You must reference or select the fields you need in the read query; the whole struct is not automatically written to the target table.

The documented fields are:

| Field | Type | Meaning | Available since |
|---|---|---|---|
| `_metadata.file_path` | `STRING` | Full path of the source file. | Databricks Runtime 10.5 |
| `_metadata.file_name` | `STRING` | File name, including its extension. | Databricks Runtime 10.5 |
| `_metadata.file_size` | `LONG` | Source file size in bytes. | Databricks Runtime 10.5 |
| `_metadata.file_modification_time` | `TIMESTAMP` | Last-modified time reported for the source file. This is not the time the row was ingested. | Databricks Runtime 10.5 |
| `_metadata.file_block_start` | `LONG` | Starting byte offset of the file block being read. | Databricks Runtime 13.0 |
| `_metadata.file_block_length` | `LONG` | Length in bytes of the file block being read. | Databricks Runtime 13.0 |

The block fields describe file-reading blocks; they are not row numbers or byte offsets for individual JSON objects or CSV records. Their values depend on how the source is read.

### Which file metadata this notebook saves

In both ingestion functions, the notebook uses:

```python
.withColumn("_source_file", F.col("_metadata.file_path"))
```

This explicitly copies `file_path` into the normal output column `_source_file`. The bronze table stores `_source_file`, but does **not** store the complete `_metadata` struct or the other metadata fields listed above.

The other two columns added by this notebook are also regular, notebook-created columns:

| Output column | How it is populated | What it tells you |
|---|---|---|
| `_ingest_ts` | `F.current_timestamp()` | When the row was processed by this ingestion query. |
| `_source_dataset` | `F.lit(dataset_name)` | Which dataset loop/function processed the row, such as `orders` or `payments`. |

These are useful for tracing records, but they are not fields automatically added by Auto Loader. For example, `_ingest_ts` and `_metadata.file_modification_time` represent different times.

### Example: save additional file metadata

If a later version of the pipeline needs more file-level audit information, add explicit columns while building the DataFrame:

```python
.withColumn("_source_file", F.col("_metadata.file_path"))
.withColumn("_source_file_name", F.col("_metadata.file_name"))
.withColumn("_source_file_size_bytes", F.col("_metadata.file_size"))
.withColumn("_source_file_modified_ts", F.col("_metadata.file_modification_time"))
```

Only add the fields that the pipeline needs. Databricks can add fields to `_metadata` in future releases, so selecting specific fields is safer than persisting the entire struct. Also check that source data does not itself contain a column named `_metadata`; a source column with that name can take precedence over Databricks' file-metadata column.

## Rescued data is not file metadata

The notebook separately configures `rescuedDataColumn` as `_rescued_data`. This is not part of `_metadata`; it is a JSON string containing source values that Auto Loader could not map to the inferred schema. Common reasons include:

- The input contains a field that is not in the inferred schema.
- A value has a different data type than the schema expects.
- A field's capitalization does not match the inferred column name.

The rescued payload also includes the source file path. `_rescued_data` helps investigate schema mismatches, but it does not mean every malformed JSON or CSV record will be saved there; syntactically corrupt records have separate parser behavior.

## Checkpoints and schema history

These two directories serve different purposes:

- **Checkpoint:** tracks the progress of a streaming ingestion, including files already processed. It allows later runs to continue incrementally.
- **Schema location:** stores schema information used by Auto Loader as it reads files and handles schema changes.

Both locations are separated by dataset so that, for example, `orders` and `payments` do not share ingestion state. Keep these directories in place between normal runs. Removing or changing a checkpoint can cause previously processed files to be considered again.

## Why `availableNow=True` is used

Each write uses:

```python
.trigger(availableNow=True)
```

This tells Spark to process the files currently available, including any additional files it discovers during that run, and then stop. A later Job run can pick up newly uploaded files using the saved checkpoint.

## Execution order

At the bottom of the notebook, two loops call the ingestion functions:

```python
for dataset in json_datasets:
    ingest_json_dataset(dataset)

for dataset in csv_datasets:
    ingest_csv_dataset(dataset)
```

Within this notebook, datasets are processed one after another: all JSON datasets first, then the CSV datasets. If an ingestion raises an error, the notebook run stops at that point.

## Output tables

The expected raw table names are:

```text
<catalog>.bronze.orders_raw
<catalog>.bronze.order_events_raw
<catalog>.bronze.order_items_raw
<catalog>.bronze.refunds_raw
<catalog>.bronze.ratings_raw
<catalog>.bronze.courier_locations_raw
<catalog>.bronze.support_tickets_raw
<catalog>.bronze.merchant_snapshots_raw
<catalog>.bronze.customer_snapshots_raw
<catalog>.bronze.courier_snapshots_raw
<catalog>.bronze.menu_item_snapshots_raw
<catalog>.bronze.payments_raw
```

At the end, the notebook queries `<catalog>.information_schema.tables` and displays the tables it finds in the `bronze` schema. This is a quick inventory check; it does not validate the contents or quality of each table.

## How this relates to a batch date

The upload script can upload a specific directory such as `batch_date=2026-11-01`. This notebook does not read a `BATCH_DATE` parameter or filter rows by that date. Instead, Auto Loader reads files it discovers under each dataset's landing directory and uses its checkpoint to track ingestion progress.

So, to ingest a particular batch date:

1. Make sure that date's files exist in the landing volume under the dataset folders.
2. Run this notebook or the Job that contains it.
3. The notebook processes newly discovered files; it does not select the date by name.

## Helpful terms

| Term | Meaning in this notebook |
|---|---|
| **Unity Catalog** | Databricks' governance and namespace system for catalogs, schemas, volumes, and tables. |
| **Volume** | Governed file storage used here for landing data and Auto Loader state. |
| **Auto Loader** | Databricks service for incrementally discovering and ingesting files. |
| **Bronze layer** | The first data layer, intended to retain source data with minimal transformation. |
| **Delta table** | A Databricks table format that supports reliable writes and transaction history. |
| **`_metadata`** | Databricks-provided file metadata struct. Individual fields must be referenced to include them in the output. |
| **Checkpoint** | Saved progress used by a streaming query to continue processing incrementally. |
| **Schema evolution** | Handling changes to the fields or structure of incoming data. |
| **Rescued data** | Source values preserved in `_rescued_data` when they do not match the inferred schema; separate from `_metadata`. |

## Troubleshooting checks

- **No rows appear in a raw table:** Check that files exist under the expected dataset directory in the landing volume and that the notebook is using the intended catalog.
- **A dataset is missing:** Confirm it is included in `json_datasets` or `csv_datasets`, and check whether an earlier dataset failed and stopped the run.
- **Values appear in `_rescued_data`:** Inspect the rescued values and source files; they may indicate a new field, a type mismatch, or different capitalization.
- **A rerun does not pick up a file:** Check the dataset's checkpoint and confirm the file is newly discoverable by Auto Loader. Checkpoint state is what makes ingestion incremental.

## Further reading

- [Databricks file metadata column reference](https://docs.databricks.com/aws/en/ingestion/file-metadata-column)
- [Auto Loader schema inference, evolution, and rescued data](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema)

