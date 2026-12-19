# Build SCD Type 2 Dimensions - Beginner's Guide

This guide explains [`01_build_dimensions_scd2.py`](./01_build_dimensions_scd2.py), the Databricks notebook that builds historical customer, merchant, courier, and menu-item dimensions, plus smaller city, date, and time reference tables.

The notebook uses Spark SQL through Databricks' existing `spark` session. Its reusable SCD Type 2 SQL generators are in [`../../src/uber_eats_lakehouse/scd2.py`](../../src/uber_eats_lakehouse/scd2.py).

## What this notebook is for

An entity's attributes can change over time. For example, a merchant can change its commission rate, or a customer can change loyalty tier. If a report joins an old order to only the latest dimension row, the old order may appear to have the entity's current attributes rather than the attributes that were true when the order happened.

**Slowly Changing Dimension Type 2 (SCD2)** preserves versions of those attributes, each with a validity interval:

```text
merchant_id   commission_rate   valid_from          valid_to            is_current
merchant_7    0.18              2026-01-01 00:00    2026-03-14 23:59    false
merchant_7    0.21              2026-03-15 00:00    9999-12-31 00:00    true
```

The exact boundaries are determined by the source `effective_from_ts`. The notebook creates a new version when tracked attributes change and marks the previous current version as no longer current.

## Where this notebook fits in the project

1. [`../02_silver/01_build_silver.py`](../02_silver/01_build_silver.py) builds silver `*_changes` tables from the snapshot feeds. These tables retain an entity's different effective timestamps.
2. This notebook reads those tables and builds the gold SCD2 dimensions.
3. [`02_build_gold_facts.py`](./02_build_gold_facts.py) and [`../../src/uber_eats_lakehouse/gold_transforms.py`](../../src/uber_eats_lakehouse/gold_transforms.py) use the dimensions to resolve historical attributes for facts. The order fact joins customer, merchant, and courier dimensions using the order's `placed_at` timestamp and each dimension's `valid_from`/`valid_to`; the item fact looks up the menu-item version for the order time.

The bundle job runs this notebook after the silver DQ task and before the gold facts task. The workflow is defined in [`../../resources/jobs.yml`](../../resources/jobs.yml).

## Catalog and Python import setup

The `catalog` notebook widget defaults to `ue_marketplace_lakehouse_dev`. A bundle job supplies the catalog for its target, such as dev or prod. The notebook uses the value to form fully qualified table names:

```text
<catalog>.silver.customer_changes
<catalog>.gold.dim_customer
```

`sys.path` is Python's list of folders searched for modules. The notebook gets its workspace path, walks to the bundle project root, and adds candidate project and `src` folders so it can import the helper module in both bundle-deployed and interactive runs.

The notebook itself does not import the PySpark API modules. Databricks provides the `spark` session, and the notebook calls `spark.sql(...)` to run SQL statements and generated SQL strings.

## The helper module used by the notebook

[`scd2.py`](../../src/uber_eats_lakehouse/scd2.py) contains four related helpers:

| Helper | Purpose | Used by this notebook? |
|---|---|---|
| `hash_attribute_values(values)` | Computes a SHA-256 hash in Python for a list of values; useful for local comparisons. | Not imported or called here. |
| `build_hash_expression(columns)` | Builds the equivalent style of hash expression as Spark SQL. | Called by `scd2_staged_view_sql`. |
| `scd2_staged_view_sql(...)` | Returns SQL to create a temporary view with a normalized effective timestamp, change hash, and one row per natural-key/effective-time pair. | Called for customer, merchant, courier, and menu item. |
| `scd2_merge_sql(...)` | Returns a Delta `MERGE` statement that inserts rows and closes changed current rows. | Called for the same four dimensions. |

These functions **generate SQL text**; they do not execute Spark actions by themselves. The notebook passes the generated text to `spark.sql(...)`.

## How one SCD2 dimension is built

The customer dimension is a representative example. Merchant, courier, and menu-item dimensions follow the same pattern with their own keys and tracked attributes.

### 1. Create the target Delta table if needed

For each historical dimension, the notebook runs `CREATE TABLE IF NOT EXISTS` with an explicit schema. This creates the target on its first run but does not replace an existing table or erase its history on later runs.

The common SCD2 columns are:

| Column | Meaning |
|---|---|
| `<entity>_sk` | Surrogate key: a generated ID for a particular dimension version. |
| `<entity>_id` | Natural/business key that identifies the real entity across versions. |
| Tracked attributes | Business values whose changes can create a new version. |
| `valid_from` | Timestamp when this version becomes effective. |
| `valid_to` | Timestamp when this version stops being effective; a far-future value marks an open/current interval. |
| `is_current` | `true` for the currently active version and `false` for a closed historical version. |
| `hash_diff` | Hash of tracked attributes, used to detect whether those attributes changed. |
| `created_at` | Timestamp when the dimension version was inserted. |
| `updated_at` | Timestamp when the version was last changed, including when it was closed. |

`CREATE TABLE IF NOT EXISTS` will not update the schema of a table that already exists. If the dimension schema changes, the existing table may need a separately planned migration.

### 2. Create a staged temporary view

The notebook calls `scd2_staged_view_sql(...)` with:

- The silver change table to read.
- The natural key, such as `customer_id`.
- The attributes whose changes should create a new version.
- The source effective timestamp column, `effective_from_ts`.
- A temporary view name, such as `staged_dim_customer`.

The helper generates a query with these operations:

1. Select the natural key and tracked attributes.
2. Cast the effective timestamp to Spark `TIMESTAMP` and name it `effective_ts`.
3. Build `hash_diff` from the tracked attributes.
4. Use `row_number()` partitioned by natural key and effective timestamp, ordered by `_ingest_ts` descending.
5. Keep `rn = 1`, removing duplicate copies of the same entity/effective-time record and keeping the latest-ingested copy.

The resulting temporary view is a Spark SQL view for this session, not a permanent table. The staged view includes all rows found in its source table; it does not filter to a batch or only newly arrived records.

### 3. Detect attribute changes with a hash

`build_hash_expression` converts each tracked attribute to a string, substitutes the literal `'<NULL>'` for null values, joins the normalized values with `'||'`, and applies Spark SQL `sha2(..., 256)`.

The hash contains only the chosen business attributes. Ingestion timestamps and other technical columns are excluded, so receiving the same business values again should not by itself create a new version.

For example, the customer hash tracks:

```text
first_name, last_name, email_hash, phone_hash, home_city_id,
loyalty_tier, marketing_opt_in
```

If any tracked value changes, the new row's `hash_diff` should differ from the current dimension row's hash. If all tracked values remain the same, the current row should not need a new version.

### 4. Merge the staged data into the dimension

`scd2_merge_sql(...)` generates a Delta `MERGE` with two logical source branches:

1. **Changed existing entities:** source rows with a null `merge_key`, selected when their hash differs from a current target version. A null merge key intentionally does not match the natural key in the `ON` clause, allowing the new version to be inserted.
2. **All staged entities:** source rows with `merge_key` set to the natural key. These can match and close the current target version, or insert a row when the natural key is new.

The generated merge then:

- **New entity:** inserts a row with a new `uuid()` surrogate key, `valid_from = effective_ts`, `valid_to = 9999-12-31 00:00:00`, `is_current = true`, the attributes and hash, and insert timestamps.
- **Unchanged current entity:** the natural key matches, but the hash condition for the update is false, so no change is made.
- **Changed current entity:** updates the old current row's `valid_to` to one microsecond before the incoming effective timestamp, sets `is_current = false`, and refreshes `updated_at`; the separate null-`merge_key` source row inserts the new current version.

The surrogate key identifies a version, while the natural key connects all versions of the same real-world entity. Facts use the surrogate key for dimensional joins and retain natural keys for traceability.

## The four historical dimensions

| Target table | Natural key | Tracked attributes |
|---|---|---|
| `gold.dim_customer` | `customer_id` | `first_name`, `last_name`, `email_hash`, `phone_hash`, `home_city_id`, `loyalty_tier`, `marketing_opt_in` |
| `gold.dim_merchant` | `merchant_id` | `merchant_name`, `city_id`, `cuisine_type`, `commission_rate`, `is_active`, `merchant_tier`, `avg_prep_minutes` |
| `gold.dim_courier` | `courier_id` | `home_city_id`, `vehicle_type`, `signup_channel`, `is_active`, `delivery_mode` |
| `gold.dim_menu_item` | `menu_item_id` | `merchant_id`, `item_name`, `category`, `base_price`, `is_available`, `tax_category` |

The source tables are the matching silver change tables:

```text
silver.customer_changes
silver.merchant_changes
silver.courier_changes
silver.menu_item_changes
```

The notebook repeats the same stage-then-merge pattern for all four entities, changing the table names, natural keys, tracked attributes, and surrogate-key column.

## Static reference dimensions

The final notebook sections build dimensions that are deterministic reference data rather than histories:

### City (`gold.dim_city`)

`CREATE OR REPLACE TABLE` rebuilds the table from five hard-coded city rows: New York, San Francisco, Chicago, Seattle, and Austin. The rows contain `city_id`, `city_name`, `country`, and `timezone_name`. Because this uses `CREATE OR REPLACE`, rerunning the notebook replaces the table with the listed values.

### Date (`gold.dim_date`)

`sequence(date('2026-01-01'), date('2027-12-31'), interval 1 day)` creates an array of consecutive dates including both endpoints. `explode(...)` turns that array into one row per date. This implementation creates only the `calendar_date` column and covers 2026-01-01 through 2027-12-31; expand the range if the dataset needs dates outside it.

### Time (`gold.dim_time`)

`range(0, 24)` generates 24 rows for hour values 0 through 23. A SQL `CASE` expression assigns:

- `breakfast`: hours 6 through 10.
- `lunch`: hours 11 through 14.
- `dinner`: hours 17 through 21.
- `off_peak`: all other hours.

This table has `hour_of_day` and `daypart` columns. It is also recreated on each run.

## PySpark and Spark SQL concepts used

### `spark.sql(...)`

The notebook sends SQL text to the Databricks Spark session. Some calls execute DDL/DML (`CREATE TABLE`, `MERGE`); other calls build temporary views. The helper functions return SQL strings, and `spark.sql` is what submits them to Spark.

### Python f-strings

Expressions such as `f"{catalog}.gold.dim_customer"` insert the widget's catalog into table names. The dimension schemas are written explicitly in SQL, while the shared helper accepts table names, keys, tracked columns, and view names as arguments.

### Delta Lake and `MERGE`

Delta `MERGE` combines source rows with a target table using a match condition. Here it updates the validity columns of a matching current version and inserts rows for new versions. The target dimension table provides durable history across notebook runs.

### Window functions

`row_number() OVER (PARTITION BY natural_key, effective_timestamp ORDER BY _ingest_ts DESC)` ranks duplicate copies of the same snapshot at the same effective time. Filtering to row number 1 keeps the latest ingested copy within that group.

This is not a storage partitioning operation. It is a ranking calculation over rows. It also does not reduce a source to one row per natural key across different effective timestamps.

### SQL arrays and generators

- `sequence(...)` creates a sequence of values.
- `explode(...)` converts array elements into rows.
- `range(0, 24)` is a Spark SQL table-valued generator that emits integers from 0 to 23.
- `CASE` maps each generated hour to a daypart label.

## Important source-cardinality caveat

Review this behavior before relying on the SCD2 merge for a source containing multiple effective dates per entity in one run:

- The silver `*_changes` tables retain distinct effective-time records.
- `scd2_staged_view_sql` deduplicates by `(natural_key, effective_ts)`, so it can still return multiple rows for one natural key when those rows have different effective times.
- The notebook reads the full change table and does not restrict it to only the newest batch.
- The current `scd2_merge_sql` constructs a merge source that assumes it can safely act on the current target version for the staged input. Multiple changed source rows for one natural key can cause ambiguous multiple matches in Delta `MERGE`; on an empty target, multiple source versions can also be inserted as current rows.

That means this helper is not, by itself, a full replay/rebuild algorithm for arbitrary multi-version history. Validate the source cardinality and target `is_current` invariant for real inputs. A robust approach may need to sequence changes per natural key, process only newly arrived effective changes, or rebuild the dimension history deterministically. This README documents the current behavior; it does not change it.

Other assumptions to check:

- Natural keys and effective timestamps should be present and meaningful in the silver change tables.
- The source updates should arrive in a temporal order compatible with closing the current row at `effective_ts - 1 MICROSECOND`. A late effective timestamp earlier than the current version can create invalid validity boundaries unless the history is reconciled.
- The merge helper creates surrogate keys with `uuid()`; do not treat these keys as stable across a full rebuild.
- There is no direct SCD2 helper test found in the current `tests/` files. Add focused tests for new entities, unchanged attributes, changed attributes, duplicate source snapshots, multiple effective times per key, and reruns before changing this logic.

## Final display and validation

The final `SHOW TABLES IN <catalog>.gold LIKE 'dim*'` query returns the dimension tables visible in the selected catalog. `display(...)` renders that list in the Databricks notebook. It is a quick inventory check; it does not verify the number of current versions, interval correctness, or dimension contents.

