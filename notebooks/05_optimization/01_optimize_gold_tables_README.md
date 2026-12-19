# Optimize Gold Tables - Beginner's Guide

This guide explains [`01_optimize_gold_tables.py`](./01_optimize_gold_tables.py), a Databricks maintenance notebook that configures liquid clustering, runs explicit `OPTIMIZE` commands, enables Predictive Optimization on selected tables, and enables UniForm Iceberg reads on two tables.

## What this notebook does

```text
Existing gold Delta tables
       |
       +--> Set liquid-clustering keys
       +--> Run OPTIMIZE for selected tables
       +--> Enable Predictive Optimization on selected tables
       +--> Enable UniForm Iceberg metadata on selected tables
       |
       v
Display row counts for three selected tables
```

This is a **separate, on-demand maintenance task**, not a step in every bronze-to-gold run. The job resource is named `uber_eats_marketplace_gold_maintenance` in [`../../resources/jobs.yml`](../../resources/jobs.yml); it has no schedule defined there. Run it after the corresponding gold tables exist.

## Catalog parameter and SQL execution

The notebook creates a `catalog` widget with default value `ue_marketplace_lakehouse_dev`. A Databricks Job can pass a different catalog, for example the production catalog.

Each SQL statement is a Python f-string. `{catalog}` is interpolated into the target table name, and `spark.sql(statement)` sends the resulting SQL text to the Databricks Spark session. The notebook uses SQL through `spark`; it does not use PySpark DataFrame transformation APIs for the table maintenance itself.

## Tables and operations in this script

| Gold table | Liquid-clustering keys configured | Explicit `OPTIMIZE` | Predictive Optimization enabled here | UniForm properties set here |
|---|---|---:|---:|---:|
| `fact_order` | `order_date`, `city_id`, `merchant_id` | Yes | Yes | Yes |
| `fact_delivery` | `delivery_date`, `city_id`, `courier_id` | Yes | Yes | No |
| `fact_payment` | `payment_date`, `merchant_sk` | Yes | No | No |
| `agg_merchant_daily_performance` | `order_date`, `merchant_id` | Yes | Yes | Yes |

The notebook does not issue these commands for other gold tables, such as `fact_order_item`, `fact_refund`, `fact_customer_support`, `fact_courier_location_hourly`, or `agg_city_hourly_marketplace_health`.

The project's `config/project_config.yml` contains `enable_predictive_optimization`, `enable_liquid_clustering`, and `enable_uniform` flags. This notebook does **not** read those flags; its command list and table choices are hard-coded in Python.

## 1. Liquid clustering

Statements such as:

```sql
ALTER TABLE <catalog>.gold.fact_order
CLUSTER BY (order_date, city_id, merchant_id)
```

configure the table's clustering keys. Liquid clustering organizes data to improve data skipping for queries that filter on those columns. The keys should reflect actual query patterns; a declaration is not a guarantee that every query will be faster.

`ALTER TABLE ... CLUSTER BY` sets the clustering strategy. It does not necessarily reorganize existing rows immediately. The later `OPTIMIZE` command performs a data-file rewrite that can apply clustering to existing data. The commands in this notebook use liquid clustering, not `ZORDER` or table partitioning.

The selected keys suggest common access paths:

- Orders: filter by date, city, or merchant.
- Delivery: filter by delivery date, city, or courier.
- Payments: filter by payment date or merchant surrogate key.
- Merchant daily aggregate: filter by date or merchant.

For best results, verify those assumptions against representative queries and the workspace's Databricks Runtime and table capabilities. Liquid clustering is not compatible with partitioning or `ZORDER` on the same table.

## 2. Explicit `OPTIMIZE`

The notebook runs:

```sql
OPTIMIZE <catalog>.gold.<table>
```

`OPTIMIZE` rewrites a table's data files. It can compact small files and, for liquid-clustered tables, organize data according to the clustering keys. It changes file layout, not the logical rows returned by a query.

An `OPTIMIZE` operation consumes compute and can take time on large tables. The notebook runs it once for four selected tables, as an explicit maintenance pass after the `CLUSTER BY` statements. It does not use a `WHERE` predicate, so the command applies to the whole table.

Predictive Optimization can manage routine maintenance automatically on supported Unity Catalog managed tables. If it is enabled and operating on a table, manual maintenance may be unnecessary; choose a maintenance strategy based on workspace capabilities, workload, and cost.

## 3. Predictive Optimization

The notebook attempts to run:

```sql
ALTER TABLE <catalog>.gold.<table> ENABLE PREDICTIVE OPTIMIZATION
```

Predictive Optimization lets Databricks choose when to maintain supported Unity Catalog managed tables. Depending on the feature and workspace, it can perform operations such as `OPTIMIZE`, `VACUUM`, and `ANALYZE`, and maintain relevant indexes.

This notebook enables it for `fact_order`, `fact_delivery`, and `agg_merchant_daily_performance`, but not `fact_payment`. The setting does not itself prove that maintenance has already run: Databricks evaluates whether and when maintenance is useful. Support depends on table type, workspace/plan, permissions, and runtime.

Because `VACUUM` can remove old, unreferenced data files according to retention settings, review time-travel and external-reader requirements before enabling automated maintenance in a production environment.

## 4. UniForm and Iceberg reads

For `fact_order` and `agg_merchant_daily_performance`, the notebook sets:

```sql
ALTER TABLE <catalog>.gold.<table> SET TBLPROPERTIES (
  'delta.columnMapping.mode' = 'name',
  'delta.enableIcebergCompatV2' = 'true',
  'delta.universalFormat.enabledFormats' = 'iceberg'
)
```

UniForm generates Iceberg-compatible metadata for Delta tables. Delta and Iceberg readers can use the same underlying Parquet data files; the data is not copied into a second table format.

Important implications:

- The table must meet Unity Catalog, column-mapping, protocol, and runtime requirements.
- Iceberg metadata generation is asynchronous. An external Iceberg client might not be able to read the latest commit immediately after enabling the properties.
- Enabling Iceberg compatibility changes table features/protocol requirements. Older Delta clients that do not support those features may not be able to read or write the table.
- UniForm compatibility is applied only to the two tables listed above in this notebook.

Use `DESCRIBE EXTENDED <catalog>.gold.<table>` or inspect table properties to confirm that Iceberg reads are enabled and metadata generation has completed. Setting the properties is not itself a check of external-client connectivity.

## Why statements are stored in a list and run in a loop

`optimization_statements` is a Python list of SQL strings. The `for` loop executes them in order:

1. Configure clustering keys.
2. Run explicit optimization.
3. Attempt to enable Predictive Optimization.
4. Attempt to enable UniForm.

Each statement is inside its own `try`/`except`. If a statement raises an exception, the notebook prints the SQL and error message, then continues with the next statement. This can be useful when a workspace does not support a feature, but the exception handler catches **all** errors, not only unsupported-feature errors. Missing tables, permission issues, incorrect SQL, or incompatible table properties can also be printed as "skipped."

Therefore, a notebook run reaching the final display does not prove that every optimization statement succeeded. Review the printed output for each command. The code does not write a structured success/failure audit row for these statements.

## Final row-count display

At the end, a Spark SQL query counts rows in:

- `gold.fact_order`
- `gold.fact_delivery`
- `gold.agg_merchant_daily_performance`

The `UNION ALL` combines the three one-row count results, and `display(...)` renders them in the Databricks notebook UI. These counts are an inventory/sanity check only: they do not compare counts before and after maintenance or prove that clustering, Predictive Optimization, or UniForm is active.

The final query is not wrapped in the `try`/`except` loop. If one of these three tables does not exist or cannot be queried, the notebook can fail at this final step even if earlier maintenance errors were caught.

## PySpark and Databricks concepts used

### Notebook widgets

`dbutils.widgets.text(...)` defines an input visible to a Databricks notebook or job. `dbutils.widgets.get(...)` reads its current value. The catalog is used to qualify every target table.

### Spark SQL

`spark.sql(...)` submits SQL to the current Spark session. Here it is used for Delta DDL and maintenance commands, and for the final `SELECT count(*)` checks.

### Python f-strings, lists, and loops

An f-string such as `f"OPTIMIZE {catalog}.gold.fact_order"` inserts the selected catalog into a SQL template. A list stores the commands, and a loop executes each one without repeating the same `spark.sql(...)` call in the source.

### Exceptions

`try` runs one command; `except Exception as exc` catches a raised error and makes it available as `exc`. Because the exception is printed and not re-raised, that iteration is treated as skipped and the loop continues. This is tolerant behavior, but it can also mask unexpected failures unless the output is reviewed.

### Spark DataFrame and `display`

`spark.sql(...)` returns a Spark DataFrame. The last call passes that DataFrame to Databricks `display(...)` for interactive viewing. The aggregation query calculates one row count per selected table before the results are displayed.

## Run and review guidance

1. Build the gold tables first.
2. Run the separate `uber_eats_marketplace_gold_maintenance` job or run this notebook from the workspace.
3. Confirm the selected catalog is correct.
4. Review the output for every attempted SQL statement, especially lines printed as `Skipped optimization statement`.
5. Check table properties and optimization history if you need to verify clustering, Predictive Optimization, or Iceberg metadata state.

The notebook is a maintenance example. It does not benchmark query performance, inspect representative query history, validate cluster-key effectiveness, or confirm that external Iceberg clients can access the tables.

## Official documentation

- [Liquid clustering](https://docs.databricks.com/aws/en/tables/clustering)
- [`OPTIMIZE` data file layout](https://docs.databricks.com/aws/en/tables/operations/optimize)
- [Predictive Optimization for Unity Catalog managed tables](https://docs.databricks.com/aws/en/optimizations/predictive-optimization)
- [Read Delta tables with Iceberg clients (UniForm)](https://docs.databricks.com/aws/en/delta/iceberg-reads)

