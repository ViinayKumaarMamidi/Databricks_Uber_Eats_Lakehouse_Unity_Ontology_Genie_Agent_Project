# Run Data Quality Checks - Beginner's Guide

This guide explains [`01_run_data_quality.py`](./01_run_data_quality.py), a Databricks notebook that runs SQL-based data-quality rules against silver tables, records the results, stores failed rows in quarantine, and stops the workflow when a critical rule fails.

## What this notebook does

```text
Silver tables
     |
     v
Configured SQL quality rules
     |
     +--> One result per rule/run in dq_rule_results
     |
     +--> Failed source rows as JSON in dq_failed_records
     |
     +--> One run summary in dq_run_summary
     |
     v
Raise an error if one or more critical rules failed
```

The notebook separates **checking data** from **recording the outcome**. Rule definitions live in [`../../src/uber_eats_lakehouse/data_quality.py`](../../src/uber_eats_lakehouse/data_quality.py); this notebook chooses which rules to run, executes their SQL, writes the results, and applies the workflow gate.

## Where this notebook runs in the workflow

The bundle job in [`../../resources/jobs.yml`](../../resources/jobs.yml) runs this notebook as the `enforce_silver_dq` task after `build_silver`. It passes:

- `catalog`: the catalog selected by the bundle target.
- `dq_scope: silver`: run rules whose source table is in the silver schema.

The task is a dependency of the later gold-building task. A critical failure raises an exception after DQ results are recorded, causing the Databricks task to fail and preventing its downstream dependent task from starting normally.

## Inputs and run parameters

### Catalog

The `catalog` widget defaults to `ue_marketplace_lakehouse_dev`. The job can supply another catalog, and the notebook uses it to form fully qualified table names such as `<catalog>.silver.orders` and `<catalog>.dq.dq_rule_results`.

### DQ scope

The `dq_scope` widget accepts `silver`, `gold`, or `all`:

- `silver` includes rule definitions whose `source_table` contains `.silver.`.
- `gold` includes rules whose `source_table` contains `.gold.`.
- `all` includes every registered rule.

The current rule registry contains silver rules only. Consequently, `gold` currently selects no rules. The notebook later calls `spark.createDataFrame(results)` without an explicit schema; an empty `results` list cannot provide a schema for Spark to infer, so a gold-only run is currently unsupported and can fail before writing the summary. Add gold rules or define an explicit results schema before using that scope.

An unrecognized scope currently falls through to `return True` in `rule_in_scope`, which includes all rules. The code does not reject or warn about an invalid scope.

### Run ID

At the start of each execution, `uuid4().hex` creates a unique identifier such as `dq_...`. The same `run_id` is attached to each rule result, quarantine record, and run summary row, so those records can be joined to inspect a single execution.

## Where the rule definitions come from

The notebook imports `marketplace_quality_rules(catalog)` and `critical_rule_ids()` from `data_quality.py`.

Each rule definition includes:

- `rule_id`: stable identifier for the check.
- `source_table`: primary table the check applies to.
- `severity`: `critical` or `warning`, used in result and quarantine records.
- `description`: human-readable explanation.
- `failed_records_sql`: SQL query that returns rows violating the rule.

The query returns the **bad rows**, not a Boolean pass/fail value. If it returns zero rows, the rule passes. Otherwise it fails and the returned records can be quarantined.

## Current rules

The current registry defines eight critical rules and one warning rule. All are based on silver tables.

| Rule ID | Severity | What it checks |
|---|---|---|
| `orders_required_keys` | Critical | Orders must have `order_id`, `customer_id`, `merchant_id`, and `city_id`. This rule does not check `event_id`. |
| `orders_unique_event_id` | Critical | Finds rows whose `event_id` occurs more than once. Its failed-record count is the number of returned rows, not the number of duplicate key groups. `event_id` is not currently required by `orders_required_keys`; consider adding a separate non-null check if null event IDs must be rejected. |
| `orders_valid_time_sequence` | Critical | For orders with a non-null `delivered_at`, flags comparisons where acceptance precedes placement, preparation precedes acceptance, pickup precedes preparation, or delivery precedes pickup. It does not explicitly require every lifecycle timestamp to be non-null. |
| `payments_required_keys` | Critical | Requires `payment_id`, `order_id`, `payment_status`, and `currency`. |
| `payments_non_negative_amount` | Critical | Flags a negative `subtotal_amount`, `delivery_fee`, `service_fee`, `tax_amount`, or `total_amount`. The current SQL does not check `discount_amount`. |
| `payments_valid_currency` | Critical | Requires currency to be `USD` for this implementation. Missing currency is handled separately by the required-keys rule. |
| `order_items_positive_quantity` | Critical | Requires `quantity`, `unit_price`, and `line_total` to be greater than zero. |
| `orders_known_merchant` | Critical | Flags orders with no matching `merchant_id` in `silver.merchant_changes`. The SQL checks whether the merchant exists in that change table; it does not match an order to a merchant version by effective time. |
| `orders_late_delivery_warning` | Warning | Flags delivered orders whose elapsed time from placement to delivery is more than `estimated_delivery_minutes + 10`. A late delivery is recorded for review but does not block gold publication. |

`critical_rule_ids()` defines which IDs block the job. The gate uses membership in this set, not just the `severity` value in the rule. In the current registry, the eight critical IDs match the critical severity rules.

## How the notebook executes the checks

### 1. Prepare the Databricks and Python context

The notebook uses `dbutils.widgets` to read the catalog and scope. It obtains the Databricks notebook path, walks to the bundle project root, and appends candidate project and `src` directories to `sys.path` so it can import the rule module.

`Path` handles workspace paths, and `sys.path` is Python's list of locations searched for imports. The code also tries the driver's current working directory for interactive runs where the notebook workspace location may differ.

### 2. Filter the rules by scope

The notebook builds the rule list for the selected catalog and applies `rule_in_scope` to each rule's `source_table`. It separately loads the set of critical rule IDs. `results` and `critical_failures` are ordinary Python lists that collect outcomes during this notebook run.

### 3. Check whether each primary source table can be queried

`table_exists` calls:

```python
spark.table(table_name).limit(1).count()
```

`spark.table` creates a DataFrame for a named table. `limit(1)` asks for at most one row, and `count()` is an action that makes Spark execute a query. An empty table is still considered available because the query succeeds with a count of zero.

The helper catches every `Exception` and returns `False`. That means permission, connectivity, or other query errors can be treated like a missing table. A skipped rule does not prove that the table is absent.

When the primary `source_table` is not queryable, the notebook appends a result with:

- `status = skipped_missing_table`
- `failed_record_count = -1`

`-1` is a sentinel meaning "not evaluated"; it is not the number of failed rows. The loop then continues without running the rule SQL. A skipped critical rule is **not** added to `critical_failures`, so a run can finish with summary status `passed` even though a critical rule was skipped.

The existence check covers only `source_table`. For example, `orders_known_merchant` also reads `silver.merchant_changes` in its SQL. If that joined table is unavailable while `silver.orders` is available, the SQL can fail instead of being reported as `skipped_missing_table`.

### 4. Run each rule's SQL and count failures

For an available source, `spark.sql(rule["failed_records_sql"])` creates a DataFrame containing violating records. `failed_df.count()` executes that query and gives the number of returned rows:

- `0` rows -> `status = passed`
- `1` or more rows -> `status = failed`

The notebook adds one result dictionary per rule with its run ID, rule ID, table, severity, description, count, and status.

Because `count()` is an action, Spark evaluates the SQL at this point. If a failed rule later needs quarantine data, the DataFrame is also used by a write; unless Spark can reuse cached data, that can evaluate the query again.

### 5. Quarantine failing records

When a rule has failures, the notebook adds:

- `run_id`, `rule_id`, `source_table`, and `severity`, using `F.lit(...)` to attach the same value to every failed row.
- `failed_at`, using `F.current_timestamp()`.
- `source_record_json`, created by collecting the failed row's columns into a Spark `struct` and serializing that struct with `F.to_json`.

It selects a consistent set of columns and appends the rows to:

```text
<catalog>.dq.dq_failed_records
```

The JSON payload lets records from different source tables share one quarantine table even though their original columns differ. One source row can appear more than once if it violates multiple rules; each quarantine entry has its own `rule_id`.

### 6. Collect critical failures

If a rule returned failed rows and its ID appears in `critical_rule_ids()`, its ID is added to `critical_failures`.

Warning rules can have `status = failed` and have their rows quarantined, but they do not enter `critical_failures` in the current rule set. Therefore, a warning-only run can have failed rules while the overall run summary still says `passed`.

### 7. Persist the rule results and run summary

After all rules have been processed, the notebook converts the `results` list to a Spark DataFrame, adds `checked_at`, selects a stable column order, and appends the rows to:

```text
<catalog>.dq.dq_rule_results
```

It then creates one summary row and appends it to:

```text
<catalog>.dq.dq_run_summary
```

The summary fields mean:

- `total_rules`: number of rule result entries, including skipped rules.
- `failed_rules`: entries whose status is exactly `failed`; skipped rules are not counted as failed.
- `critical_failed_rules`: number of critical failure IDs collected.
- `status`: `failed` only when `critical_failures` is non-empty; otherwise `passed`.

Both `started_at` and `finished_at` are assigned with `F.current_timestamp()` while the summary DataFrame is being built, after the rule loop. They are not timestamps captured at the actual beginning and end of the entire DQ run, so they should not be used to calculate the notebook's execution duration.

The setup notebook [`../00_setup/00_create_uc_objects.py`](../00_setup/00_create_uc_objects.py) creates the three DQ Delta tables. This notebook appends to them; it does not create their schemas or overwrite prior runs.

### 8. Display results and stop on critical failures

`display(results_df)` renders the per-rule result DataFrame in the Databricks UI.

Only after the quarantine, rule-result, and summary writes does the notebook raise an exception if `critical_failures` is non-empty. The exception marks the Databricks task as failed and allows the job's normal failure handling to take effect, while leaving the DQ evidence available for investigation.

## PySpark concepts used

### DataFrames and lazy evaluation

A Spark DataFrame describes distributed tabular data and a plan for processing it. `spark.sql(...)`, `.withColumn(...)`, `.select(...)`, and `.where(...)` generally build DataFrames without immediately collecting all rows on the driver.

Actions such as `.count()` and writes such as `.write.saveAsTable(...)` make Spark execute the plan. This notebook uses counts to decide pass/fail and writes to persist quarantine and audit results.

### Spark SQL and rule queries

`spark.sql(...)` runs SQL in the current Spark session and returns a DataFrame. The rule SQL is produced by `marketplace_quality_rules(catalog)`, so each rule can refer to the selected catalog's tables.

### Adding columns and JSON serialization

- `F.lit(value)` turns a Python constant into a Spark column expression.
- `F.current_timestamp()` creates a Spark timestamp expression.
- `F.col(name)` refers to a Spark column.
- `F.struct(...)` groups multiple columns into one nested value.
- `F.to_json(...)` serializes that nested value to a JSON string.

These are distributed Spark expressions; they do not loop through rows in Python.

### Append writes

`.write.mode("append").saveAsTable(...)` adds rows to an existing table instead of replacing its contents. This preserves results from prior DQ runs for auditing and trend analysis. Re-running checks creates additional result/summary rows with a new `run_id`.

## DQ output tables

The setup notebook creates these tables in the catalog's `dq` schema:

| Table | Purpose |
|---|---|
| `<catalog>.dq.dq_rule_results` | One row per evaluated or skipped rule per run. |
| `<catalog>.dq.dq_failed_records` | One row per failed source record per failing rule, with the original record serialized as JSON. |
| `<catalog>.dq.dq_run_summary` | One overall summary row per run. |

All three are append-only from this notebook's perspective.

## Troubleshooting checklist

- **A rule is skipped:** Check table existence and the notebook's permissions. The helper also treats non-existence-related query errors as unavailable tables.
- **A skipped critical rule does not fail the run:** This is the current behavior; skipped IDs are not added to `critical_failures`.
- **The notebook fails during `spark.sql`:** Confirm every table referenced by that rule exists, not just its configured `source_table`.
- **A warning failed but the overall status passed:** The summary status is based on critical IDs only; inspect `dq_rule_results` for warning failures.
- **No results are written for a gold-only scope:** The registry currently has no gold rules, and an empty Python list does not provide a schema for `spark.createDataFrame`.
- **The summary timestamps look nearly identical:** They are set when the summary is constructed rather than capturing the start and finish of rule execution.
- **A critical failure appears in the Databricks task:** Check `dq_run_summary`, `dq_rule_results`, and `dq_failed_records` using the shared `run_id` to locate the rule and inspect the failed row payload.

