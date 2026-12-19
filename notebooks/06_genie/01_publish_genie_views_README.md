# Publish Genie Views - Beginner's Guide

This guide explains [`01_publish_genie_views.py`](./01_publish_genie_views.py), a Databricks notebook that creates five Unity Catalog views over the project's gold and data-quality tables. The views provide narrower, business-oriented datasets that users can select when asking questions in Databricks Genie.

## What the notebook does

```text
Gold fact tables and daily aggregates ----+
                                           +--> Create/replace 3 gold views
DQ results and quarantined records --------+
                                           +--> Create/replace 2 DQ views
                                           |
                                           +--> List views in gold and dq schemas
```

The notebook creates or replaces these views:

| Schema | View | Main purpose |
|---|---|---|
| `gold` | `vw_marketplace_executive_summary` | Daily order and SLA KPIs by city |
| `gold` | `vw_delivery_sla_analysis` | Delivery-stage and SLA measures by courier, city, and vehicle |
| `gold` | `vw_merchant_profitability` | Business-friendly projection of the daily merchant aggregate |
| `dq` | `vw_failed_record_analysis` | Quarantined source rows with rule descriptions |
| `dq` | `vw_dq_rule_trends` | Daily rule execution and failure trends |

This notebook creates **views**, not copies of the underlying data. It does not create a Genie space, assign views to a space, configure natural-language instructions or synonyms, set permissions, or run the example questions. Those are separate Genie and Unity Catalog setup tasks.

### How this relates to Unity Ontology

Databricks' current name for the shared business-context layer is Unity
Ontology. The five `vw_*` objects created by this notebook are separate from
the seven certified metric views used by the project's five Ontology Domains
and DBX Genie Agent. This notebook does not create Domains or Pages and does
not certify metric views. For the current asset map, Page counts, certification
details, and Ontology architecture diagram, see the
[Unity Ontology guide](../../genie_ontology/Databricks_Unity_Ontology_README.md).

## Where this fits in the pipeline

The main job in [`resources/jobs.yml`](../../resources/jobs.yml) runs `publish_genie_assets` after `build_gold_facts` succeeds and passes the target catalog as the `catalog` notebook parameter. Earlier tasks build silver and gold data and run silver data-quality checks.

For the views to be useful, the catalog must already contain the required schemas and source objects:

- Gold: `fact_order`, `fact_delivery`, `dim_courier`, and `agg_merchant_daily_performance`.
- DQ: `dq_failed_records` and `dq_rule_results`.

The source tables are built or populated by the gold-facts and data-quality notebooks. See [`02_build_gold_facts.py`](../04_gold/02_build_gold_facts.py) and [`01_run_data_quality.py`](../03_dq/01_run_data_quality.py) for how those inputs are produced.

## Catalog widget and `USE CATALOG`

At the top, the notebook defines a Databricks text widget named `catalog`. Its default is `ue_marketplace_lakehouse_dev`; a job can pass another catalog, such as a production target.

`dbutils.widgets.get("catalog")` reads the widget value into the Python variable `catalog`. The notebook then runs:

```sql
USE CATALOG <catalog>
```

This sets the active catalog for the Spark SQL session. The later statements use two-part names such as `gold.fact_order` and `dq.dq_rule_results` rather than repeating the catalog in each SQL statement. `USE CATALOG` does not create the catalog or schemas. The selected catalog must exist, and the identity running the notebook must have the access needed to create views and query their sources.

## Understanding `CREATE OR REPLACE VIEW`

Each `spark.sql(...)` call submits a SQL DDL statement to the Spark session. `CREATE OR REPLACE VIEW` creates the named view if it does not exist, or replaces that view's definition if it already exists.

A regular view stores a SQL definition, not a separate materialized copy of its rows. When a user queries the view, Databricks evaluates its query against the underlying tables. Therefore:

- Changes to source data can affect later results without rerunning this publishing notebook.
- Re-running this notebook updates the view definitions, but does not refresh or rebuild the gold tables.
- Replacing a view does not automatically remove other views that are not mentioned in this notebook.
- Creating the views does not prove that the output metrics are correct; the final `SHOW VIEWS` commands only list view objects.

## View 1: `gold.vw_marketplace_executive_summary`

### Grain

One row per `order_date` and `city_id`, aggregated from `gold.fact_order`. Because `fact_order` is at order grain, `count(*)` counts order rows in each date-and-city group.

### Columns and calculations

| Output column | Meaning in this SQL |
|---|---|
| `order_date`, `city_id` | Grouping dimensions |
| `orders` | Number of order rows in the group |
| `delivered_orders` | Number whose `order_status` equals `delivered` |
| `cancelled_orders` | Number whose status starts with `cancelled` |
| `gross_booking_amount` | Sum of order `total_amount` values |
| `avg_delivery_minutes` | Average of non-null `actual_delivery_minutes` values |
| `sla_success_rate` | Average of a 1/0 expression for the SLA flag |

The rate is a **fraction from 0 to 1**, not a percentage from 0 to 100. For example, `0.92` represents 92% under this calculation. The `CASE` expression returns `0` for a false or null `delivered_within_sla`, so rows without an SLA value are included in the denominator as non-successes. Confirm that this is the intended business definition before presenting the rate as a definitive KPI.

`gross_booking_amount` is not net profit. The query sums `total_amount` and does not subtract operating costs, refunds, or other expenses. If rows can contain different currencies, the view also does not group by or convert currency before summing.

## View 2: `gold.vw_delivery_sla_analysis`

### Grain and join

One row per `delivery_date`, `city_id`, `courier_id`, and `vehicle_type`. It reads `gold.fact_delivery` and left-joins `gold.dim_courier` using the courier surrogate key (`courier_sk`).

A left join retains the fact row when no matching courier dimension row is found; `vehicle_type` will be null for that row. The group-by includes `vehicle_type`, so groups with different vehicle types remain separate.

### Columns and calculations

- `deliveries` is `count(*)`, i.e. the number of source rows in each group.
- `avg_prep_minutes`, `avg_pickup_wait_minutes`, and `avg_courier_travel_minutes` average the corresponding non-null stage durations.
- `sla_success_rate` is a 0-to-1 fraction calculated from a 1/0 SLA expression, with null flags counted as 0.

**Important metric caveat:** the project's `fact_delivery` table is built by selecting from every row in `fact_order` without filtering by order status. Consequently, `count(*) AS deliveries` can include cancelled or otherwise undelivered orders. The view currently labels every such fact row as a delivery. Before using this count as a delivered-shipment KPI, decide whether to filter to completed deliveries or rename the measure to reflect its actual population.

## View 3: `gold.vw_merchant_profitability`

This view selects business-friendly fields from the already-materialized `gold.agg_merchant_daily_performance` table. It has no additional `GROUP BY`, join, or aggregation of its own; its grain and measures come from that table.

The selected fields include the order date, merchant, city and cuisine attributes, order counts, gross booking amount, estimated platform commission, average delivery duration, and SLA rate.

Despite the view name, this is **not a complete profitability calculation**. In the gold aggregate, `estimated_platform_commission` is estimated from order subtotal and the merchant commission rate. The view does not account for all revenue adjustments, refunds, incentives, delivery costs, support costs, or other expenses. Explain that distinction when giving the view to Genie users.

## View 4: `dq.vw_failed_record_analysis`

This view makes individual quarantined source records available alongside their data-quality rule description. It reads:

- `dq.dq_failed_records` as `r`, which stores the run, rule, source table, severity, failure time, and serialized source row.
- `dq.dq_rule_results` as `rr`, which supplies the human-readable rule description.

The left join uses both `run_id` and `rule_id`. That combination associates a failed record with the rule result from the same data-quality run. The left join retains a quarantine record if its matching rule description is absent; the description will be null.

`source_record_json` contains the complete failed source row serialized as JSON. It can include sensitive or otherwise restricted data. Give the view and any Genie space access only to users who are authorized to see those source fields, and apply the project's Unity Catalog governance requirements. This view is intended for troubleshooting, not broad executive reporting.

## View 5: `dq.vw_dq_rule_trends`

### Grain

One row per `rule_id`, `source_table`, `severity`, and `checked_date`. `date(checked_at)` converts the check timestamp to a calendar date, so multiple checks of the same rule on the same day are grouped together.

### Measures

- `executions`: number of recorded rule-result rows in the group.
- `failed_executions`: number of rows where `status = 'failed'`.
- `failed_records`: sum of positive `failed_record_count` values.

The DQ notebook writes a result row for each evaluated rule and uses `failed_record_count = -1` for a skipped-missing-table rule. Therefore, `executions` includes skipped result rows, but `failed_records` ignores the `-1` sentinel because it adds only values greater than zero. A skipped check is not the same as a passing check; use `status` and the detailed results table when distinguishing them.

The view groups by `severity` as well as rule and source, so a change in a rule's severity would produce separate groups on dates when each severity was recorded.

## PySpark and Spark SQL concepts used

### `spark.sql(...)`

`spark.sql` executes SQL using the active Spark session. In this notebook, it runs `USE CATALOG`, the five `CREATE OR REPLACE VIEW` statements, and the final `SHOW VIEWS` statements. The `f"""...{catalog}..."""` syntax is a Python f-string: Python inserts the widget value into the SQL text before sending it to Spark.

### SQL aggregation and group grain

`GROUP BY` defines what one output row represents. `count`, `sum`, and `avg` then calculate values for each group. When you change the grouping columns, you change the grain and therefore the meaning of the measures.

### Conditional aggregation

Expressions such as:

```sql
sum(CASE WHEN order_status = 'delivered' THEN 1 ELSE 0 END)
```

turn each matching row into `1` and every other row into `0`, then sum those values. `avg(CASE WHEN delivered_within_sla THEN 1 ELSE 0 END)` calculates the fraction of rows whose expression evaluates to `1`; in this script, null flags take the `ELSE 0` path.

### Joins and aliases

`fd` and `dc` are table aliases for `fact_delivery` and `dim_courier`. Aliases make it clear which table supplies a column when a query joins multiple tables. `LEFT JOIN` keeps all rows from the left-hand table even if the right-hand table has no match.

### `display(...)`

The final calls pass the Spark DataFrames returned by `spark.sql("SHOW VIEWS ...")` to Databricks `display(...)`. This is a notebook-friendly way to inspect the view names. It is not a test that executes every view's query or verifies the business meaning of each metric.

## Running and validating the notebook

1. Make sure the required gold and DQ source tables exist and have completed their upstream writes.
2. Run the `publish_genie_assets` task in the lakehouse job, or run this notebook interactively with the correct `catalog` widget value.
3. Review the `SHOW VIEWS` output for the `gold` and `dq` schemas.
4. Query each view directly and compare a few rows and totals against its source table.
5. Add the views to the intended Genie space and define any required business instructions, synonyms, or example questions separately.
6. Verify Unity Catalog permissions, especially before exposing `source_record_json`.

The project includes sample Genie-style SQL questions in [`sql/02_genie_questions.sql`](../../sql/02_genie_questions.sql). Those are useful starting points for validating the views, but this publishing notebook does not run them.

## Useful related files

- [`02_build_gold_facts.py`](../04_gold/02_build_gold_facts.py) - produces gold facts and the merchant daily aggregate.
- [`01_run_data_quality.py`](../03_dq/01_run_data_quality.py) - writes rule results and quarantined records.
- [`jobs.yml`](../../resources/jobs.yml) - defines where view publication sits in the pipeline.
- [`02_genie_questions.sql`](../../sql/02_genie_questions.sql) - example questions and SQL against the published views.

