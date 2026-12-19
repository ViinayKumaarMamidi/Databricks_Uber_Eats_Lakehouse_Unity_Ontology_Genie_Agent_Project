# Build Gold Facts - Beginner's Guide

This guide explains [`02_build_gold_facts.py`](./02_build_gold_facts.py), a Databricks notebook that combines trusted silver records and gold dimensions into analytic fact tables and aggregates.

The notebook uses both:

- A reusable PySpark DataFrame transformation, `build_fact_order`, from [`../../src/uber_eats_lakehouse/gold_transforms.py`](../../src/uber_eats_lakehouse/gold_transforms.py).
- Spark SQL statements executed through Databricks' `spark` session.

## What this notebook does

```text
Silver entities + SCD2 dimensions
               |
               v
          Gold fact tables
               |
               v
     Merchant/city aggregates
```

Gold tables are shaped for business analysis: one row per order, order item, payment, refund, support ticket, or courier-hour, plus daily/hourly aggregates.

## Where this notebook runs in the project

The bundle workflow runs the dimensions notebook before this notebook, then publishes Genie assets after it. The order and task dependencies are defined in [`../../resources/jobs.yml`](../../resources/jobs.yml).

The notebook reads silver tables and SCD Type 2 dimensions. It creates these gold tables:

| Output table | Grain / purpose |
|---|---|
| `gold.fact_order` | One row per order, enriched with payment amounts and customer, merchant, and courier surrogate keys. |
| `gold.fact_order_item` | One row per order line, enriched with the historical menu-item surrogate key. |
| `gold.fact_delivery` | One row per order, with time spent in delivery lifecycle stages and SLA fields. |
| `gold.fact_payment` | One row per payment, with order-level customer and merchant context when available. |
| `gold.fact_refund` | One row per refund, with order context when available. |
| `gold.fact_customer_support` | One row per support ticket, with order context and resolution time. |
| `gold.fact_courier_location_hourly` | One row per courier and hour, summarizing location telemetry. |
| `gold.agg_merchant_daily_performance` | One row per date and merchant context. |
| `gold.agg_city_hourly_marketplace_health` | One row per date, hour, and city. |

Every output table is qualified with the catalog selected by the notebook's `catalog` widget.

## Catalog and Python import setup

The `catalog` widget defaults to `ue_marketplace_lakehouse_dev`; a bundle job can pass the catalog for its deployment target. The notebook reads its workspace path, finds the uploaded project root, and adds candidate project and `src` folders to Python's `sys.path`.

`sys.path` is Python's module search path. It lets the notebook import `build_fact_order` from the project's shared source code when running from a bundle deployment or during interactive Databricks development.

## The shared PySpark transformation: `build_fact_order`

The function is defined in `gold_transforms.py`. It takes five Spark DataFrames:

1. `orders_df`
2. `payments_df`
3. `dim_customer_df`
4. `dim_merchant_df`
5. `dim_courier_df`

The notebook supplies them from `<catalog>.silver.orders`, `<catalog>.silver.payments`, and the three SCD2 gold dimensions.

### Historical dimension joins

The function aliases each input (`o`, `p`, `c`, `m`, and `d`) so columns with similar names can be referenced unambiguously. It uses left joins:

- Orders to payments on `order_id`.
- Orders to customer dimension on `customer_id` **and** `placed_at BETWEEN valid_from AND valid_to`.
- Orders to merchant dimension on `merchant_id` and the same effective-time condition.
- Orders to courier dimension on `courier_id` and the same effective-time condition.

The timestamp condition is the SCD2 lookup: it chooses the version that was effective when the order was placed, rather than always joining to the latest dimension row. Because these are left joins, an order remains in the result if a payment or dimension version is missing; the related columns, such as a surrogate key, can be null.

The function filters out orders with a null `order_id`, selects the columns required by the fact, derives `order_date` and `order_hour` from `placed_at`, and calculates:

- `actual_delivery_minutes`: elapsed seconds between `placed_at` and `delivered_at`, converted to minutes and cast to an integer.
- `delivered_within_sla`: false when the order has no `delivered_at`; otherwise true when delivery is no more than `estimated_delivery_minutes + 10`.
- `gold_updated_at`: the current Spark timestamp.

Finally, a window partitions the result by `order_id`, ranks by `placed_at` descending, and keeps row number 1. This is a final guard for the one-row-per-order grain if joins or replayed source records produce duplicate candidates.

The function returns a DataFrame. The notebook registers it as the temporary view `v_fact_order`, then writes that view to `gold.fact_order`.

## Gold fact and aggregate builds

Each SQL statement uses `CREATE OR REPLACE TABLE ... USING DELTA AS SELECT ...`. This materializes a Delta table from the query and replaces its contents on each run. These are full rebuilds, not append-only incremental writes.

### Order fact and grain assertion

The order fact uses `build_fact_order`. After writing it, the notebook groups by `order_id`, finds IDs with more than one row, and counts those duplicate groups.

`collect()` brings the single count result to the Python driver. If the count is greater than zero, the notebook raises an exception. The `fact_order` table has already been created at that point, but downstream statements in this notebook will not run after the error.

### Order-item fact

`gold.fact_order_item` starts from `silver.order_items` and left joins:

- `gold.fact_order` by `order_id`, to get the order's placement time and date.
- `gold.dim_menu_item` by `menu_item_id` and an effective interval containing `fact_order.placed_at`.

It outputs the line number, item and merchant natural IDs, `menu_item_sk`, order date, quantity, unit price, line total, and a build timestamp. Rows with a null `order_id` are excluded. Because the joins are left joins, an item row can remain even when no order fact or matching menu-item version is available.

### Delivery fact

`gold.fact_delivery` projects delivery-related fields from `gold.fact_order`. `timestampdiff(MINUTE, start, end)` derives elapsed minutes for acceptance, preparation, pickup wait, and courier travel. Missing endpoints yield null duration values. The output also keeps the overall actual delivery duration and SLA result.

### Payment fact

`gold.fact_payment` starts from `silver.payments` and left joins the order fact by `order_id`. It preserves payment identifiers, status, method, monetary fields, currency, and payment timestamps; it derives `payment_date` from `authorized_at` and adds customer/merchant/city context from the order fact. A payment with no matching order is retained with null order-derived fields.

### Refund fact

`gold.fact_refund` starts from `silver.refunds`. It derives `refund_date` and `requested_at` from `requested_at`, casts `refund_amount` to `DECIMAL(12,2)`, and left joins to `fact_order` for customer, merchant, and city context. The left join preserves refunds even if the corresponding order is unavailable.

### Customer support fact

`gold.fact_customer_support` starts from `silver.support_tickets`, keeps the ticket and order identifiers, reason, priority, and status, and adds order-derived customer/merchant/city context where available. It parses the open and close timestamps and calculates `resolution_hours`. If a timestamp is missing, the corresponding parsed time or duration can be null.

### Hourly courier-location aggregate

`gold.fact_courier_location_hourly` groups silver telemetry by:

```text
courier_id, date_trunc('HOUR', event_ts)
```

It outputs a count of location points, average speed, minimum and maximum battery percentage, and a build timestamp. This reduces point-level telemetry into one summary row per courier per hour.

### Daily merchant performance aggregate

`gold.agg_merchant_daily_performance` groups order facts by order date and merchant attributes. It calculates:

- Total order rows.
- Delivered and cancelled order counts with conditional `CASE` expressions.
- Sum of `total_amount` as `gross_booking_amount`.
- Estimated commission as `subtotal_amount * commission_rate`.
- Average actual delivery minutes.
- Average of a 1/0 SLA expression as `sla_success_rate`.

The merchant dimension is left joined by `merchant_sk`, preserving fact groups if merchant context is unavailable. The SLA expression averages across the rows in the group; it is not explicitly filtered to delivered orders.

### Hourly city marketplace aggregate

`gold.agg_city_hourly_marketplace_health` groups `fact_order` by order date, order hour, and city ID. It counts orders and delivered/SLA-success rows, averages actual delivery time, and sums total amount.

## PySpark and Spark SQL concepts used

### Spark DataFrames

A DataFrame is Spark's distributed, schema-aware representation of tabular data. `spark.table(...)` creates a DataFrame for a table. Transformations such as `.join(...)`, `.select(...)`, and `.where(...)` build a plan that Spark evaluates when an action or write requires results.

`build_fact_order` uses the DataFrame API, while the rest of the notebook primarily writes SQL strings with `spark.sql(...)`.

### `createOrReplaceTempView`

`createOrReplaceTempView("v_fact_order")` registers a DataFrame under a SQL name for the current Spark session. It does not create a durable table. The following `CREATE OR REPLACE TABLE` statement reads the view and persists its rows.

### Join aliases and left joins

Aliases such as `.alias("o")` let SQL-style column expressions distinguish columns from different inputs, for example `o.order_id` versus `p.order_id`. A left join returns all rows from its left side and fills right-side columns with null when there is no match.

### PySpark column expressions in `build_fact_order`

- `F.col("o.order_id")` creates a reference to a Spark column; it is not a Python scalar value.
- `.alias("o")` gives a DataFrame a short name so expressions can distinguish columns from joined inputs.
- `F.to_date(...)` extracts a date from the placement timestamp, and `F.hour(...)` extracts its hour-of-day.
- `.cast("long")` converts timestamps to epoch seconds for duration arithmetic; dividing the difference by `F.lit(60)` converts seconds to minutes, and `.cast("int")` produces an integer duration.
- `F.lit(value)` turns a Python constant into a Spark column expression.
- `F.when(...).otherwise(...)` builds a conditional column expression. Here it returns false when `delivered_at` is missing, otherwise compares actual delivery duration with the estimate plus a 10-minute buffer.
- `F.current_timestamp()` creates the `gold_updated_at` value as part of the Spark plan.

### Temporal joins

`BETWEEN valid_from AND valid_to` checks whether a fact timestamp belongs to an SCD2 dimension version's validity interval. This is how a fact receives the appropriate historical surrogate key.

### Window functions

`Window.partitionBy("order_id").orderBy(...)` defines groups and a ranking order for `row_number()`. The transform keeps the newest `placed_at` candidate per order. This window is a calculation; it does not physically partition the table.

### Aggregations and conditional counts

SQL `GROUP BY` produces one row per group. `count`, `sum`, `avg`, `min`, and `max` calculate measures for each group. `CASE WHEN condition THEN 1 ELSE 0 END` turns a condition into a numeric value that can be summed or averaged.

### `collect()` and driver results

Most Spark work is distributed on executors. `collect()` transfers result rows to the driver process. Here the query returns one aggregate row, so collecting it is bounded and lets the Python `if` statement decide whether to raise an exception. Avoid collecting large fact datasets this way.

### Delta table replacement

`CREATE OR REPLACE TABLE ... USING DELTA AS SELECT ...` writes a Delta table from a query and replaces the previous table contents. This is simple for full-refresh tables but can require reprocessing all source rows each run. It is different from the incremental `MERGE` pattern used by earlier silver processing.

## Important behavior and assumptions

- **Full refresh:** Every output table is created or replaced from its query each run. The notebook does not filter source data by `batch_date`.
- **Fact order duplicate guard:** The duplicate counter counts duplicated `order_id` groups, not the number of extra rows. If triggered, `fact_order` has already been written, but later table builds in this notebook stop.
- **Join cardinality:** Temporal dimension joins assume validity intervals do not overlap for a natural key. Overlapping intervals can multiply fact rows; the final order window can hide that by retaining only one candidate, but which candidate wins may be ambiguous when `placed_at` ties.
- **Multiple payments per order:** `build_fact_order` left joins payment rows by `order_id`. If there are multiple payment rows for one order, the final one-row-per-order window is ordered only by `placed_at`; ties do not have a secondary deterministic ordering.
- **Missing dimension version:** Left joins preserve the fact but can leave its surrogate key null. Check SCD2 dimension intervals and the fact timestamp if that occurs.
- **Final inventory display:** `SHOW TABLES ... LIKE 'fact*'` displays names beginning with `fact`; it does not list the aggregate tables whose names begin with `agg_`.

## Tests and review

[`../../tests/test_gold_transforms.py`](../../tests/test_gold_transforms.py) tests `build_fact_order` with a small Spark example. It verifies historical customer lookup using the order timestamp, merchant/courier keys, delivery duration, SLA result, and payment enrichment.

The SQL-built item, delivery, payment, refund, support, hourly, and aggregate tables are not exercised by that focused test. The final `SHOW TABLES` is an inventory check, not a row-level correctness check.

