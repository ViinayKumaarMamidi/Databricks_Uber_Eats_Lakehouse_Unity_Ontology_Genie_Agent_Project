# Silver Transformations - Beginner's Guide

This guide explains [`silver_transforms.py`](./silver_transforms.py), a small module of reusable PySpark DataFrame transformations used to prepare selected bronze data for the silver layer.

The functions in this module **return transformed DataFrames**. They do not read tables, create temporary views, write Delta tables, or run Databricks Jobs. The notebook that calls them is responsible for connecting the bronze inputs to silver outputs.

## Where this module is used

The main production call site is the Databricks notebook [`01_build_silver.py`](../../notebooks/02_silver/01_build_silver.py). That notebook:

1. Imports `clean_orders`, `clean_order_items`, and `clean_payments`.
2. Reads the corresponding bronze raw table with `spark.table(...)`.
3. Passes the DataFrame to the cleaning function.
4. Registers the returned DataFrame as a temporary SQL view.
5. Merges that view into a silver Delta table using the appropriate business key.

| Function | Notebook input | Notebook intermediate view | Silver output | Merge key |
|---|---|---|---|---|
| `clean_orders` | `<catalog>.bronze.orders_raw` | `v_orders_clean` | `<catalog>.silver.orders` | `event_id` |
| `clean_order_items` | `<catalog>.bronze.order_items_raw` | `v_order_items_clean` | `<catalog>.silver.order_items` | `order_id`, `line_number` |
| `clean_payments` | `<catalog>.bronze.payments_raw` | `v_payments_clean` | `<catalog>.silver.payments` | `payment_id` |

`with_missing_columns` is called internally by `clean_orders`; it is not called directly by the notebook.

The functions are also exercised by [`test_silver_transforms.py`](../../tests/test_silver_transforms.py). The tests create small Spark DataFrames with duplicate versions and check that the latest row, types, and selected values are correct.

## Imports and type hints

```python
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
```

- `DataFrame` is the input and output type used for Spark tabular data.
- `Window` defines groups and ordering for window calculations such as `row_number`.
- `functions as F` is a common PySpark alias for functions such as `col`, `lit`, `to_timestamp`, and `row_number`.
- `from __future__ import annotations` postpones evaluation of type annotations. It does not change how the Spark transformations execute.

## Function 1: `with_missing_columns`

```python
def with_missing_columns(df: DataFrame, defaults: dict[str, object]) -> DataFrame:
```

This helper makes a DataFrame's schema consistent when older source data does not have newer optional columns.

### How it works

1. Starts with the input DataFrame (`enriched_df = df`).
2. Iterates through each column name and default value in `defaults`.
3. Checks `enriched_df.columns` to see whether that column exists.
4. If it is absent, uses `withColumn` and `F.lit(default_value)` to add it.
5. Returns the resulting DataFrame.

In the current code, `clean_orders` calls it with:

```python
{
    "app_version": None,
    "order_surface": None,
    "_rescued_data": None,
}
```

This allows older order files, which may predate `app_version` and `order_surface`, to be processed by the same downstream `select` as newer files. `None` becomes a Spark null value.

**Important:** this helper adds a column only when it is absent. It does not replace null values in a column that already exists, fill nulls row by row, or cast an existing column to a new type.

## Function 2: `clean_orders`

```python
def clean_orders(raw_orders_df: DataFrame) -> DataFrame:
```

This function creates a stable silver shape for order records and keeps one version per `event_id`.

### Step 1: Add optional columns if needed

It calls `with_missing_columns` for `app_version`, `order_surface`, and `_rescued_data`. This handles schema differences between older and newer bronze batches.

### Step 2: Select and cast the silver columns

`prepared_df.select(...)` explicitly names each output column. This has two effects:

- It casts values to the types expected by downstream consumers.
- It drops source columns that are not included in the select list.

Examples of the output types include:

- Identifiers and descriptive fields such as `event_id`, `order_id`, and `order_status` become `STRING`.
- `placed_at`, `accepted_at`, `prepared_at`, `picked_up_at`, `delivered_at`, and `_ingest_ts` become timestamps.
- `subtotal_amount` and `discount_amount` become `DECIMAL(12,2)`.
- `estimated_delivery_minutes` and `schema_version` become integers.
- `_source_file` and `_rescued_data` become strings.

`F.col("column_name")` refers to a DataFrame column. `.cast(...)` requests a type conversion, and `.alias(...)` sets the output column name. `F.to_timestamp(...)` parses a value as a timestamp.

### Step 3: Keep the latest version per event

```python
latest_window = Window.partitionBy("event_id").orderBy(F.col("_ingest_ts").desc())
```

This defines a window group for each `event_id`, ordering versions newest-ingested first. The function then:

1. Adds a temporary `_rn` column using `F.row_number()`.
2. Keeps rows where `_rn = 1`.
3. Drops `_rn` so it is not part of the output schema.

The returned DataFrame has at most one row per `event_id`. The selection rule uses `_ingest_ts`, not `placed_at` or another business event time. If two versions have the same `event_id` and identical `_ingest_ts`, the code does not define a secondary tie-breaker, so the selected row is not guaranteed to be deterministic.

## Function 3: `clean_payments`

```python
def clean_payments(raw_payments_df: DataFrame) -> DataFrame:
```

This function standardizes payment data and keeps the latest ingested version per `payment_id`.

It explicitly selects payment identifiers, status, method, amounts, timestamps, currency, and ingestion lineage. Money fields (`subtotal_amount`, `delivery_fee`, `service_fee`, `tax_amount`, `discount_amount`, and `total_amount`) are cast to `DECIMAL(12,2)`. Payment authorization and capture times are converted with `F.to_timestamp`.

It then uses a window partitioned by `payment_id`, sorted by `_ingest_ts` descending, to keep only the latest version. For example, an updated payment record can replace an earlier `authorized` row with a later `captured` row.

Because the function uses an explicit `select`, other raw columns not listed in the function are not included in its output.

## Function 4: `clean_order_items`

```python
def clean_order_items(raw_order_items_df: DataFrame) -> DataFrame:
```

An order can have multiple line items, so `order_id` alone is not unique. The function standardizes the line-item columns and keeps one latest version per `(order_id, line_number)`.

It casts:

- `order_id`, `menu_item_id`, and `merchant_id` to strings.
- `line_number` and `quantity` to integers.
- `unit_price` and `line_total` to `DECIMAL(12,2)`.
- `_ingest_ts` to a timestamp and `_source_file` to a string.

The window partitions by both `order_id` and `line_number`, then orders by `_ingest_ts` descending. It uses `row_number()` to keep the most recently ingested copy of each order line and drops the temporary `_rn` field.

## PySpark concepts used in this module

### DataFrames are distributed query plans

A Spark DataFrame represents tabular data distributed across a Spark cluster. Operations such as `select`, `withColumn`, and `where` usually build a **lazy query plan**: Spark records what to do without immediately processing all the rows.

The functions here return DataFrames and do not call actions such as `.collect()` or `.count()`. The notebook's later Delta `MERGE` causes Spark to evaluate the plan and write the results.

### Column expressions

`F.col("quantity")` creates an expression that points to the `quantity` column. It is not a Python value containing one row's quantity. PySpark functions such as `cast`, `alias`, and `to_timestamp` compose expressions Spark evaluates across the distributed dataset.

### Window functions are different from table partitions

`Window.partitionBy(...)` groups rows for a calculation such as `row_number()`. It does not physically partition the Delta table or specify a storage layout. Here it defines the group within which duplicate versions are ranked.

`row_number()` gives each row a rank within its window. Sorting by `_ingest_ts` descending makes the newest ingestion rank 1. Filtering on `_rn = 1` is the deduplication step.

### Why use decimal for money?

`DECIMAL(12,2)` is fixed precision: up to 12 total digits, with 2 digits after the decimal point. It is more appropriate for financial values than floating-point types, which can represent some decimal fractions approximately.

### Null and missing-column behavior

- `F.lit(None)` creates a null literal for a missing optional field.
- `with_missing_columns` checks whether a column is in the schema; it does not check whether individual rows contain nulls.
- A `None`-filled optional field remains null through its later cast to string.
- The transforms expect required columns such as `event_id`, `payment_id`, `_ingest_ts`, and the order-line keys to exist. An absent required column will cause Spark to fail when it analyzes the select or window.

## What this module does not do

- It does not connect to Unity Catalog or choose a catalog.
- It does not read a table or file path; the caller provides a DataFrame.
- It does not create temporary views, Delta tables, or perform a `MERGE`.
- It does not remove invalid records based on business rules or run silver data-quality checks.
- It does not filter to a particular `batch_date`.

The Databricks notebook handles table I/O, temporary views, and merges. Later quality-check notebooks and gold transformations handle validation and additional business logic.

## Tests and learning path

The test module builds small local Spark DataFrames and checks the public behavior of the cleaning functions:

- The order test verifies latest-event deduplication, decimal/integer casting, and null defaults for optional columns.
- The payment test verifies latest-payment selection and fixed-decimal amounts.
- The order-item test verifies one row per order line and integer quantity aggregation.

For a practical walkthrough, read the files in this order:

1. [`silver_transforms.py`](./silver_transforms.py) to see the reusable transformations.
2. [`01_build_silver.py`](../../notebooks/02_silver/01_build_silver.py) to see how those functions connect to bronze and silver tables.
3. [`test_silver_transforms.py`](../../tests/test_silver_transforms.py) to see small examples of the expected results.

