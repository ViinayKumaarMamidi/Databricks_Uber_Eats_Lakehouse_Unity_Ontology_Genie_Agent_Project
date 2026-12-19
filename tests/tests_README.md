# Lakehouse Tests - Junior Data Engineer Guide

This guide explains the Python files in the `tests` folder. These tests check reusable PySpark transformations and data-quality logic using small local Spark DataFrames. They are fast feedback for code changes, but they are not an end-to-end Databricks deployment or pipeline test.

## Files in this folder

| File | Role |
|---|---|
| [`conftest.py`](./conftest.py) | Defines the shared local Spark session fixture used by tests |
| [`test_silver_transforms.py`](./test_silver_transforms.py) | Tests standardization and deduplication for silver orders, payments, and order items |
| [`test_native_quality.py`](./test_native_quality.py) | Tests record-level Spark data-quality rules and quarantine payload creation |
| [`test_gold_transforms.py`](./test_gold_transforms.py) | Tests order-fact construction and historical SCD Type 2 dimension lookups |

Pytest discovers files named `test_*.py` and functions named `test_*`. `conftest.py` is not a test module itself; pytest loads its fixtures automatically for tests in this folder and its subfolders.

## Shared Spark fixture: `conftest.py`

The `spark` fixture creates one Spark session for the entire pytest session:

- `scope="session"` means the same session is reused by all tests instead of starting one for each test function.
- `local[2]` runs Spark locally with two worker threads; no Databricks cluster is involved.
- The Spark UI is disabled and shuffle partitions are reduced to two to keep small test workloads lightweight.
- `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` are set to the current Python executable so Spark's driver and worker processes use the same interpreter as pytest.
- The fixture uses `yield` to provide the session to tests, then calls `session.stop()` during teardown.

Tests request this fixture by including a parameter named `spark`, for example `def test_example(spark):`. Pytest resolves that argument automatically.

## `test_silver_transforms.py`

These tests call the reusable functions in `src/uber_eats_lakehouse/silver_transforms.py`. Their purpose is to verify the contracts expected from the silver layer before downstream data-quality and gold processing.

### `test_clean_orders_deduplicates_latest_event_and_casts_types`

The fixture has two order rows with the same `event_id`, but different ingestion timestamps and source files. It checks that:

- The latest ingested version is retained.
- The subtotal is cast to a fixed-precision decimal and rounded to two decimal places.
- The estimated delivery duration is cast to an integer.
- Optional schema-evolution field `app_version` is present in the output with a null value when it was absent in the input.

This covers both replay/correction handling and a stable output schema for batches that predate newer source columns.

### `test_clean_payments_deduplicates_and_casts_money_fields`

The fixture contains two versions of the same `payment_id`: an earlier `authorized` row and a later `captured` row. It checks that the latest payment state wins and that `total_amount` is represented as a `Decimal`, not an imprecise binary floating-point value.

### `test_clean_order_items_keeps_latest_order_line`

The test uses two versions of the same order line, identified by `order_id` plus `line_number`. It checks that the newer quantity is kept and that there is only one output row for that line.

The quantity sum assertion also checks that the quantity field was converted to a numeric type before aggregation.

## `test_native_quality.py`

These tests call the functions in `src/uber_eats_lakehouse/native_quality.py`. A quality function returns a Spark DataFrame containing the rows that failed its rule; it does not itself write to a quarantine table.

### `test_order_quality_checks_find_missing_keys_and_bad_timestamps`

The fixture has a valid order, an order with a missing `order_id`, and an order whose `delivered_at` timestamp occurs before `picked_up_at`. It checks that the required-key rule finds the missing key and that the lifecycle rule finds the invalid timestamp order.

### `test_payment_and_order_item_quality_checks_find_invalid_amounts`

The payment fixture includes a valid payment, one with a missing payment ID, and one with a negative subtotal. The order-item fixture includes a valid line and a line with quantity zero. Assertions verify that the payment-key, non-negative-payment-amount, and positive-item-amount rules each return the expected failing row count.

### `test_referential_quality_and_quarantine_payload`

The test supplies one order whose merchant exists and another whose merchant is absent. It verifies that the left-anti join returns only the unmatched order. It then passes that row to `quarantine_payload(...)` and checks that the output includes the run ID, rule ID, and original row serialized as JSON.

The production DQ notebook is responsible for persisting these payloads and recording run results; that orchestration is outside the scope of this unit test.

## `test_gold_transforms.py`

### `test_build_fact_order_resolves_scd2_dimension_by_order_timestamp`

This test calls `build_fact_order(...)` from `src/uber_eats_lakehouse/gold_transforms.py` using small input DataFrames for orders, payments, and customer/merchant/courier dimensions.

The customer dimension contains two historical versions for the same natural key. The order is placed during the later version's validity interval. Assertions check that the resulting fact:

- Uses the customer surrogate key for the version active when the order was placed.
- Resolves merchant and courier surrogate keys.
- Calculates actual delivery duration from the timestamps.
- Sets the SLA flag according to the test timestamps and estimate.
- Carries the joined payment total.

This is an important temporal-join test: a fact should preserve the dimension attributes valid at event time, rather than always joining to the latest dimension record.

## Spark execution concepts in these tests

### DataFrames are lazy

Creating a DataFrame or calling a transformation generally builds a Spark execution plan; it does not immediately compute all rows. Actions such as `count()` and `collect()` trigger execution:

- `count()` returns a row count to Python.
- `collect()` brings all selected rows to the local driver process.

These tests use tiny fixtures so collecting rows is reasonable. Avoid collecting large production datasets to the driver.

### Assertions describe expected behavior

Each `assert` compares the actual result with a small expected value. A failed assertion makes pytest mark that test as failed and show the expected and actual values. A passing test gives evidence for the specific behavior it covers, not proof that every code path or production scenario is correct.

### Fixed-precision money

The tests use `decimal.Decimal` for monetary outputs. Decimal values represent fixed-precision amounts more appropriately than Python binary floating-point values, which can introduce small representation errors in arithmetic.

### Small, intentional fixtures

Each test creates only the records needed for its scenario. For example, a deduplication test needs two versions of one key, while a referential test needs one known and one unknown merchant. This makes failures easier to understand and keeps local Spark execution manageable.

## Run the tests

Run commands from the project root (the directory containing `pyproject.toml`). The project requires Python 3.10 or newer; PySpark local tests also require a compatible Java installation. The GitHub workflow currently uses Python 3.11 and Java 17.

Install the project's development dependencies in the intended virtual environment:

```powershell
python -m pip install -e ".[dev]"
```

Run all tests:

```powershell
python -m pytest -q tests
```

Run one module while developing:

```powershell
python -m pytest -q tests/test_silver_transforms.py
python -m pytest -q tests/test_native_quality.py
python -m pytest -q tests/test_gold_transforms.py
```

The GitHub Actions workflow runs `pytest -q` after installing the same `.[dev]` dependencies. It sets PySpark interpreter variables and disables automatic pytest plugin loading to make its test environment more predictable.

## What these tests do not cover

The current tests do not:

- Connect to a Databricks workspace or Unity Catalog.
- Run Auto Loader, Databricks notebooks, DAB deployment, or Databricks Jobs.
- Write to or read from Delta tables or a production landing volume.
- Validate every transformation function or every possible input edge case.
- Verify that end-to-end pipeline outputs match business expectations for a full generated batch.

Use them together with bundle validation, code review, and a controlled dev-workspace pipeline run when validating a broader change.

## A simple pattern for adding a test

1. Pick one behavior or edge case to verify.
2. Build the smallest Spark DataFrame that demonstrates it.
3. Call the transformation or quality function under test.
4. Trigger Spark execution with `count()`, `collect()`, or another suitable action.
5. Assert the expected row count, values, schema, or metadata.
6. Run the new test directly, then run the full `tests` folder.

For example, to test a new silver rule, follow the focused fixture-and-assertion style in [`test_native_quality.py`](./test_native_quality.py). Keep tests deterministic and avoid depending on live services or data outside the test.

