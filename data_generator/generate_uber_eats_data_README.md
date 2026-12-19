# Uber Eats Synthetic Data Generator - Beginner's Guide

This guide explains [`generate_uber_eats_data.py`](./generate_uber_eats_data.py), a local Python script that creates synthetic marketplace source files for the Uber Eats lakehouse demo. It generates daily partitions in JSONL and CSV formats. The files are intended for later upload to a Databricks Unity Catalog volume and ingestion by Auto Loader.

The script uses Python's standard library only. It does not connect to Databricks, upload data, or run Spark.

## What the script generates

Each simulated order is the starting point for multiple independent source feeds. The resulting records are deliberately separated into dataset folders so the lakehouse can ingest and join them like data arriving from different systems.

| Output folder | File format | Approximate record grain |
|---|---|---|
| `orders` | JSONL | One order snapshot per order |
| `order_events` | JSONL | One row per order lifecycle event |
| `order_items` | JSONL | One row per item line on an order |
| `payments` | CSV | One payment row per order |
| `refunds` | JSONL | One row per generated refund; many orders have none |
| `ratings` | JSONL | One row per generated rating; only some delivered orders are rated |
| `courier_locations` | JSONL | One row per synthetic courier location point |
| `support_tickets` | JSONL | One row per generated support ticket |
| `merchant_snapshots` | JSONL | Merchant attributes for each batch date |
| `customer_snapshots` | JSONL | A sample of customer attributes for each batch date |
| `courier_snapshots` | JSONL | A sample of courier attributes for each batch date |
| `menu_item_snapshots` | JSONL | Menu item attributes for each batch date |
| `_manifest` | JSONL | One run-level record with generation settings |

JSONL means newline-delimited JSON: each line is a separate JSON object, not one large JSON array. Payments use CSV to demonstrate ingestion from more than one file format. Related records are not nested inside the order JSON; they are stored in their own feeds and linked through identifiers such as `order_id`, `customer_id`, and `merchant_id`.

The exact row counts vary by feed. For example, an order can have one to three item rows, not every order gets a rating or support ticket, and location points are generated only for delivered orders.

## How one order is produced

`generate_order(...)` returns a bundle of records associated with one order:

1. Select a merchant, customer, and courier from the generated reference data.
2. Select an order hour using weighted probabilities, then build lifecycle timestamps in UTC.
3. Generate durations for preparation, courier wait, and travel.
4. Choose an order outcome: delivered, canceled, or failed delivery.
5. Create one order record and a payment record.
6. Create one to three item rows and lifecycle event rows.
7. Optionally create a refund, rating, and support ticket; create courier telemetry for delivered orders.
8. Return those records so `generate_dataset(...)` can add each one to the appropriate daily file.

The lifecycle timestamps are synthetic estimates, not records of real trips or calibrated local operating times. Non-delivered orders retain earlier lifecycle timestamps but have `delivered_at = null`. Each event-feed row has its own `event_id`; that identifier is separate from the `event_id` on the order record.

## Output folder layout and batch dates

For an output directory called `generated_data` and a start date of `2026-11-01`, files are placed under paths like:

```text
generated_data/
  orders/
    batch_date=2026-11-01/
      orders.jsonl
  payments/
    batch_date=2026-11-01/
      payments.csv
  merchant_snapshots/
    batch_date=2026-11-01/
      merchant_snapshot.jsonl
  _manifest/
    manifest.jsonl
```

The `batch_date=YYYY-MM-DD` folder name is intentional. It lets the ingestion workflow discover and process daily batches, and lets the upload script copy one selected date. The date in the folder is the generated batch date; the event timestamps themselves are represented in UTC with a trailing `Z`.

The `CITIES` list contains timezone names as descriptive city metadata, but the generator does not convert transaction timestamps into each city's local timezone. Timestamps are generated and written in UTC.

## Reference data and snapshot feeds

The script builds a small reference population before generating orders:

- Five cities and a fixed set of cuisine types and merchant brands.
- Merchants for each city/brand combination, including cuisine, commission rate, tier, active state, and average prep time.
- Customers with a home city, loyalty tier, and marketing preference.
- Couriers with a home city, vehicle type, sign-up channel, and active state.
- Menu items associated with each merchant.

The number of customers is `max(orders_per_day * 4, 10000)`, and the number of couriers is `max(orders_per_day, 2500)`. These are generated once per script run and reused for all of its batch dates.

Each snapshot gets an `effective_ts` at midnight UTC for its batch date. This is useful for demonstrating Slowly Changing Dimension Type 2 (SCD2) processing:

- Merchant and menu snapshots include the full corresponding entity list.
- Customer snapshots sample at most 850 customers per batch.
- Courier snapshots sample at most 420 couriers per batch.
- Missing customer or courier rows in a sampled snapshot are not explicit deletion records.

On selected days, the script changes a copy of a merchant, customer, courier, or menu item before writing that day's snapshot. The base object is not mutated. Therefore, a change may appear in one snapshot and revert to the base value in a later snapshot. These are controlled teaching examples, not persistent source-system updates.

## Controlled data-quality defects

`--defect-rate` controls three independent random checks for each order:

- **Key defect:** sets the order record's `order_id` to null.
- **Time defect:** for a delivered order, changes `delivered_at` to three minutes before `placed_at`.
- **Payment defect:** makes the payment's `subtotal_amount` negative.

For a key defect, only the order snapshot's key is made null; the payment and other child records retain the generated `order_id`. This deliberately creates a join mismatch for downstream quality checks.

The flag checks are independent. A rate is not the exact percentage of records that will fail a rule: defects can overlap, and time defects are applied only when the order has a delivery timestamp. The default is `0.0`, so these intentionally injected defects are disabled unless a positive rate is supplied. Normal outcomes such as cancellations and failed deliveries still occur at their configured rates.

Use a value between `0` and `1` for `--defect-rate`. The script converts this option to a float but does not validate its range.

## Schema evolution example

After a threshold batch offset, order rows start including `app_version` and `order_surface`. These fields are absent from earlier order files. This is intentional: it gives Auto Loader a schema-evolution scenario to handle.

The condition is `day_offset >= max(5, days // 4)`. Since `day_offset` starts at zero, a short run of five days or fewer will not include the new fields; for longer runs they begin on the batch at or beyond the calculated threshold.

## Reproducibility and generated identifiers

`generate_dataset(...)` calls `random.seed(seed)`. This makes choices made using Python's `random` module repeatable for the same inputs and Python implementation, which is useful when comparing pipeline behavior or reproducing a data-quality scenario.

The output is **not byte-for-byte reproducible** with the same seed:

- Many IDs are generated with `uuid4()`, which does not use Python's seeded `random` stream.
- The manifest contains the current `generated_at` timestamp.

The `seed` field in `_manifest/manifest.jsonl` records the configured seed; it does not mean every generated value is deterministic.

## Synthetic contact fields

Customer fields named `email_hash` and `phone_hash` are placeholders made from random UUID values with a `sha256_` prefix. They are **not actual SHA-256 hashes of email addresses or phone numbers**, and they are not derived from real personal information. Treat them as synthetic identifiers rather than as a hashing implementation.

## Command-line options

| Option | Required? | Default | Description |
|---|---:|---|---|
| `--output-dir` | Yes | None | Local root directory where generated files are written |
| `--start-date` | No | `2026-11-01` | First batch date, in `YYYY-MM-DD` format |
| `--days` | No | `45` | Number of daily batches to generate |
| `--orders-per-day` | No | `1200` | Number of order records generated for each batch date |
| `--seed` | No | `20261201` | Seed for Python's `random` module |
| `--defect-rate` | No | `0.0` | Probability used for each independent injected-defect check |

`--output-dir` is required when invoking the Python file directly. A relative output path is resolved from the current working directory. The script parses `--start-date` as a date and reports a parsing error if it does not match the expected format. Numeric values are converted to `int` or `float`, but the script does not otherwise validate ranges. Use a valid date, positive day and order counts, and a defect rate between zero and one.

## Run from PowerShell

From the project root, generate a single day's batch with the defaults for volume and seed:

```powershell
python .\data_generator\generate_uber_eats_data.py --output-dir .\generated_data --start-date 2026-11-01 --days 1 --orders-per-day 1200 --seed 20261201 --defect-rate 0.0
```

For a batch that includes injected data-quality cases, use a small positive defect rate, for example `--defect-rate 0.02`. The actual number of affected rows can differ from 2% because three independent defect checks are made per order and some defects can overlap.

The script prints the expected order total and output directory when it finishes. It writes files locally; it does **not** upload them to Databricks. The separate [`upload_landing_data_to_volume.sh`](../scripts/upload_landing_data_to_volume.sh) script uploads generated data, and [`generate_landing_data.sh`](../scripts/generate_landing_data.sh) is a Bash wrapper that supplies defaults to this Python generator.

## File writing and reruns

The JSONL and CSV writers create parent directories as needed and open each target file in write mode. If a target filename already exists, that file is replaced. The script does not clear the output directory first, however, so partitions left by an earlier run with a different date range can remain.

For a clean, unambiguous test, choose a new output directory or inspect the exact output path before rerunning. Stale partitions can be picked up by ingestion even if they were not created by the most recent invocation.

The manifest is written to `_manifest/manifest.jsonl`. It records the run timestamp, configured days and volume, expected order count, seed, and defect rate. `expected_orders` is the intended number of generated order records (`days * orders_per_day`), not a validation result or count of successfully ingested records.

## How the code is organized

- **Reference constants:** fixed cities, cuisines, brands, names, and support reasons.
- **Small helpers:** `iso_ts`, `weighted_choice`, `write_jsonl`, and `write_csv`.
- **Master-data builders:** `build_merchants`, `build_customers`, `build_couriers`, and `menu_items_for_merchants`.
- **Transaction builder:** `generate_order` creates an order and its related feed rows.
- **Snapshot writer:** `write_snapshot_files` writes effective-dated entity files for one date.
- **Dataset orchestrator:** `generate_dataset` seeds randomness, builds reference data, loops over dates and orders, writes each feed, and writes the manifest.
- **CLI entry point:** `parse_args` reads options and `main` parses the date and starts generation.

The `if __name__ == "__main__":` block calls `main()` only when this file is executed as a script. Importing it as a Python module does not automatically generate files.

## Python concepts in the generator

- **Lists and dictionaries:** hold reference entities and records with named fields.
- **Type annotations:** clarify expected inputs and outputs, for example `list[dict]` and `date`; the project requires Python 3.10 or newer.
- **Random distributions:** `random.choice` gives a uniform selection, `random.uniform` and `random.gauss` create numeric samples, and `weighted_choice` uses cumulative probabilities for intentionally uneven outcomes.
- **`datetime` and `timedelta`:** represent event times and add generated durations to timestamps.
- **`Path`:** joins output path components in an operating-system-independent way.
- **Context managers:** `with path.open(...)` closes each file even if writing raises an error.
- **`csv.DictWriter`:** writes dictionary records using a fixed header and field order.
- **JSON serialization:** `json.dumps` converts each Python dictionary to a JSON string; compact separators reduce whitespace and sorted keys keep field order consistent.
- **`argparse`:** parses command-line options and automatically provides `--help`.

## Downstream use

The generated files are designed for the project's Auto Loader ingestion notebook. The intended flow is:

1. Generate files locally.
2. Upload the dataset folders, optionally for one `batch_date`, to the Unity Catalog landing volume.
3. Run the Databricks job so Auto Loader ingests newly discovered files.
4. Build silver and gold tables and evaluate the intentionally injected defects if enabled.

The generator is a teaching-data tool. Its synthetic volumes, probabilities, IDs, timestamps, location points, and business metrics should not be treated as production data or as a realistic statistical model of a real delivery marketplace.

