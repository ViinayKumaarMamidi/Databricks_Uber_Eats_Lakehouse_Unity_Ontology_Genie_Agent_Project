# Unity Ontology Pages and Genie Setup

This file documents the published Domains and provides source-controlled
blueprints for Pages and Genie spaces. Pages and Genie spaces remain
workspace-managed assets and must be created or updated in Databricks.

## Published Domains

The following account-level Domains are published in Databricks Discover for
the development catalog `ue_marketplace_lakehouse_dev`:

| Domain | Tag | Intended metric-view associations |
|---|---|---|
| Marketplace | `marketplace` | `gold.genie_mv_marketplace_order_performance`, `gold.genie_mv_menu_item_sales` |
| Delivery Operations | `delivery_operations` | `gold.genie_mv_delivery_performance` |
| Finance | `finance` | `gold.genie_mv_marketplace_order_performance`, `gold.genie_mv_payment_performance`, `gold.genie_mv_refund_performance` |
| Customer Experience | `customer_experience` | `gold.genie_mv_delivery_performance`, `gold.genie_mv_support_operations` |
| Data Quality | `data_quality` | `dq.genie_mv_data_quality` |

### Live Ontology verification

The five Domains were checked in Discover on 2026-12-19. Their live
metric-view and certified-asset counts match the mappings above:

| Domain | Pages | Metric views | Certified assets |
|---|---:|---:|---:|
| Marketplace | 5 | 2 | 2 |
| Delivery Operations | 5 | 1 | 1 |
| Finance | 3 | 3 | 3 |
| Customer Experience | 2 | 2 | 2 |
| Data Quality | 3 | 1 | 1 |

The UI shows 18 Pages across the five Domains. This check did not inspect
individual Page titles, linked assets, or Draft/Published status. The live
Finance description is “Organize revenue and expense reporting, budgets,
forecasts, ledgers, invoices, payments, tax, and audit data.” Its three
associated metric views cover order amounts, payments, and refunds; they do
not cover the other Finance topics in that description.

`gold.genie_mv_delivery_performance` is intentionally shared between Delivery
Operations and Customer Experience; its UC object and certification status are
the same in both Domains.

To inspect them in Databricks, open **Discover → Ontology** at
[the workspace Ontology page](https://dbc-904cc509-9db8.cloud.databricks.com/discover/ontology?o=7474645787078790).
Select a Domain to see its publication status and asset associations. The
`ontology_map.yml` file records the intended Domain-to-view mapping.

There is no Domain-creation SQL script in this project. Databricks documents
creating Domains through Discover using governed tags. `ontology_map.yml` is a
source-controlled mapping, not executable DDL; see
[Domains and subdomains](https://docs.databricks.com/aws/en/uc-semantics/domains).

## Proposed Pages

Create each Page in the listed domain, then review and publish it with the
business owner.

### Order and Delivery Metrics

**Domain:** `delivery_operations`

- **Order count:** Distinct `order_id` values in `fact_order`, across all order
  statuses.
- **Delivered orders:** Distinct orders where `order_status = 'delivered'`.
- **Completed delivery:** An order with a non-null `delivered_at`. This is the
  denominator population for delivery SLA metrics; undelivered order rows in
  `fact_delivery` are excluded.
- **On-time delivery rate:** On-time completed deliveries divided by all
  completed deliveries. An on-time delivery has
  `delivered_within_sla = true`.
- **Delivered order amount:** Sum of `total_amount` for delivered orders only.
  It is an order total, not merchant net revenue or platform commission.
- **Average delivery minutes:** Mean elapsed minutes from order placement to
  delivery, for completed deliveries only.

Do not compare the metric view's `delivered_order_count` (status-based) with
`completed_delivery_count` (timestamp-based) without checking for source
inconsistencies; they intentionally use different predicates.

### Menu Item Sales

**Domain:** `marketplace`

- **Units sold:** Sum of quantity at order-line grain.
- **Item line sales:** Sum of `line_total` at order-line grain. The current fact
  does not subtract order-level discounts; do not describe this as net revenue.
- **Orders with item:** Distinct parent orders containing the selected menu
  item(s). Do not add distinct-order counts across categories as if they were
  disjoint; an order can contain multiple categories.

### Payment and Refund Definitions

**Domain:** `finance`

- **Captured payment amount:** Sum of `total_amount` only where
  `payment_status = 'captured'`. Group or filter by currency before comparing
  amounts. Current generated data uses USD.
- **Approved refund amount:** Sum of `refund_amount` only where
  `refund_status = 'approved'`. Pending and rejected requests are not approved
  refunds.
- **Period refund-to-capture amount ratio:** For a same calendar slice, approved
  refund amount divided by captured payment amount. The numerator is grouped by
  `refund_date`; the denominator is grouped by `payment_date`. This is a
  period-flow comparison, not a cohort refund rate tied to the original order
  date. Do not present it as an order-level or cohort-level refund rate.

The ratio intentionally is not pre-defined as a measure in either metric view:
refunds and payments are separate fact grains, and their dates have different
business meanings.

### Customer Support Metrics

**Domain:** `customer_experience`

- **Ticket count:** Distinct support ticket IDs.
- **Closed ticket count:** Tickets whose status is `closed`.
- **Average closed-ticket resolution hours:** Average resolution duration for
  tickets with status `closed` and a non-null `resolution_hours`. The generated
  source can populate `closed_at` on non-closed tickets, so `closed_at` alone
  does not define a resolved ticket.

### Data Quality Metrics

**Domain:** `data_quality`

- **Evaluated checks:** Rule results with status `passed` or `failed`.
- **Failed checks:** Rule results with status `failed`; this includes warning
  severity failures as well as critical failures.
- **Skipped checks:** Rules with status `skipped_missing_table`. Their
  `failed_record_count = -1` is a sentinel, not a count.
- **Failed records:** Sum only positive `failed_record_count` values.
- **Rule failure rate:** Failed checks divided by evaluated checks. Skipped
  checks are excluded.

Use the metric view for aggregate quality reporting. Do not attach
`dq.dq_failed_records` to a broad Genie space: it contains serialized source
rows and can include sensitive fields.

## Genie Space: Uber Eats Marketplace Genie

**Description:** Answer marketplace operations and performance questions from
the approved metric views.

**Sources to attach:**

- `gold.genie_mv_marketplace_order_performance`
- `gold.genie_mv_delivery_performance`
- `gold.genie_mv_menu_item_sales`
- `gold.genie_mv_payment_performance`
- `gold.genie_mv_refund_performance`
- `gold.genie_mv_support_operations`

**Instructions to add:**

> Use the attached metric views as the authoritative source for business
> measures. Do not query raw Bronze/Silver tables or infer definitions from
> similarly named columns. For delivery counts, count only rows with a
> `delivered_at` timestamp; the delivery fact also contains undelivered orders.
> Use captured payment measures for payment volume and approved refund measures
> for refunds. Keep the date meaning explicit: order date, payment date, and
> refund date are different. Do not call item line sales net revenue; the
> measure does not subtract order-level discounts. If asked for a refund rate,
> explain the period-flow limitation and ask whether the user wants a
> cohort-based definition before presenting a ratio.

**Sample questions:**

- How many orders and delivered orders did each city have by month?
- What was the on-time delivery rate by courier vehicle type last month?
- Which menu categories sold the most units by merchant?
- What was the captured payment amount by payment method and currency?
- How much approved refund amount was requested by city and refund date?
- What was the average resolution time for closed support tickets by reason?

## Genie Space: Uber Eats Data Quality Genie

**Description:** Summarize historical data-quality rule results without
accessing quarantined source-row payloads.

**Source to attach:**

- `dq.genie_mv_data_quality`

**Instructions to add:**

> Use only the data-quality metric view. Treat `passed` and `failed` as
> evaluated checks and `skipped_missing_table` as not evaluated. Never add the
> `-1` skipped-rule sentinel to failed-record totals. A failed rule can have
> warning or critical severity; show severity when summarizing failures.
> `dq.dq_failed_records` and its `source_record_json` payload are out of scope
> for this space.

**Sample questions:**

- How many checks failed by run, severity, and source table?
- What is the rule failure rate by day, excluding skipped checks?
- Which rules were skipped because a source table was missing?
- How many failed records were reported for each rule in the latest run?

## Existing Genie Agent: DBX Marketplace and Data Quality

The workspace Agent
[DBX Genie Marketplace Performance and Data Quality Insights](https://dbc-904cc509-9db8.cloud.databricks.com/genie/rooms/01f1fbf3dfc11e5c9a57677922ad24b6?o=7474645787078790)
is configured with all seven certified metric views in `ontology_map.yml`.
Its instructions now map those sources to all five Ontology Domains:

| Domain | Attached metric views |
|---|---|
| Marketplace | `gold.genie_mv_marketplace_order_performance`, `gold.genie_mv_menu_item_sales` |
| Delivery Operations | `gold.genie_mv_delivery_performance` |
| Finance | `gold.genie_mv_marketplace_order_performance`, `gold.genie_mv_payment_performance`, `gold.genie_mv_refund_performance` |
| Customer Experience | `gold.genie_mv_delivery_performance`, `gold.genie_mv_support_operations` |
| Data Quality | `dq.genie_mv_data_quality` |

`gold.genie_mv_delivery_performance` is intentionally shared between
Delivery Operations and Customer Experience. Genie Agents use attached metric
views as data sources; the Domain-to-view mapping is supplied through agent
instructions rather than by attaching Domain objects. The Finance Domain
description includes topics beyond the Agent's available data, so its
instructions explicitly constrain answers to the attached metrics.

## Metric-view certification

All seven development metric views have the Unity Catalog system tag
`system.certification_status = certified`. The tag indicates that the
organization trusts the asset; it is a governance signal, not a substitute for
testing the data or metric definitions.

The executable statements are in
[`03_certify_metric_views.sql`](./03_certify_metric_views.sql). They were run
against `ue_marketplace_lakehouse_dev` in the Databricks SQL Editor. The
verification query in that file returned seven rows, one for each expected
metric view.

Certified views:

- `ue_marketplace_lakehouse_dev.gold.genie_mv_marketplace_order_performance`
- `ue_marketplace_lakehouse_dev.gold.genie_mv_delivery_performance`
- `ue_marketplace_lakehouse_dev.gold.genie_mv_menu_item_sales`
- `ue_marketplace_lakehouse_dev.gold.genie_mv_payment_performance`
- `ue_marketplace_lakehouse_dev.gold.genie_mv_refund_performance`
- `ue_marketplace_lakehouse_dev.gold.genie_mv_support_operations`
- `ue_marketplace_lakehouse_dev.dq.genie_mv_data_quality`

### Applying or checking the certification in Databricks

To repeat or verify this in the workspace:

1. Open **SQL Editor → New SQL Query** and connect to a SQL warehouse.
2. Open `03_certify_metric_views.sql`, then run all statements. You need
   `ASSIGN` permission on the `system.certification_status` governed tag and
   permission to apply tags to each metric view.
3. Run the final `SELECT` in the file. It should return seven rows with
   `certified` status.
4. To inspect an individual asset, open **Catalog**, select the
   `ue_marketplace_lakehouse_dev` catalog and its `gold` or `dq` schema, then
   open the metric view. The certification indicator appears next to the
   certified asset in Databricks.

Databricks documents the supported system tag and SQL syntax in
[Flag data as certified or deprecated](https://docs.databricks.com/aws/en/data-governance/unity-catalog/certify-deprecate-data).
