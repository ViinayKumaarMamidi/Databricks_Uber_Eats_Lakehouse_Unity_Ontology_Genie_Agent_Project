# Databricks Unity Ontology

This guide documents the Databricks Discover Ontology built for the Uber Eats
Marketplace Lakehouse. It covers the published Domains, their certified metric
views, the Page blueprints and current workspace status, and how to verify the
assets in Databricks.

## Current status

- **Domains:** Five project Domains are published in Databricks Discover for
  `ue_marketplace_lakehouse_dev`. The live UI was checked on 2026-12-19; its
  descriptions, Page counts, metric-view counts, and certified-asset counts
  are summarized below.
- **Metric views:** Seven metric views are deployed and carry the Unity Catalog
  system tag `system.certification_status = certified`.
- **Pages:** Five Page definitions are maintained in
  [`pages_and_genie.md`](./pages_and_genie.md). The Ontology UI lists 18 Pages
  across the five Domains. This check verified counts, not individual Page
  titles or Draft/Published status; earlier Page-status statements should not
  be treated as current.
- **Genie Agent:** The existing DBX Marketplace Performance and Data Quality
  Agent has all seven metric views attached and now includes routing guidance
  for all five Domains. Its workspace configuration was verified on
  2026-12-19.
- **Genie space blueprints:** The separate Marketplace and Data Quality space
  designs are documented in `pages_and_genie.md`; their publication status
  has not been verified.

Pages and Genie spaces are workspace-managed objects. The local files describe
their content but do not create or publish them.

No Domain-creation SQL script exists in this project. Databricks documents
creating Domains through Discover using governed tags; `ontology_map.yml` is
the source-controlled mapping, not executable DDL. See
[Domains and subdomains](https://docs.databricks.com/aws/en/uc-semantics/domains).

## Architecture

![Uber Eats Marketplace Lakehouse and Ontology Architecture](../docs/images/uber-eats-marketplace-lakehouse-architecture-with-ontology.png)

The flow is:

1. Synthetic operational files land in a Unity Catalog volume.
2. Auto Loader ingests the files into append-only Bronze Delta tables.
3. Silver tables standardize and deduplicate data; native data-quality rules
   record failures and quarantine rows for review.
4. Gold dimensions, facts, and aggregates provide the business-ready data.
5. Six Gold metric views and one DQ metric view define certified measures.
6. Ontology Domains group those measures by business area. Page blueprints
   capture definitions and caveats; Genie spaces use the curated views for
   natural-language analytics.

Ontology is a semantic and governance layer over the lakehouse. It does not
replace Bronze, Silver, Gold, or DQ storage.

## Published Ontology Domains

The following mappings are recorded in
[`ontology_map.yml`](./ontology_map.yml).

| Domain | Tag | Live description | Pages | Metric views | Certified assets | Associated metric views |
|---|---|---|---:|---:|---:|---|
| Marketplace | `marketplace` | Order demand, merchant outcomes, and menu-item sales. | 5 | 2 | 2 | `gold.genie_mv_marketplace_order_performance`; `gold.genie_mv_menu_item_sales` |
| Delivery Operations | `delivery_operations` | Completed delivery volume, delivery stages, and SLA performance. | 5 | 1 | 1 | `gold.genie_mv_delivery_performance` |
| Finance | `finance` | Organize revenue and expense reporting, budgets, forecasts, ledgers, invoices, payments, tax, and audit data. | 3 | 3 | 3 | `gold.genie_mv_marketplace_order_performance`; `gold.genie_mv_payment_performance`; `gold.genie_mv_refund_performance` |
| Customer Experience | `customer_experience` | Customer support ticket volumes and resolution performance. | 2 | 2 | 2 | `gold.genie_mv_delivery_performance`; `gold.genie_mv_support_operations` |
| Data Quality | `data_quality` | Historical rule outcomes, failures, and skipped checks. | 3 | 1 | 1 | `dq.genie_mv_data_quality` |

`gold.genie_mv_delivery_performance` is intentionally associated with both
Delivery Operations and Customer Experience. It is the same Unity Catalog
metric view in both Domains.

The five Domain counts total 18 Pages and nine metric-view associations across
seven unique metric views. The live Finance description is broader than the
three Finance metric views; the attached assets cover order amounts, payments,
and refunds, not budgets, forecasts, ledgers, invoices, tax, or audit data.

## Pages and business definitions

Each Page belongs to one Domain. The blueprint includes its title, business
definitions, and interpretation caveats. Use the detailed definitions in
[`pages_and_genie.md`](./pages_and_genie.md) when completing the workspace
Pages.

| Domain | Page blueprint | Key definitions and caveats | Workspace status |
|---|---|---|---|
| Marketplace | Menu Item Sales | Units and line sales are measured at order-line grain. Line sales do not subtract order-level discounts and are not net revenue. Distinct orders across categories are not additive. | Blueprint; Domain lists 5 Pages; individual status not checked |
| Delivery Operations | Order and Delivery Metrics | Distinguish delivered order status from completed delivery (`delivered_at` is non-null). Calculate on-time rate over completed deliveries only. | Blueprint; Domain lists 5 Pages; individual status not checked |
| Finance | Payment and Refund Definitions | Count captured payments and approved refunds only. A period refund-to-capture comparison uses `refund_date` and `payment_date`; it is not a cohort refund rate. | Blueprint; Domain lists 3 Pages; individual status not checked |
| Customer Experience | Customer Support Metrics | Closed-ticket measures require `status = 'closed'`. Use non-null `resolution_hours` for average resolution time; `closed_at` alone is not sufficient. | Blueprint; Domain lists 2 Pages; individual status not checked |
| Data Quality | Data Quality Metrics | Passed and failed checks are evaluated. Skipped checks use `skipped_missing_table`; `failed_record_count = -1` is a sentinel and must not be summed. | Blueprint; Domain lists 3 Pages; individual status not checked |

The Finance Page blueprint is intended to reference
`gold.genie_mv_marketplace_order_performance`,
`gold.genie_mv_payment_performance`, and `gold.genie_mv_refund_performance`.
The live Domain count does not confirm whether that specific Page exists or
which assets are linked to it. Review each Page with its business owner before
publishing it.

Pages have a Draft/Published lifecycle; the Unity Catalog certification tag
applies to metric views, not Pages. Publishing a Page does not certify the
metrics it references.

## Certified metric views

All seven development metric views have the system tag
`system.certification_status = certified`.

| Metric view | Source grain | Certification |
|---|---|---|
| `ue_marketplace_lakehouse_dev.gold.genie_mv_marketplace_order_performance` | One row per order | Certified |
| `ue_marketplace_lakehouse_dev.gold.genie_mv_delivery_performance` | One row per order, including undelivered orders | Certified |
| `ue_marketplace_lakehouse_dev.gold.genie_mv_menu_item_sales` | One row per order line | Certified |
| `ue_marketplace_lakehouse_dev.gold.genie_mv_payment_performance` | One row per payment | Certified |
| `ue_marketplace_lakehouse_dev.gold.genie_mv_refund_performance` | One row per refund request | Certified |
| `ue_marketplace_lakehouse_dev.gold.genie_mv_support_operations` | One row per support ticket | Certified |
| `ue_marketplace_lakehouse_dev.dq.genie_mv_data_quality` | One row per rule execution | Certified |

Certification is a Unity Catalog governance signal, not proof that the data or
metric logic is correct. The metric definitions are checked separately against
their source facts.

### Validate and inspect certification

1. Run [`02_validate_metric_views.sql`](./02_validate_metric_views.sql) after
   the metric views are created. It compares measures with source-fact
   baselines, including the status and date predicates used by each metric.
2. [`03_certify_metric_views.sql`](./03_certify_metric_views.sql) contains the
   `SET TAG ON VIEW` statements and a verification query. It was run for the
   development catalog; the verification returned seven certified rows.
3. The executing principal needs `ASSIGN` permission on the governed
   `system.certification_status` tag and permission to apply the tag to the
   metric views.
4. To inspect an asset in the UI, open **Catalog**, select
   `ue_marketplace_lakehouse_dev`, then open the `gold` or `dq` schema and the
   metric view. Inspect its certification metadata.

## Verify the Ontology in Databricks

Open [Discover → Ontology](https://dbc-904cc509-9db8.cloud.databricks.com/discover/ontology?o=7474645787078790)
in the project workspace.

- Select each Domain and compare its metric-view associations with the table
  above and `ontology_map.yml`.
- The UI currently lists 5 Marketplace Pages, 5 Delivery Operations Pages,
  3 Finance Pages, 2 Customer Experience Pages, and 3 Data Quality Pages.
- Inspect Pages individually to verify their titles, linked assets, and
  Draft/Published status. A Page marked **Draft** is not published; publish it
  only after the owner has reviewed its definitions.
- Open the metric views in Catalog Explorer to inspect their certification
  status.
- Run the verification query in `03_certify_metric_views.sql` if the tags need
  to be rechecked.

Domain objects are managed through Discover and governed tags, not by the
project's metric-view certification SQL. Do not treat
`03_certify_metric_views.sql` or `ontology_map.yml` as Domain-creation DDL.

## Genie space blueprints

The source blueprint defines two focused spaces:

- **Uber Eats Marketplace Genie:** uses the six Gold metric views for
  marketplace orders, deliveries, menu items, payments, refunds, and support.
- **Uber Eats Data Quality Genie:** uses only
  `dq.genie_mv_data_quality`.

Do not attach `dq.dq_failed_records` to a broad Genie space. Its serialized
source-row payloads may contain sensitive fields. The detailed source lists,
instructions, and sample questions are in `pages_and_genie.md`.

## Existing DBX Genie Agent

The workspace Agent
[DBX Genie Marketplace Performance and Data Quality Insights](https://dbc-904cc509-9db8.cloud.databricks.com/genie/rooms/01f1fbf3dfc11e5c9a57677922ad24b6?o=7474645787078790)
was verified and updated on 2026-12-19. Its serialized configuration includes
all seven certified metric views listed in `ontology_map.yml`; its instructions
map those sources to Marketplace, Delivery Operations, Finance, Customer
Experience, and Data Quality. `gold.genie_mv_delivery_performance` is shared
between Delivery Operations and Customer Experience.

Genie Agents attach Unity Catalog tables, views, and metric views rather than
Ontology Domain objects directly. The Agent's domain-routing instructions
provide the business-area context without changing its source list or access
permissions. The Finance Domain description mentions topics beyond the
Agent's attached data; its instructions tell the Agent to state that limit.

## Related project files

- [`README.md`](./README.md) — metric-view design and setup guide.
- [`01_create_metric_views.py`](./01_create_metric_views.py) — creates the
  seven metric views.
- [`02_validate_metric_views.sql`](./02_validate_metric_views.sql) — validates
  metric results against source facts.
- [`03_certify_metric_views.sql`](./03_certify_metric_views.sql) — applies and
  verifies certification tags.
- [`ontology_map.yml`](./ontology_map.yml) — Domain-to-view and Page mapping.
- [`pages_and_genie.md`](./pages_and_genie.md) — detailed Page and Genie
  blueprints.
- [`../docs/01_PROJECT_OVERVIEW_AND_BUSINESS_OUTCOMES.md`](../docs/01_PROJECT_OVERVIEW_AND_BUSINESS_OUTCOMES.md) —
  project architecture and business context.
