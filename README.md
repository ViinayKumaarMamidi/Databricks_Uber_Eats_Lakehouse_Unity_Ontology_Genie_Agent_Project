# Uber Eats Marketplace Lakehouse

This repository implements an end-to-end Databricks lakehouse for an Uber Eats-style food delivery marketplace. It is designed for Databricks Free Edition while keeping the architecture close to patterns used in production data platforms.

Please note this project includes test datasets not real datasets, Thanks

The solution includes Unity Catalog setup, Auto Loader ingestion, a medallion architecture, incremental batch processing, SCD Type 2 dimensions, optimized facts and aggregates, native Spark SQL data quality checks, quarantine tables, Databricks Jobs, Databricks Asset Bundles, GitHub CI/CD templates, unit tests, Genie-ready analytical views, and a governed Unity Ontology context layer.

![Uber Eats Marketplace Lakehouse and Unity Ontology Architecture](docs/images/uber-eats-marketplace-lakehouse-architecture-with-ontology.png)

![Uber Eats Marketplace Lakehouse Data Model](docs/images/uber-eats-marketplace-lakehouse-data-model.png)

## Unity Ontology

Databricks now names the shared semantic context layer **Unity Ontology**.
For this project it organizes seven certified metric views into five published
business Domains—Marketplace, Delivery Operations, Finance, Customer
Experience, and Data Quality—with 18 Pages listed in Discover. The existing **DBX Genie
Marketplace Performance and Data Quality Insights** Agent has all seven
metric-view sources and Domain-routing instructions.

The Page counts, Domain-to-view mappings, certification details, UI links, and
scope caveats are documented in
[the Unity Ontology guide](genie_ontology/Databricks_Unity_Ontology_README.md)
and [the Pages and Genie guide](genie_ontology/pages_and_genie.md). Individual
Page titles and Draft/Published states were not checked in the latest UI
verification. Domains are managed through Discover using governed tags;
`ontology_map.yml` is a source-controlled mapping, not SQL DDL.

Start with the overview, then use the technical guide as the execution runbook:

- [Project Overview And Business Outcomes](docs/01_PROJECT_OVERVIEW_AND_BUSINESS_OUTCOMES.md)
- [Technical Setup Deployment And Execution Guide](docs/02_TECHNICAL_SETUP_DEPLOYMENT_AND_EXECUTION_GUIDE.md)
- [Genie Agent Instructions](docs/03_GENIE_AGENT_INSTRUCTIONS.md)
