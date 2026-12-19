# Databricks notebook source
# Genie works best with curated tables and plain-language views. This notebook publishes
# narrow, business-friendly views that analysts can add to a Genie space.

# COMMAND ----------

# A job can override this widget for another deployment catalog. The views below use
# two-part schema-and-view names after the catalog has been selected.
dbutils.widgets.text("catalog", "ue_marketplace_lakehouse_dev", "Unity Catalog catalog")
catalog = dbutils.widgets.get("catalog")

# Some Databricks SQL commands in Free Edition require the active catalog to be set
# before referencing schemas. This is session context: it does not create the catalog
# or schemas, and the gold/dq schemas must already exist.
spark.sql(f"USE CATALOG {catalog}")

# COMMAND ----------

# Executive summary keeps the most common daily marketplace KPIs in one view that
# Genie can answer from without choosing multiple base tables.
# The result grain is one row per order date and city. fact_order is at order grain,
# so count(*) counts orders in each group.
spark.sql(
    f"""
CREATE OR REPLACE VIEW gold.vw_marketplace_executive_summary AS
SELECT
  order_date,
  city_id,
  count(*) AS orders,
  -- The LIKE condition includes every status whose text starts with "cancelled".
  sum(CASE WHEN order_status = 'delivered' THEN 1 ELSE 0 END) AS delivered_orders,
  sum(CASE WHEN order_status LIKE 'cancelled%' THEN 1 ELSE 0 END) AS cancelled_orders,
  -- This is a sum of order total_amount, not a calculation of net profit.
  sum(total_amount) AS gross_booking_amount,
  -- AVG ignores null delivery durations. The SLA metric is a fraction from 0 to 1,
  -- not a percentage; a null delivered_within_sla value is counted as 0 by CASE.
  avg(actual_delivery_minutes) AS avg_delivery_minutes,
  avg(CASE WHEN delivered_within_sla THEN 1 ELSE 0 END) AS sla_success_rate
FROM gold.fact_order
GROUP BY order_date, city_id
"""
)

# Delivery SLA analysis joins facts to courier attributes so natural-language
# questions can compare city, courier, and vehicle behavior.
# The grouping grain is delivery date, city, courier, and vehicle type. A LEFT JOIN
# keeps fact rows even when no courier dimension row matches the surrogate key.
spark.sql(
    f"""
CREATE OR REPLACE VIEW gold.vw_delivery_sla_analysis AS
SELECT
  fd.delivery_date,
  fd.city_id,
  fd.courier_id,
  dc.vehicle_type,
  -- fact_delivery is built from every fact_order row without a status filter, so this
  -- count can include cancelled or otherwise undelivered orders.
  count(*) AS deliveries,
  -- AVG ignores null durations. The SLA result is a 0-to-1 fraction, and null
  -- delivered_within_sla values are counted as 0 by the CASE expression.
  avg(fd.prep_minutes) AS avg_prep_minutes,
  avg(fd.pickup_wait_minutes) AS avg_pickup_wait_minutes,
  avg(fd.courier_travel_minutes) AS avg_courier_travel_minutes,
  avg(CASE WHEN fd.delivered_within_sla THEN 1 ELSE 0 END) AS sla_success_rate
FROM gold.fact_delivery fd
LEFT JOIN gold.dim_courier dc
  ON fd.courier_sk = dc.courier_sk
GROUP BY fd.delivery_date, fd.city_id, fd.courier_id, dc.vehicle_type
"""
)

# Merchant profitability exposes the materialized aggregate with business-friendly
# columns and hides the implementation detail of the underlying gold table. This is a
# projection of the daily aggregate, not a further aggregation or full profit model.
spark.sql(
    f"""
CREATE OR REPLACE VIEW gold.vw_merchant_profitability AS
SELECT
  order_date,
  merchant_id,
  merchant_name,
  city_id,
  cuisine_type,
  orders,
  delivered_orders,
  cancelled_orders,
  gross_booking_amount,
  estimated_platform_commission,
  avg_delivery_minutes,
  sla_success_rate
FROM gold.agg_merchant_daily_performance
"""
)

# Failed-record analysis makes quarantined rows available for natural-language
# troubleshooting while keeping raw JSON payloads visible for root-cause inspection.
# Grant access carefully: source_record_json contains the complete failed source row.
# The left join preserves quarantined records even if a matching rule description is
# unavailable.
spark.sql(
    f"""
CREATE OR REPLACE VIEW dq.vw_failed_record_analysis AS
SELECT
  r.run_id,
  r.rule_id,
  rr.description,
  r.source_table,
  r.severity,
  r.failed_at,
  r.source_record_json
FROM dq.dq_failed_records r
LEFT JOIN dq.dq_rule_results rr
  ON r.run_id = rr.run_id
 AND r.rule_id = rr.rule_id
"""
)

# DQ trends summarize rule behavior over time so users can ask about recurring data
# quality patterns, not just one failed run.
# The result grain is rule, source table, severity, and calendar date. `executions`
# counts every recorded rule result, while `failed_executions` counts only status
# "failed"; non-positive failed_record_count values (including skipped-rule sentinels)
# do not contribute to `failed_records`.
spark.sql(
    f"""
CREATE OR REPLACE VIEW dq.vw_dq_rule_trends AS
SELECT
  rule_id,
  source_table,
  severity,
  date(checked_at) AS checked_date,
  count(*) AS executions,
  sum(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_executions,
  -- The positive-only filter excludes passed rows and the -1 skipped-rule sentinel.
  sum(CASE WHEN failed_record_count > 0 THEN failed_record_count ELSE 0 END) AS failed_records
FROM dq.dq_rule_results
GROUP BY rule_id, source_table, severity, date(checked_at)
"""
)

# COMMAND ----------

# List views in each schema as a basic existence check. This does not execute the
# view queries or validate their metrics; USE CATALOG above lets SHOW VIEWS use the
# schema-only names.
display(spark.sql("SHOW VIEWS IN gold"))
display(spark.sql("SHOW VIEWS IN dq"))
