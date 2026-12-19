-- Read-only metric-view checks. Run after 01_create_metric_views.py succeeds.
-- Change the catalog here when validating the production definitions.
USE CATALOG ue_marketplace_lakehouse_dev;

-- Order metrics: the view and baseline must use the same order-status predicates.
SELECT
  metric.order_count AS metric_order_count,
  baseline.order_count AS source_order_count,
  metric.delivered_order_count AS metric_delivered_order_count,
  baseline.delivered_order_count AS source_delivered_order_count,
  metric.delivered_order_amount AS metric_delivered_order_amount,
  baseline.delivered_order_amount AS source_delivered_order_amount,
  metric.order_count = baseline.order_count AS order_count_matches,
  metric.delivered_order_count = baseline.delivered_order_count AS delivered_count_matches,
  ABS(metric.delivered_order_amount - baseline.delivered_order_amount) < 0.01 AS delivered_amount_matches
FROM (
  SELECT
    MEASURE(order_count) AS order_count,
    MEASURE(delivered_order_count) AS delivered_order_count,
    MEASURE(delivered_order_amount) AS delivered_order_amount
  FROM gold.genie_mv_marketplace_order_performance
) metric
CROSS JOIN (
  SELECT
    COUNT(DISTINCT order_id) AS order_count,
    COUNT(DISTINCT order_id) FILTER (WHERE order_status = 'delivered') AS delivered_order_count,
    SUM(total_amount) FILTER (WHERE order_status = 'delivered') AS delivered_order_amount
  FROM gold.fact_order
) baseline;

-- Delivery measures explicitly exclude fact rows with no delivered_at timestamp.
SELECT
  metric.completed_delivery_count AS metric_completed_deliveries,
  baseline.completed_delivery_count AS source_completed_deliveries,
  metric.on_time_delivery_count AS metric_on_time_deliveries,
  baseline.on_time_delivery_count AS source_on_time_deliveries,
  metric.completed_delivery_count = baseline.completed_delivery_count AS completed_count_matches,
  metric.on_time_delivery_count = baseline.on_time_delivery_count AS on_time_count_matches
FROM (
  SELECT
    MEASURE(completed_delivery_count) AS completed_delivery_count,
    MEASURE(on_time_delivery_count) AS on_time_delivery_count
  FROM gold.genie_mv_delivery_performance
) metric
CROSS JOIN (
  SELECT
    COUNT(DISTINCT order_id) FILTER (WHERE delivered_at IS NOT NULL) AS completed_delivery_count,
    COUNT(DISTINCT order_id) FILTER (
      WHERE delivered_at IS NOT NULL AND delivered_within_sla = true
    ) AS on_time_delivery_count
  FROM gold.fact_delivery
) baseline;

-- Menu-item measures are at order-line grain; order IDs are distinct, not additive.
SELECT
  metric.units_sold AS metric_units_sold,
  baseline.units_sold AS source_units_sold,
  metric.item_line_sales AS metric_line_sales,
  baseline.item_line_sales AS source_line_sales,
  metric.orders_with_item AS metric_orders_with_item,
  baseline.orders_with_item AS source_orders_with_item,
  metric.units_sold = baseline.units_sold AS units_match,
  ABS(metric.item_line_sales - baseline.item_line_sales) < 0.01 AS line_sales_match,
  metric.orders_with_item = baseline.orders_with_item AS distinct_orders_match
FROM (
  SELECT
    MEASURE(units_sold) AS units_sold,
    MEASURE(item_line_sales) AS item_line_sales,
    MEASURE(orders_with_item) AS orders_with_item
  FROM gold.genie_mv_menu_item_sales
) metric
CROSS JOIN (
  SELECT
    SUM(quantity) AS units_sold,
    SUM(line_total) AS item_line_sales,
    COUNT(DISTINCT order_id) AS orders_with_item
  FROM gold.fact_order_item
) baseline;

-- Payment measures include captured rows only; currency should also be checked
-- when the project starts accepting more than USD.
SELECT
  metric.captured_payment_count AS metric_captured_payments,
  baseline.captured_payment_count AS source_captured_payments,
  metric.captured_payment_amount AS metric_captured_amount,
  baseline.captured_payment_amount AS source_captured_amount,
  metric.captured_payment_count = baseline.captured_payment_count AS captured_count_matches,
  ABS(metric.captured_payment_amount - baseline.captured_payment_amount) < 0.01 AS captured_amount_matches
FROM (
  SELECT
    MEASURE(captured_payment_count) AS captured_payment_count,
    MEASURE(captured_payment_amount) AS captured_payment_amount
  FROM gold.genie_mv_payment_performance
) metric
CROSS JOIN (
  SELECT
    COUNT(DISTINCT payment_id) FILTER (WHERE payment_status = 'captured') AS captured_payment_count,
    SUM(total_amount) FILTER (WHERE payment_status = 'captured') AS captured_payment_amount
  FROM gold.fact_payment
) baseline;

-- Refund amounts count approved requests only.
SELECT
  metric.approved_refund_count AS metric_approved_refunds,
  baseline.approved_refund_count AS source_approved_refunds,
  metric.approved_refund_amount AS metric_approved_amount,
  baseline.approved_refund_amount AS source_approved_amount,
  metric.approved_refund_count = baseline.approved_refund_count AS approved_count_matches,
  ABS(metric.approved_refund_amount - baseline.approved_refund_amount) < 0.01 AS approved_amount_matches
FROM (
  SELECT
    MEASURE(approved_refund_count) AS approved_refund_count,
    MEASURE(approved_refund_amount) AS approved_refund_amount
  FROM gold.genie_mv_refund_performance
) metric
CROSS JOIN (
  SELECT
    COUNT(DISTINCT refund_id) FILTER (WHERE refund_status = 'approved') AS approved_refund_count,
    SUM(refund_amount) FILTER (WHERE refund_status = 'approved') AS approved_refund_amount
  FROM gold.fact_refund
) baseline;

-- Resolution time uses only closed tickets with a populated duration.
SELECT
  metric.ticket_count AS metric_tickets,
  baseline.ticket_count AS source_tickets,
  metric.closed_ticket_count AS metric_closed_tickets,
  baseline.closed_ticket_count AS source_closed_tickets,
  metric.average_closed_resolution_hours AS metric_avg_resolution_hours,
  baseline.average_closed_resolution_hours AS source_avg_resolution_hours,
  metric.ticket_count = baseline.ticket_count AS ticket_count_matches,
  metric.closed_ticket_count = baseline.closed_ticket_count AS closed_count_matches,
  ABS(metric.average_closed_resolution_hours - baseline.average_closed_resolution_hours) < 0.01 AS resolution_time_matches
FROM (
  SELECT
    MEASURE(ticket_count) AS ticket_count,
    MEASURE(closed_ticket_count) AS closed_ticket_count,
    MEASURE(average_closed_resolution_hours) AS average_closed_resolution_hours
  FROM gold.genie_mv_support_operations
) metric
CROSS JOIN (
  SELECT
    COUNT(DISTINCT ticket_id) AS ticket_count,
    COUNT(DISTINCT ticket_id) FILTER (WHERE status = 'closed') AS closed_ticket_count,
    AVG(resolution_hours) FILTER (
      WHERE status = 'closed' AND resolution_hours IS NOT NULL
    ) AS average_closed_resolution_hours
  FROM gold.fact_customer_support
) baseline;

-- Skipped rule rows are excluded from evaluated/failed rates, and the -1 sentinel
-- is excluded from failed-record totals.
SELECT
  metric.evaluated_rule_count AS metric_evaluated_checks,
  baseline.evaluated_rule_count AS source_evaluated_checks,
  metric.failed_rule_count AS metric_failed_checks,
  baseline.failed_rule_count AS source_failed_checks,
  metric.skipped_rule_count AS metric_skipped_checks,
  baseline.skipped_rule_count AS source_skipped_checks,
  metric.failed_record_count AS metric_failed_records,
  baseline.failed_record_count AS source_failed_records,
  metric.evaluated_rule_count = baseline.evaluated_rule_count AS evaluated_count_matches,
  metric.failed_rule_count = baseline.failed_rule_count AS failed_count_matches,
  metric.skipped_rule_count = baseline.skipped_rule_count AS skipped_count_matches,
  metric.failed_record_count = baseline.failed_record_count AS failed_records_match
FROM (
  SELECT
    MEASURE(evaluated_rule_count) AS evaluated_rule_count,
    MEASURE(failed_rule_count) AS failed_rule_count,
    MEASURE(skipped_rule_count) AS skipped_rule_count,
    MEASURE(failed_record_count) AS failed_record_count
  FROM dq.genie_mv_data_quality
) metric
CROSS JOIN (
  SELECT
    COUNT(1) FILTER (WHERE status IN ('passed', 'failed')) AS evaluated_rule_count,
    COUNT(1) FILTER (WHERE status = 'failed') AS failed_rule_count,
    COUNT(1) FILTER (WHERE status = 'skipped_missing_table') AS skipped_rule_count,
    SUM(failed_record_count) FILTER (WHERE failed_record_count > 0) AS failed_record_count
  FROM dq.dq_rule_results
) baseline;
