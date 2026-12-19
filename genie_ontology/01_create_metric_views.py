# Databricks notebook source
# Build the Genie semantic layer from the project's curated Gold facts and DQ
# rule results. Run this notebook only after the upstream Gold and DQ jobs finish.

# COMMAND ----------

# Databricks provides dbutils and spark when this source file is imported as a notebook.
# A widget lets the same definitions target either the development or production catalog.
dbutils.widgets.text(
    "catalog",
    "ue_marketplace_lakehouse_dev",
    "Unity Catalog catalog",
)
catalog = dbutils.widgets.get("catalog").strip()

# Catalog names are interpolated into SQL identifiers below. Restrict the widget value
# to this project's identifier convention rather than accepting arbitrary SQL text.
import re

if not re.fullmatch(r"[A-Za-z0-9_]+", catalog):
    raise ValueError(
        "catalog must contain only letters, numbers, and underscores"
    )

# COMMAND ----------

# Each YAML definition uses one fact source. Dimension joins use the SCD2 surrogate
# keys carried by the fact, which selects the dimension version resolved at event time.
metric_views = [
    (
        "gold",
        "genie_mv_marketplace_order_performance",
        f"""
version: 1.1
source: {catalog}.gold.fact_order
comment: "Order volume and delivered order amount."
joins:
  - name: dim_city
    source: {catalog}.gold.dim_city
    'on': source.city_id = dim_city.city_id
  - name: dim_merchant
    source: {catalog}.gold.dim_merchant
    'on': source.merchant_sk = dim_merchant.merchant_sk
  - name: dim_customer
    source: {catalog}.gold.dim_customer
    'on': source.customer_sk = dim_customer.customer_sk
dimensions:
  - name: order_date
    expr: source.order_date
    display_name: "Order Date"
    synonyms: ["date", "order day"]
    comment: "Calendar date on which the order was placed."
  - name: order_month
    expr: "DATE_TRUNC('MONTH', source.order_date)"
    display_name: "Order Month"
    synonyms: ["month"]
    comment: "Month bucket derived from the order date."
  - name: order_hour
    expr: source.order_hour
    display_name: "Order Hour"
    synonyms: ["hour of day"]
    comment: "Hour of day when the order was placed, from 0 through 23."
  - name: order_status
    expr: source.order_status
    display_name: "Order Status"
    synonyms: ["status"]
    comment: "Lifecycle status recorded for the order."
  - name: city_name
    expr: "COALESCE(dim_city.city_name, 'Unknown')"
    display_name: "City"
    synonyms: ["market", "location"]
    comment: "City associated with the order; Unknown means the city dimension did not match."
  - name: merchant_name
    expr: "COALESCE(dim_merchant.merchant_name, 'Unknown')"
    display_name: "Merchant"
    synonyms: ["restaurant", "store"]
    comment: "Merchant name from the SCD2 version matched to the order."
  - name: cuisine_type
    expr: "COALESCE(dim_merchant.cuisine_type, 'Unknown')"
    display_name: "Cuisine Type"
    synonyms: ["cuisine"]
    comment: "Cuisine category from the merchant dimension version matched to the order."
  - name: merchant_tier
    expr: "COALESCE(dim_merchant.merchant_tier, 'Unknown')"
    display_name: "Merchant Tier"
    synonyms: ["merchant segment"]
    comment: "Merchant tier from the SCD2 version matched to the order."
  - name: customer_loyalty_tier
    expr: "COALESCE(dim_customer.loyalty_tier, 'Unknown')"
    display_name: "Customer Loyalty Tier"
    synonyms: ["loyalty level", "customer segment"]
    comment: "Loyalty tier from the customer dimension version matched to the order."
measures:
  - name: order_count
    expr: COUNT(DISTINCT source.order_id)
    display_name: "Orders"
    synonyms: ["number of orders", "order volume"]
    comment: "Distinct orders at the order grain, regardless of lifecycle status."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: delivered_order_count
    expr: "COUNT(DISTINCT source.order_id) FILTER (WHERE source.order_status = 'delivered')"
    display_name: "Delivered Orders"
    synonyms: ["completed orders"]
    comment: "Distinct orders whose order status is delivered."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: cancelled_order_count
    expr: "COUNT(DISTINCT source.order_id) FILTER (WHERE source.order_status LIKE 'cancelled%')"
    display_name: "Cancelled Orders"
    synonyms: ["cancellations"]
    comment: "Distinct orders with a lifecycle status beginning with cancelled."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: delivered_order_amount
    expr: "SUM(source.total_amount) FILTER (WHERE source.order_status = 'delivered')"
    display_name: "Delivered Order Amount"
    synonyms: ["delivered order value"]
    comment: "Sum of order total amounts for delivered orders; this is not merchant net revenue."
    format:
      type: currency
      currency_code: USD
      decimal_places:
        type: exact
        places: 2
  - name: average_delivered_order_value
    expr: "try_divide(MEASURE(delivered_order_amount), MEASURE(delivered_order_count))"
    display_name: "Average Delivered Order Value"
    synonyms: ["average order value", "delivered AOV"]
    comment: "Delivered order amount divided by delivered order count; null when there are no delivered orders."
    format:
      type: currency
      currency_code: USD
      decimal_places:
        type: exact
        places: 2
""",
    ),
    (
        "gold",
        "genie_mv_delivery_performance",
        f"""
version: 1.1
source: {catalog}.gold.fact_delivery
comment: "Completed delivery counts, SLA performance, and delivery-stage durations."
joins:
  - name: dim_city
    source: {catalog}.gold.dim_city
    'on': source.city_id = dim_city.city_id
  - name: dim_merchant
    source: {catalog}.gold.dim_merchant
    'on': source.merchant_sk = dim_merchant.merchant_sk
  - name: dim_courier
    source: {catalog}.gold.dim_courier
    'on': source.courier_sk = dim_courier.courier_sk
dimensions:
  - name: delivery_date
    expr: source.delivery_date
    display_name: "Delivery Date"
    synonyms: ["date", "delivery day"]
    comment: "Calendar date derived from the order date for this delivery fact row."
  - name: city_name
    expr: "COALESCE(dim_city.city_name, 'Unknown')"
    display_name: "City"
    synonyms: ["market", "location"]
    comment: "City associated with the order; Unknown means the city dimension did not match."
  - name: courier_id
    expr: source.courier_id
    display_name: "Courier ID"
    synonyms: ["courier"]
    comment: "Natural identifier of the courier assigned to the order."
  - name: vehicle_type
    expr: "COALESCE(dim_courier.vehicle_type, 'Unknown')"
    display_name: "Courier Vehicle Type"
    synonyms: ["vehicle"]
    comment: "Vehicle type from the courier dimension version matched to the order."
  - name: merchant_name
    expr: "COALESCE(dim_merchant.merchant_name, 'Unknown')"
    display_name: "Merchant"
    synonyms: ["restaurant", "store"]
    comment: "Merchant name from the SCD2 version matched to the order."
measures:
  - name: completed_delivery_count
    expr: "COUNT(DISTINCT source.order_id) FILTER (WHERE source.delivered_at IS NOT NULL)"
    display_name: "Completed Deliveries"
    synonyms: ["delivered shipments"]
    comment: "Distinct orders with a delivery timestamp; fact rows without delivered_at are excluded."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: on_time_delivery_count
    expr: "COUNT(DISTINCT source.order_id) FILTER (WHERE source.delivered_at IS NOT NULL AND source.delivered_within_sla = true)"
    display_name: "On-Time Deliveries"
    synonyms: ["deliveries within SLA"]
    comment: "Completed deliveries whose delivered_within_sla flag is true."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: late_delivery_count
    expr: "COUNT(DISTINCT source.order_id) FILTER (WHERE source.delivered_at IS NOT NULL AND source.delivered_within_sla = false)"
    display_name: "Late Deliveries"
    synonyms: ["deliveries outside SLA"]
    comment: "Completed deliveries whose delivered_within_sla flag is false."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: delivery_sla_rate
    expr: "try_divide(MEASURE(on_time_delivery_count), MEASURE(completed_delivery_count))"
    display_name: "On-Time Delivery Rate"
    synonyms: ["SLA rate", "on-time rate"]
    comment: "On-time completed deliveries divided by all completed deliveries."
    format:
      type: percentage
      decimal_places:
        type: exact
        places: 1
  - name: average_total_delivery_minutes
    expr: "AVG(source.actual_delivery_minutes) FILTER (WHERE source.delivered_at IS NOT NULL)"
    display_name: "Average Total Delivery Minutes"
    synonyms: ["average delivery duration"]
    comment: "Average elapsed minutes from order placement to delivery for completed deliveries."
    format:
      type: number
      decimal_places:
        type: exact
        places: 1
  - name: average_prep_minutes
    expr: "AVG(source.prep_minutes) FILTER (WHERE source.delivered_at IS NOT NULL)"
    display_name: "Average Preparation Minutes"
    synonyms: ["average prep time"]
    comment: "Average minutes from merchant acceptance to preparation for completed deliveries."
    format:
      type: number
      decimal_places:
        type: exact
        places: 1
  - name: average_courier_travel_minutes
    expr: "AVG(source.courier_travel_minutes) FILTER (WHERE source.delivered_at IS NOT NULL)"
    display_name: "Average Courier Travel Minutes"
    synonyms: ["average courier travel time"]
    comment: "Average minutes from pickup to delivery for completed deliveries."
    format:
      type: number
      decimal_places:
        type: exact
        places: 1
""",
    ),
    (
        "gold",
        "genie_mv_menu_item_sales",
        f"""
version: 1.1
source: {catalog}.gold.fact_order_item
comment: "Order-line quantities and item sales, grouped by the item version matched to the order."
joins:
  - name: dim_menu_item
    source: {catalog}.gold.dim_menu_item
    'on': source.menu_item_sk = dim_menu_item.menu_item_sk
dimensions:
  - name: order_date
    expr: source.order_date
    display_name: "Order Date"
    synonyms: ["date", "order day"]
    comment: "Calendar date on which the parent order was placed."
  - name: merchant_id
    expr: "COALESCE(source.merchant_id, 'Unknown')"
    display_name: "Merchant ID"
    synonyms: ["store ID"]
    comment: "Natural merchant identifier recorded on the order line."
  - name: item_name
    expr: "COALESCE(dim_menu_item.item_name, 'Unknown')"
    display_name: "Menu Item"
    synonyms: ["product", "dish"]
    comment: "Item name from the SCD2 menu-item version matched to the order line."
  - name: item_category
    expr: "COALESCE(dim_menu_item.category, 'Unknown')"
    display_name: "Menu Item Category"
    synonyms: ["category"]
    comment: "Menu category from the item version matched to the order line."
  - name: item_available_at_order
    expr: "CASE WHEN dim_menu_item.is_available = true THEN 'Available' WHEN dim_menu_item.is_available = false THEN 'Not available' ELSE 'Unknown' END"
    display_name: "Item Availability at Order"
    synonyms: ["available"]
    comment: "Availability flag from the menu-item version effective at order placement."
measures:
  - name: order_line_count
    expr: COUNT(1)
    display_name: "Order Lines"
    synonyms: ["line items"]
    comment: "Number of order-item fact rows at the order-line grain."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: units_sold
    expr: SUM(source.quantity)
    display_name: "Units Sold"
    synonyms: ["item quantity"]
    comment: "Sum of item quantities across order lines."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: item_line_sales
    expr: SUM(source.line_total)
    display_name: "Item Line Sales"
    synonyms: ["menu item sales"]
    comment: "Sum of line_total before order-level discounts; not merchant net revenue."
    format:
      type: currency
      currency_code: USD
      decimal_places:
        type: exact
        places: 2
  - name: orders_with_item
    expr: COUNT(DISTINCT source.order_id)
    display_name: "Orders with Item"
    synonyms: ["distinct orders"]
    comment: "Distinct parent orders represented by the selected order lines."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
""",
    ),
    (
        "gold",
        "genie_mv_payment_performance",
        f"""
version: 1.1
source: {catalog}.gold.fact_payment
comment: "Payment counts and captured payment amounts grouped by payment date and business dimensions."
joins:
  - name: dim_city
    source: {catalog}.gold.dim_city
    'on': source.city_id = dim_city.city_id
  - name: dim_merchant
    source: {catalog}.gold.dim_merchant
    'on': source.merchant_sk = dim_merchant.merchant_sk
dimensions:
  - name: payment_date
    expr: source.payment_date
    display_name: "Payment Date"
    synonyms: ["date", "payment day"]
    comment: "Calendar date of payment authorization."
  - name: payment_status
    expr: source.payment_status
    display_name: "Payment Status"
    synonyms: ["status"]
    comment: "Payment lifecycle status recorded in the payment fact."
  - name: payment_method
    expr: source.payment_method
    display_name: "Payment Method"
    synonyms: ["tender type"]
    comment: "Payment instrument recorded for the payment."
  - name: currency
    expr: source.currency
    display_name: "Currency"
    synonyms: ["currency code"]
    comment: "Currency code for the payment amount; group or filter by it before comparing amounts."
  - name: city_name
    expr: "COALESCE(dim_city.city_name, 'Unknown')"
    display_name: "City"
    synonyms: ["market", "location"]
    comment: "City associated with the order linked to this payment."
  - name: merchant_name
    expr: "COALESCE(dim_merchant.merchant_name, 'Unknown')"
    display_name: "Merchant"
    synonyms: ["restaurant", "store"]
    comment: "Merchant name from the SCD2 version matched to the linked order."
measures:
  - name: payment_count
    expr: COUNT(DISTINCT source.payment_id)
    display_name: "Payments"
    synonyms: ["number of payments"]
    comment: "Distinct payment records, regardless of payment status."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: captured_payment_count
    expr: "COUNT(DISTINCT source.payment_id) FILTER (WHERE source.payment_status = 'captured')"
    display_name: "Captured Payments"
    synonyms: ["successful payments"]
    comment: "Distinct payment records whose status is captured."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: captured_payment_amount
    expr: "SUM(source.total_amount) FILTER (WHERE source.payment_status = 'captured')"
    display_name: "Captured Payment Amount"
    synonyms: ["captured amount", "payment volume"]
    comment: "Sum of total_amount for captured payment records only."
    format:
      type: currency
      currency_code: USD
      decimal_places:
        type: exact
        places: 2
  - name: average_captured_payment_amount
    expr: "try_divide(MEASURE(captured_payment_amount), MEASURE(captured_payment_count))"
    display_name: "Average Captured Payment"
    synonyms: ["average payment amount"]
    comment: "Captured payment amount divided by captured payment count; null when there are no captured payments."
    format:
      type: currency
      currency_code: USD
      decimal_places:
        type: exact
        places: 2
""",
    ),
    (
        "gold",
        "genie_mv_refund_performance",
        f"""
version: 1.1
source: {catalog}.gold.fact_refund
comment: "Refund request counts and approved refund amounts grouped by refund date and order dimensions."
joins:
  - name: dim_city
    source: {catalog}.gold.dim_city
    'on': source.city_id = dim_city.city_id
  - name: dim_merchant
    source: {catalog}.gold.dim_merchant
    'on': source.merchant_sk = dim_merchant.merchant_sk
dimensions:
  - name: refund_date
    expr: source.refund_date
    display_name: "Refund Date"
    synonyms: ["date", "refund day"]
    comment: "Calendar date on which the refund was requested."
  - name: refund_status
    expr: source.refund_status
    display_name: "Refund Status"
    synonyms: ["status"]
    comment: "Workflow status of the refund request."
  - name: refund_reason
    expr: source.refund_reason
    display_name: "Refund Reason"
    synonyms: ["reason"]
    comment: "Reason recorded for the refund request."
  - name: city_name
    expr: "COALESCE(dim_city.city_name, 'Unknown')"
    display_name: "City"
    synonyms: ["market", "location"]
    comment: "City associated with the order linked to this refund."
  - name: merchant_name
    expr: "COALESCE(dim_merchant.merchant_name, 'Unknown')"
    display_name: "Merchant"
    synonyms: ["restaurant", "store"]
    comment: "Merchant name from the SCD2 version matched to the linked order."
measures:
  - name: refund_request_count
    expr: COUNT(DISTINCT source.refund_id)
    display_name: "Refund Requests"
    synonyms: ["refund count"]
    comment: "Distinct refund requests in any workflow status."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: approved_refund_count
    expr: "COUNT(DISTINCT source.refund_id) FILTER (WHERE source.refund_status = 'approved')"
    display_name: "Approved Refunds"
    synonyms: ["approved refund count"]
    comment: "Distinct refund requests whose workflow status is approved."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: approved_refund_amount
    expr: "SUM(source.refund_amount) FILTER (WHERE source.refund_status = 'approved')"
    display_name: "Approved Refund Amount"
    synonyms: ["refunded amount"]
    comment: "Sum of refund_amount for approved refund requests only."
    format:
      type: currency
      currency_code: USD
      decimal_places:
        type: exact
        places: 2
  - name: pending_refund_count
    expr: "COUNT(DISTINCT source.refund_id) FILTER (WHERE source.refund_status = 'pending')"
    display_name: "Pending Refunds"
    synonyms: ["refunds awaiting review"]
    comment: "Distinct refund requests whose workflow status is pending."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: rejected_refund_count
    expr: "COUNT(DISTINCT source.refund_id) FILTER (WHERE source.refund_status = 'rejected')"
    display_name: "Rejected Refunds"
    synonyms: ["denied refunds"]
    comment: "Distinct refund requests whose workflow status is rejected."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
""",
    ),
    (
        "gold",
        "genie_mv_support_operations",
        f"""
version: 1.1
source: {catalog}.gold.fact_customer_support
comment: "Customer support ticket volume and resolution time, grouped by ticket and order dimensions."
joins:
  - name: dim_city
    source: {catalog}.gold.dim_city
    'on': source.city_id = dim_city.city_id
  - name: dim_merchant
    source: {catalog}.gold.dim_merchant
    'on': source.merchant_sk = dim_merchant.merchant_sk
  - name: dim_customer
    source: {catalog}.gold.dim_customer
    'on': source.customer_sk = dim_customer.customer_sk
dimensions:
  - name: opened_date
    expr: source.opened_date
    display_name: "Ticket Opened Date"
    synonyms: ["date", "ticket date"]
    comment: "Calendar date on which the support ticket was opened."
  - name: reason
    expr: source.reason
    display_name: "Support Reason"
    synonyms: ["ticket topic"]
    comment: "Reason category recorded for the support ticket."
  - name: priority
    expr: source.priority
    display_name: "Ticket Priority"
    synonyms: ["urgency"]
    comment: "Priority assigned to the support ticket."
  - name: status
    expr: source.status
    display_name: "Ticket Status"
    synonyms: ["case status"]
    comment: "Workflow status recorded for the support ticket."
  - name: city_name
    expr: "COALESCE(dim_city.city_name, 'Unknown')"
    display_name: "City"
    synonyms: ["market", "location"]
    comment: "City associated with the order linked to this ticket."
  - name: merchant_name
    expr: "COALESCE(dim_merchant.merchant_name, 'Unknown')"
    display_name: "Merchant"
    synonyms: ["restaurant", "store"]
    comment: "Merchant name from the SCD2 version matched to the linked order."
  - name: customer_loyalty_tier
    expr: "COALESCE(dim_customer.loyalty_tier, 'Unknown')"
    display_name: "Customer Loyalty Tier"
    synonyms: ["loyalty level", "customer segment"]
    comment: "Loyalty tier from the customer dimension version matched to the linked order."
measures:
  - name: ticket_count
    expr: COUNT(DISTINCT source.ticket_id)
    display_name: "Support Tickets"
    synonyms: ["ticket volume", "case count"]
    comment: "Distinct support tickets, regardless of workflow status."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: closed_ticket_count
    expr: "COUNT(DISTINCT source.ticket_id) FILTER (WHERE source.status = 'closed')"
    display_name: "Closed Tickets"
    synonyms: ["resolved tickets"]
    comment: "Distinct tickets whose status is closed."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: average_closed_resolution_hours
    expr: "AVG(source.resolution_hours) FILTER (WHERE source.status = 'closed' AND source.resolution_hours IS NOT NULL)"
    display_name: "Average Closed-Ticket Resolution Hours"
    synonyms: ["average resolution time"]
    comment: "Average resolution hours for closed tickets only; non-closed tickets are excluded even if closed_at is populated."
    format:
      type: number
      decimal_places:
        type: exact
        places: 1
""",
    ),
    (
        "dq",
        "genie_mv_data_quality",
        f"""
version: 1.1
source: {catalog}.dq.dq_rule_results
comment: "Historical data-quality rule outcomes, with skipped checks kept separate from failures."
dimensions:
  - name: checked_date
    expr: "CAST(source.checked_at AS DATE)"
    display_name: "Check Date"
    synonyms: ["date", "run day"]
    comment: "Calendar date on which the data-quality rule result was recorded."
  - name: run_id
    expr: source.run_id
    display_name: "DQ Run ID"
    synonyms: ["quality run"]
    comment: "Identifier of the data-quality execution that produced the rule result."
  - name: rule_id
    expr: source.rule_id
    display_name: "DQ Rule"
    synonyms: ["rule"]
    comment: "Stable identifier of the data-quality rule."
  - name: source_table
    expr: source.source_table
    display_name: "Source Table"
    synonyms: ["table checked"]
    comment: "Fully qualified source table evaluated by the rule."
  - name: severity
    expr: source.severity
    display_name: "Rule Severity"
    synonyms: ["criticality"]
    comment: "Configured severity of the data-quality rule, such as critical or warning."
  - name: status
    expr: source.status
    display_name: "Rule Result"
    synonyms: ["outcome"]
    comment: "Result status: passed, failed, or skipped_missing_table."
measures:
  - name: rule_result_count
    expr: COUNT(1)
    display_name: "Rule Results"
    synonyms: ["check results"]
    comment: "Number of persisted rule-result rows, including skipped checks."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: evaluated_rule_count
    expr: "COUNT(1) FILTER (WHERE source.status IN ('passed', 'failed'))"
    display_name: "Evaluated Checks"
    synonyms: ["checks run"]
    comment: "Rule results that were actually evaluated; skipped rules are excluded."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: failed_rule_count
    expr: "COUNT(1) FILTER (WHERE source.status = 'failed')"
    display_name: "Failed Checks"
    synonyms: ["rule failures"]
    comment: "Evaluated rule results with failed status; includes warning-severity failures."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: skipped_rule_count
    expr: "COUNT(1) FILTER (WHERE source.status = 'skipped_missing_table')"
    display_name: "Skipped Checks"
    synonyms: ["unevaluated rules"]
    comment: "Rules skipped because their source table was missing."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: failed_record_count
    expr: "SUM(source.failed_record_count) FILTER (WHERE source.failed_record_count > 0)"
    display_name: "Failed Records"
    synonyms: ["bad records", "records in error"]
    comment: "Sum of positive failed-record counts; excludes the -1 sentinel used for skipped rules."
    format:
      type: number
      decimal_places:
        type: exact
        places: 0
  - name: rule_failure_rate
    expr: "try_divide(MEASURE(failed_rule_count), MEASURE(evaluated_rule_count))"
    display_name: "Rule Failure Rate"
    synonyms: ["check failure percentage"]
    comment: "Failed evaluated rules divided by all evaluated rules; skipped rules are excluded."
    format:
      type: percentage
      decimal_places:
        type: exact
        places: 1
""",
    ),
]

# Execute each full DDL statement through Spark SQL. Keeping the YAML body in this
# notebook preserves indentation, which is significant to the metric-view parser.
for schema_name, view_name, yaml_definition in metric_views:
    spark.sql(
        f"""
CREATE OR REPLACE VIEW {catalog}.{schema_name}.{view_name}
WITH METRICS
LANGUAGE YAML
AS $$
{yaml_definition}
$$
"""
    )
    print(f"Created or replaced {catalog}.{schema_name}.{view_name}")
