-- Apply Databricks' certification status system tag to the approved Genie
-- metric views in the development catalog.
--
-- Run this only after the metric definitions and business meanings have been
-- reviewed. The executing principal needs ASSIGN on the governed tag and
-- permission to apply tags to each view.

SET TAG ON VIEW ue_marketplace_lakehouse_dev.gold.genie_mv_marketplace_order_performance
  `system.certification_status` = `certified`;

SET TAG ON VIEW ue_marketplace_lakehouse_dev.gold.genie_mv_delivery_performance
  `system.certification_status` = `certified`;

SET TAG ON VIEW ue_marketplace_lakehouse_dev.gold.genie_mv_menu_item_sales
  `system.certification_status` = `certified`;

SET TAG ON VIEW ue_marketplace_lakehouse_dev.gold.genie_mv_payment_performance
  `system.certification_status` = `certified`;

SET TAG ON VIEW ue_marketplace_lakehouse_dev.gold.genie_mv_refund_performance
  `system.certification_status` = `certified`;

SET TAG ON VIEW ue_marketplace_lakehouse_dev.gold.genie_mv_support_operations
  `system.certification_status` = `certified`;

SET TAG ON VIEW ue_marketplace_lakehouse_dev.dq.genie_mv_data_quality
  `system.certification_status` = `certified`;

-- Confirm that each requested metric view has the expected system tag.
SELECT
  catalog_name,
  schema_name,
  table_name AS view_name,
  tag_value AS certification_status
FROM ue_marketplace_lakehouse_dev.information_schema.table_tags
WHERE tag_name = 'system.certification_status'
  AND tag_value = 'certified'
  AND (
    (schema_name = 'gold' AND table_name IN (
      'genie_mv_marketplace_order_performance',
      'genie_mv_delivery_performance',
      'genie_mv_menu_item_sales',
      'genie_mv_payment_performance',
      'genie_mv_refund_performance',
      'genie_mv_support_operations'
    ))
    OR (schema_name = 'dq' AND table_name = 'genie_mv_data_quality')
  )
ORDER BY schema_name, table_name;
