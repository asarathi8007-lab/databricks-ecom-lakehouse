# Databricks notebook source
# DBTITLE 1,Gold layer overview
# MAGIC %sql
# MAGIC -- SQL query for gold layer overview
# MAGIC SELECT 'sales_summary' AS table_name,
# MAGIC        COUNT(*) AS total_records
# MAGIC FROM workspace.gold.sales_summary
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'customer_analytics',
# MAGIC        COUNT(*)
# MAGIC FROM workspace.gold.customer_analytics
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'product_performance',
# MAGIC        COUNT(*)
# MAGIC FROM workspace.gold.product_performance
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'payment_analytics',
# MAGIC        COUNT(*)
# MAGIC FROM workspace.gold.payment_analytics
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'delivery_analytics',
# MAGIC        COUNT(*)
# MAGIC FROM workspace.gold.delivery_analytics
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'review_analytics',
# MAGIC        COUNT(*)
# MAGIC FROM workspace.gold.review_analytics;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Code for identifying products generating highest revenue
# MAGIC
# MAGIC SELECT
# MAGIC     product_id,
# MAGIC     total_units_sold,
# MAGIC     total_orders,
# MAGIC     total_revenue,
# MAGIC     avg_item_price
# MAGIC FROM workspace.gold.product_performance
# MAGIC ORDER BY total_revenue DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Code for identifying highest-value customer
# MAGIC
# MAGIC SELECT
# MAGIC     customer_unique_id,
# MAGIC     total_orders,
# MAGIC     ROUND(total_spending, 2) AS total_spending,
# MAGIC     ROUND(avg_order_value, 2) AS avg_order_value,
# MAGIC     first_order_date,
# MAGIC     last_order_date
# MAGIC FROM workspace.gold.customer_analytics
# MAGIC WHERE total_spending IS NOT NULL
# MAGIC ORDER BY total_spending DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SQL code to analyze which payment methods are most popular
# MAGIC
# MAGIC SELECT
# MAGIC     payment_type,
# MAGIC     total_payment_records,
# MAGIC     total_orders,
# MAGIC     ROUND(total_payment_value, 2) AS total_payment_value,
# MAGIC     ROUND(avg_payment_value, 2) AS avg_payment_value,
# MAGIC     ROUND(avg_installments, 2) AS avg_installments
# MAGIC FROM workspace.gold.payment_analytics
# MAGIC ORDER BY total_payment_value DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SQL code to measure how many orders were delivered on time vs late ,and average delivery duration
# MAGIC
# MAGIC SELECT
# MAGIC     delivery_performance,
# MAGIC     COUNT(*) AS total_orders,
# MAGIC     ROUND(
# MAGIC         100.0 * COUNT(*) / SUM(COUNT(*)) OVER (),
# MAGIC         2
# MAGIC     ) AS percentage_of_orders,
# MAGIC     ROUND(AVG(actual_delivery_days), 2) AS avg_delivery_days,
# MAGIC     ROUND(AVG(delivery_delay_days), 2) AS avg_delay_days
# MAGIC FROM workspace.gold.delivery_analytics
# MAGIC GROUP BY delivery_performance
# MAGIC ORDER BY total_orders DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SQL code to understand customer satisfaction by review score
# MAGIC
# MAGIC SELECT
# MAGIC     review_score,
# MAGIC     review_category,
# MAGIC     COUNT(*) AS total_reviews,
# MAGIC     ROUND(
# MAGIC         100.0 * COUNT(*) / SUM(COUNT(*)) OVER (),
# MAGIC         2
# MAGIC     ) AS percentage_of_reviews
# MAGIC FROM workspace.gold.review_analytics
# MAGIC GROUP BY
# MAGIC     review_score,
# MAGIC     review_category
# MAGIC ORDER BY
# MAGIC     review_score;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SQL code to inspect sales_summary table
# MAGIC
# MAGIC DESCRIBE TABLE workspace.gold.sales_summary;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Monthly sales trend query
# MAGIC
# MAGIC SELECT
# MAGIC     order_month,
# MAGIC     total_orders,
# MAGIC     unique_customers,
# MAGIC     ROUND(product_revenue, 2) AS product_revenue,
# MAGIC     ROUND(freight_revenue, 2) AS freight_revenue,
# MAGIC     ROUND(total_revenue, 2) AS total_revenue,
# MAGIC     ROUND(average_order_value, 2) AS average_order_value
# MAGIC FROM workspace.gold.sales_summary
# MAGIC ORDER BY order_month;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- month over month revenue growth query
# MAGIC
# MAGIC WITH monthly_sales AS (
# MAGIC     SELECT
# MAGIC         order_month,
# MAGIC         total_revenue
# MAGIC     FROM workspace.gold.sales_summary
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     order_month,
# MAGIC     ROUND(total_revenue, 2) AS current_month_revenue,
# MAGIC
# MAGIC     ROUND(
# MAGIC         LAG(total_revenue) OVER (
# MAGIC             ORDER BY order_month
# MAGIC         ),
# MAGIC         2
# MAGIC     ) AS previous_month_revenue,
# MAGIC
# MAGIC     ROUND(
# MAGIC         (
# MAGIC             total_revenue -
# MAGIC             LAG(total_revenue) OVER (
# MAGIC                 ORDER BY order_month
# MAGIC             )
# MAGIC         ) * 100.0 /
# MAGIC         NULLIF(
# MAGIC             LAG(total_revenue) OVER (
# MAGIC                 ORDER BY order_month
# MAGIC             ),
# MAGIC             0
# MAGIC         ),
# MAGIC         2
# MAGIC     ) AS revenue_growth_percentage
# MAGIC
# MAGIC FROM monthly_sales
# MAGIC ORDER BY order_month;
