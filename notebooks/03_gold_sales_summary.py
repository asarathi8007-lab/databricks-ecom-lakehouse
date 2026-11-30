# Databricks notebook source

catalog = "workspace"

# Create Gold schema
spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS {catalog}.gold
""")

print("Gold schema created successfully!")


# COMMAND ----------

### Calculate sales summary using tables orders, order_items and customers
from pyspark.sql import functions as F

catalog = "workspace"

# Read Silver tables
orders = spark.table(f"{catalog}.silver.orders")
order_items = spark.table(f"{catalog}.silver.order_items")
customers = spark.table(f"{catalog}.silver.customers")

# Keep delivered orders
delivered_orders = orders.filter(
    F.col("order_status") == "delivered"
)

# Join orders with order items
sales = delivered_orders.join(
    order_items,
    on="order_id",
    how="inner"
)

# Join customer information
sales = sales.join(
    customers.select("customer_id", "customer_unique_id"),
    on="customer_id",
    how="left"
)

# Calculate monthly sales
gold_sales = (
    sales
    .withColumn(
        "order_month",
        F.date_format("order_purchase_timestamp", "yyyy-MM")
    )
    .groupBy("order_month")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("price").alias("product_revenue"),
        F.sum("freight_value").alias("freight_revenue"),
        F.countDistinct("customer_unique_id").alias("unique_customers")
    )
    .withColumn(
        "total_revenue",
        F.col("product_revenue") + F.col("freight_revenue")
    )
    .withColumn(
        "average_order_value",
        F.col("total_revenue") / F.col("total_orders")
    )
    .orderBy("order_month")
)

# Save Gold table
gold_sales.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog}.gold.sales_summary")

print("Gold sales summary created successfully!")

display(gold_sales)


# COMMAND ----------


gold_sales_check = spark.table("workspace.gold.sales_summary")

print("Gold sales records:", gold_sales_check.count())

display(
    gold_sales_check.orderBy("order_month")
)


# COMMAND ----------

