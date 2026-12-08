
# Databricks notebook source

# Project: E-Commerce Lakehouse
# Notebook: Gold Customer Analytics

from pyspark.sql import functions as F

# COMMAND ----------

# 1. Define catalog

catalog = "workspace"

# COMMAND ----------

# 2. Load Silver tables

customers = spark.table(f"{catalog}.silver.customers")
orders = spark.table(f"{catalog}.silver.orders")
order_items = spark.table(f"{catalog}.silver.order_items")

# COMMAND ----------

# 3. Keep delivered orders

delivered_orders = (
    orders
    .filter(F.col("order_status") == "delivered")
)

# COMMAND ----------

# 4. Calculate customer order metrics
# Group by customer_unique_id to identify actual customers

customer_orders = (
    delivered_orders
    .join(
        customers.select("customer_id", "customer_unique_id"),
        on="customer_id",
        how="inner"
    )
    .groupBy("customer_unique_id")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.min("order_purchase_timestamp").alias("first_order_date"),
        F.max("order_purchase_timestamp").alias("last_order_date")
    )
)

# COMMAND ----------

# 5. Calculate customer spending
# Join customer IDs to their unique customer IDs before aggregation

customer_spending = (
    delivered_orders
    .join(
        customers.select("customer_id", "customer_unique_id"),
        on="customer_id",
        how="inner"
    )
    .join(
        order_items.select("order_id", "price", "freight_value"),
        on="order_id",
        how="inner"
    )
    .groupBy("customer_unique_id")
    .agg(
        F.sum("price").alias("total_spending"),
        F.avg("price").alias("avg_item_price"),
        F.sum("freight_value").alias("total_freight")
    )
)

# COMMAND ----------

# 6. Combine customer metrics

gold_customer_analytics = (
    customers
    .select("customer_unique_id")
    .dropDuplicates(["customer_unique_id"])
    .join(
        customer_orders,
        on="customer_unique_id",
        how="left"
    )
    .join(
        customer_spending,
        on="customer_unique_id",
        how="left"
    )
    .withColumn(
        "total_orders",
        F.coalesce(F.col("total_orders"), F.lit(0))
    )
    .withColumn(
        "avg_order_value",
        F.when(
            F.col("total_orders") > 0,
            F.col("total_spending") / F.col("total_orders")
        )
    )
)

# COMMAND ----------

# 7. Save Gold table

gold_customer_analytics.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog}.gold.customer_analytics")

print("Gold Customer Analytics created successfully!")

# COMMAND ----------

# 8. Verify records

customer_result = spark.table(
    f"{catalog}.gold.customer_analytics"
)

print("Total unique customers:", customer_result.count())

display(customer_result.limit(10))

# COMMAND ----------

# 9. Check highest-spending customers

display(
    customer_result
    .filter(F.col("total_spending").isNotNull())
    .orderBy(F.desc("total_spending"))
    .limit(10)
)

# COMMAND ----------

# 10. Validate duplicate customer IDs

duplicates = (
    customer_result
    .groupBy("customer_unique_id")
    .count()
    .filter(F.col("count") > 1)
)

print("Duplicate customer IDs:", duplicates.count())
