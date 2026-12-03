# Databricks notebook source
### Defining the catalog

catalog = "workspace"

# COMMAND ----------

### Loading relevant silver layer tables

from pyspark.sql import functions as F

customers = spark.table(f"{catalog}.silver.customers")
orders = spark.table(f"{catalog}.silver.orders")
order_items = spark.table(f"{catalog}.silver.order_items")

# COMMAND ----------

### Building customer order metrics

customer_orders = (
    orders
    .filter(F.col("order_status") == "delivered")
    .join(
        customers.select("customer_id", "customer_unique_id"),
        "customer_id",
        "inner"
    )
    .groupBy("customer_unique_id")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.min("order_purchase_timestamp").alias("first_order_date"),
        F.max("order_purchase_timestamp").alias("last_order_date")
    )
)

customer_spending = (
    orders
    .filter(F.col("order_status") == "delivered")
    .join(order_items, "order_id", "inner")
    .groupBy("customer_id")
    .agg(
        F.sum("price").alias("total_spending"),
        F.avg("price").alias("avg_item_price"),
        F.sum("freight_value").alias("total_freight")
    )
)

# COMMAND ----------

# DBTITLE 1,Combining customer metrics data
### Combining customer metrics data

gold_customer_analytics = (
    customers
    .join(customer_orders, "customer_unique_id", "left")
    .join(customer_spending, "customer_id", "left")
    .withColumn(
        "avg_order_value",
        F.when(
            F.col("total_orders") > 0,
            F.col("total_spending") / F.col("total_orders")
        )
    )
)

# COMMAND ----------

### Saving table to the gold layer

gold_customer_analytics.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.gold.customer_analytics")

# COMMAND ----------

### Verifying the table created

spark.table(f"{catalog}.gold.customer_analytics").count()
display(spark.table(f"{catalog}.gold.customer_analytics"))