# Databricks notebook source
### Set the catalog
catalog = "workspace"

# COMMAND ----------

### loading relevant silver tables

from pyspark.sql import functions as F

orders = spark.table(f"{catalog}.silver.orders")
order_items = spark.table(f"{catalog}.silver.order_items")
products = spark.table(f"{catalog}.silver.products")

# COMMAND ----------

### Creating product level metrics using sales metrics reflecting completed purchases

delivered_orders = (
    orders
    .filter(F.col("order_status") == "delivered")
    .select("order_id")
)

delivered_items = (
    order_items
    .join(delivered_orders, "order_id", "inner")
)

product_metrics = (
    delivered_items
    .groupBy("product_id")
    .agg(
        F.count("order_item_id").alias("total_units_sold"),
        F.countDistinct("order_id").alias("total_orders"),
        F.countDistinct("seller_id").alias("unique_sellers"),
        F.sum("price").alias("total_revenue"),
        F.sum("freight_value").alias("total_freight"),
        F.avg("price").alias("avg_item_price"),
        F.max("price").alias("max_item_price"),
        F.min("price").alias("min_item_price")
    )
)

# COMMAND ----------

### Joining product details

gold_product_performance = (
    product_metrics
    .join(products, "product_id", "left")
)

# COMMAND ----------

### Saving to gold layer

gold_product_performance.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.gold.product_performance")

# COMMAND ----------

### verifing the table created

display(
    spark.table(f"{catalog}.gold.product_performance")
    .orderBy(F.desc("total_revenue"))
)

# COMMAND ----------

### checking the count

spark.table(f"{catalog}.gold.product_performance").count()