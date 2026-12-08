# Databricks notebook source
### Defining catalog

catalog = "workspace"

# COMMAND ----------

### Loading relevant silver layer tables

from pyspark.sql import functions as F

payments = spark.table(f"{catalog}.silver.payments")
orders = spark.table(f"{catalog}.silver.orders")

# COMMAND ----------

### Joining payments with orders

payment_data = (
    payments
    .join(
        orders.select("order_id", "order_status"),
        "order_id",
        "left"
    )
)

# COMMAND ----------

### Creating payment analytics where we aggregate by payment method

gold_payment_analytics = (
    payment_data
    .groupBy("payment_type")
    .agg(
        F.count("*").alias("total_payment_records"),
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("payment_value").alias("total_payment_value"),
        F.avg("payment_value").alias("avg_payment_value"),
        F.avg("payment_installments").alias("avg_installments"),
        F.max("payment_installments").alias("max_installments")
    )
    .orderBy(F.desc("total_payment_value"))
)

# COMMAND ----------

### Saving aggregated data to a table

gold_payment_analytics.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.gold.payment_analytics")

# COMMAND ----------

### Verifying created table

display(
    spark.table(f"{catalog}.gold.payment_analytics")
    .orderBy(F.desc("total_payment_value"))
)

# COMMAND ----------

### Verifying record count

spark.table(f"{catalog}.gold.payment_analytics").count()