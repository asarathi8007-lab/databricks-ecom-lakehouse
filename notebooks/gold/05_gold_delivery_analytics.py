# Databricks notebook source
### Defining workspace

catalog = "workspace"

# COMMAND ----------

### Loading relevant silver layer tables

from pyspark.sql import functions as F

orders = spark.table(f"{catalog}.silver.orders")

# COMMAND ----------

### Creating delivery metrics where we calculate delivery durations and compare actual and estimated delivery dates
gold_delivery_analytics = (
    orders
    .select(
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    )
    .withColumn(
        "actual_delivery_days",
        F.when(
            F.col("order_delivered_customer_date").isNotNull(),
            F.round(
                F.unix_timestamp("order_delivered_customer_date")
                - F.unix_timestamp("order_purchase_timestamp")
            ) / 86400
        )
    )
    .withColumn(
        "estimated_delivery_days",
        F.round(
            (
                F.unix_timestamp("order_estimated_delivery_date")
                - F.unix_timestamp("order_purchase_timestamp")
            ) / 86400,
            2
        )
    )
    .withColumn(
        "delivery_delay_days",
        F.when(
            F.col("order_delivered_customer_date").isNotNull(),
            F.round(
                (
                    F.unix_timestamp("order_delivered_customer_date")
                    - F.unix_timestamp("order_estimated_delivery_date")
                ) / 86400,
                2
            )
        )
    )
    .withColumn(
        "is_late_delivery",
        F.when(
            F.col("order_delivered_customer_date").isNull(),
            None
        ).otherwise(
            F.col("order_delivered_customer_date")
            > F.col("order_estimated_delivery_date")
        )
    )
    .withColumn(
        "delivery_performance",
        F.when(
            F.col("order_delivered_customer_date").isNull(),
            "Not Delivered"
        )
        .when(
            F.col("order_delivered_customer_date")
            <= F.col("order_estimated_delivery_date"),
            "On Time"
        )
        .otherwise("Late")
    )
)

# COMMAND ----------

### Saving data to gold layer table

gold_delivery_analytics.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.gold.delivery_analytics")

# COMMAND ----------

### Verifying the table created

display(
    spark.table(f"{catalog}.gold.delivery_analytics")
    .orderBy(F.desc("delivery_delay_days"))
)

# COMMAND ----------

### Checking record count

spark.table(f"{catalog}.gold.delivery_analytics").count()

# COMMAND ----------

### Analyzing delivery performance

display(
    spark.table(f"{catalog}.gold.delivery_analytics")
    .groupBy("delivery_performance")
    .agg(
        F.count("*").alias("total_orders"),
        F.avg("actual_delivery_days").alias("avg_delivery_days"),
        F.avg("delivery_delay_days").alias("avg_delay_days")
    )
    .orderBy("total_orders", ascending=False)
)

# COMMAND ----------

