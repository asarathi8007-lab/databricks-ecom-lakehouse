# Databricks notebook source
### Defining catalog used

catalog = "workspace"

# COMMAND ----------

### Loading relevant silver layer tables

from pyspark.sql import functions as F

reviews = spark.table(f"{catalog}.silver.reviews")
orders = spark.table(f"{catalog}.silver.orders")

# COMMAND ----------

### Joining reviews with orders

review_data = (
    reviews
    .join(
        orders.select("order_id", "customer_id", "order_status"),
        "order_id",
        "left"
    )
)

# COMMAND ----------

### Creating reviews analytics data

gold_review_analytics = (
    review_data
    .withColumn(
        "review_response_hours",
        F.when(
            F.col("review_answer_timestamp").isNotNull()
            & F.col("review_creation_date").isNotNull(),
            F.round(
                (
                    F.unix_timestamp("review_answer_timestamp")
                    - F.unix_timestamp("review_creation_date")
                ) / 3600,
                2
            )
        )
    )
    .withColumn(
        "review_category",
        F.when(F.col("review_score").isin(4, 5), "Positive")
        .when(F.col("review_score") == 3, "Neutral")
        .when(F.col("review_score").isin(1, 2), "Negative")
        .otherwise("Unknown")
    )
    .withColumn(
        "has_review_comment",
        F.when(
            F.col("review_comment_message").isNotNull()
            & (F.length(F.trim(F.col("review_comment_message"))) > 0),
            True
        ).otherwise(False)
    )
)

# COMMAND ----------

### Saving data to gold layer

gold_review_analytics.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{catalog}.gold.review_analytics")

# COMMAND ----------

### Verifying data 

display(
    spark.table(f"{catalog}.gold.review_analytics")
)

# COMMAND ----------

### Checking count of records

spark.table(f"{catalog}.gold.review_analytics").count()


# COMMAND ----------

### Analyzing review distribution

display(
    spark.table(f"{catalog}.gold.review_analytics")
    .groupBy("review_category")
    .agg(
        F.count("*").alias("total_reviews"),
        F.avg("review_score").alias("average_rating"),
        F.avg("review_response_hours").alias("avg_response_hours")
    )
    .orderBy(F.desc("total_reviews"))
)