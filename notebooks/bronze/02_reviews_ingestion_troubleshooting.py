### Inspect the records in review before changing the bronze layer file
from pyspark.sql import functions as F
from pyspark.sql.window import Window
catalog = "workspace"


from pyspark.sql import functions as F

reviews = spark.table("workspace.bronze.reviews")

# Inspect examples that don't match the expected ID format
invalid_reviews = reviews.filter(
    F.col("review_id").isNotNull() &
    ~F.upper(F.col("review_id")).rlike("^[0-9A-F]{32}$")
)

display(invalid_reviews.limit(15))

# Check the lengths of review IDs
display(
    invalid_reviews
    .withColumn("id_length", F.length("review_id"))
    .groupBy("id_length")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------


### For corrected CSV read

reviews_test = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .option("multiLine", "true")
    .option("quote", '"')
    .option("escape", '"')
    .load("/Volumes/workspace/default/raw_data/order_reviews.csv")
)

print("Fresh CSV record count:", reviews_test.count())

print("Column count:", len(reviews_test.columns))
print("Columns:", reviews_test.columns)

# Check review ID quality
invalid_reviews_test = reviews_test.filter(
    F.col("review_id").isNull() |
    ~F.upper(F.col("review_id")).rlike("^[0-9A-F]{32}$")
)

print("Invalid review IDs:", invalid_reviews_test.count())

# Inspect correctly parsed records
display(reviews_test.limit(10))


# COMMAND ----------
# Repair Bronze Reviews only if all review IDs are valid

if invalid_reviews_test.count() == 0:
    reviews_test.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable("workspace.bronze.reviews")

    print("Bronze reviews table successfully repaired!")
else:
    print("ERROR: Invalid review IDs found. Bronze table was not overwritten.")


