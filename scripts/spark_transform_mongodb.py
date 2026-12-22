import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, coalesce, upper, trim,
    round, to_date, current_timestamp
)

# Create Spark session
spark = SparkSession.builder \
    .appName("AviationPricingTransformation") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config(
        "spark.mongodb.read.connection.uri",
        os.environ["MONGO_URI"]
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Read MongoDB
df = spark.read \
    .format("mongodb") \
    .option("database", "aviation_db") \
    .option("collection", "flight_pricing") \
    .option("sampleSize", "10000") \
    .load()

df = df.cache()

print("Source record count:", df.count())

# Standardize data types
df = df.withColumn(
    "ticket_price", col("ticket_price").cast("double")
).withColumn(
    "available_seats", col("available_seats").cast("long")
).withColumn(
    "total_seats", col("total_seats").cast("long")
).withColumn(
    "event_timestamp", col("event_timestamp").cast("timestamp")
)

# Handle missing source system
df = df.withColumn(
    "source_system",
    coalesce(col("source_system"), lit("MANUAL"))
)

# Standardize airport codes
df = df.withColumn(
    "origin", upper(trim(col("origin")))
).withColumn(
    "destination", upper(trim(col("destination")))
)

# Validate records
clean_df = df.filter(
    col("flight_id").isNotNull() &
    col("event_timestamp").isNotNull() &
    (col("ticket_price") > 0) &
    (col("total_seats") > 0) &
    (col("available_seats") >= 0) &
    (col("available_seats") <= col("total_seats")) &
    (col("origin") != col("destination"))
)

# Calculate business metrics
clean_df = clean_df.withColumn(
    "occupied_seats",
    col("total_seats") - col("available_seats")
).withColumn(
    "occupancy_percentage",
    round(
        col("occupied_seats") / col("total_seats") * 100,
        2
    )
)

# Add analytics fields
clean_df = clean_df.withColumn(
    "event_date", to_date(col("event_timestamp"))
).withColumn(
    "analytics_timestamp", current_timestamp()
)

clean_df = clean_df.cache()

# Data reconciliation
source_count = df.count()
clean_count = clean_df.count()

print("Source records:", source_count)
print("Valid records:", clean_count)
print("Rejected records:", source_count - clean_count)

# Display transformed schema
clean_df.printSchema()

# Display sample records
clean_df.select(
    "flight_id",
    "airline",
    "ticket_price",
    "total_seats",
    "available_seats",
    "occupied_seats",
    "occupancy_percentage",
    "source_system",
    "event_date"
).show(10, truncate=False)

# Source system reconciliation
clean_df.groupBy("source_system").count().show()

spark.stop()
