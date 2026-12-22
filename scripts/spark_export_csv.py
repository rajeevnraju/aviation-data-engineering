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


from pyspark.sql.functions import (
    avg, min, max, count, sum, when
)

# Standardize airline names
clean_df = clean_df.withColumn(
    "airline",
    when(
        col("airline") == "Porter",
        "Porter Airlines"
    ).otherwise(col("airline"))
)

# 1. Airline pricing analytics
airline_pricing = clean_df.groupBy(
    "airline", "currency"
).agg(
    count("*").alias("total_records"),
    round(avg("ticket_price"), 2).alias("avg_price"),
    min("ticket_price").alias("min_price"),
    max("ticket_price").alias("max_price")
).orderBy(col("avg_price").desc())

print("AIRLINE PRICING ANALYTICS")
airline_pricing.show(truncate=False)

# 2. Route pricing analytics
route_pricing = clean_df.groupBy(
    "origin", "destination", "currency"
).agg(
    count("*").alias("total_records"),
    round(avg("ticket_price"), 2).alias("avg_price"),
    min("ticket_price").alias("min_price"),
    max("ticket_price").alias("max_price")
).orderBy(col("avg_price").desc())

print("ROUTE PRICING ANALYTICS")
route_pricing.show(20, truncate=False)

# 3. Airline occupancy analytics
airline_occupancy = clean_df.groupBy(
    "airline"
).agg(
    sum("total_seats").alias("total_capacity"),
    sum("available_seats").alias("available_seats"),
    sum("occupied_seats").alias("occupied_seats")
).withColumn(
    "occupancy_percentage",
    round(
        col("occupied_seats") /
        col("total_capacity") * 100,
        2
    )
).orderBy(col("occupancy_percentage").desc())

print("AIRLINE OCCUPANCY ANALYTICS")
airline_occupancy.show(truncate=False)

# 4. Booking class analytics
booking_class_pricing = clean_df.groupBy(
    "booking_class", "currency"
).agg(
    count("*").alias("total_records"),
    round(avg("ticket_price"), 2).alias("avg_price"),
    min("ticket_price").alias("min_price"),
    max("ticket_price").alias("max_price")
)

print("BOOKING CLASS ANALYTICS")
booking_class_pricing.show(truncate=False)

# 5. Daily pricing trends
daily_pricing = clean_df.groupBy(
    "event_date", "currency"
).agg(
    count("*").alias("total_records"),
    round(avg("ticket_price"), 2).alias("avg_price"),
    round(avg("occupancy_percentage"), 2).alias(
        "avg_occupancy_percentage"
    )
).orderBy("event_date")

print("DAILY PRICING TRENDS")
daily_pricing.show(50, truncate=False)

# 6. Source system reconciliation
source_summary = clean_df.groupBy(
    "source_system"
).count()

print("SOURCE SYSTEM RECONCILIATION")
source_summary.show(truncate=False)


# CSV output directory
output_path = "/app/data/processed/analytics"

# Analytics DataFrames
reports = {
    "flight_pricing_detail": clean_df,
    "airline_pricing": airline_pricing,
    "route_pricing": route_pricing,
    "airline_occupancy": airline_occupancy,
    "booking_class_pricing": booking_class_pricing,
    "daily_pricing": daily_pricing,
    "source_summary": source_summary
}

# Export each DataFrame
for report_name, report_df in reports.items():

    report_path = f"{output_path}/{report_name}"

    report_df.coalesce(1).write         .mode("overwrite")         .option("header", "true")         .csv(report_path)

    print(
        f"Export completed: {report_name}"
        f" | Records: {report_df.count()}"
    )

print("All analytics reports exported successfully")

spark.stop()
