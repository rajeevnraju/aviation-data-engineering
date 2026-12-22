from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_json, struct,
    round, lit, current_timestamp,
    to_timestamp
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType
)

spark = SparkSession.builder \
    .appName("AviationPricingStreaming") \
    .config("spark.sql.shuffle.partitions", "3") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 1. Define the incoming JSON schema

schema = StructType([
    StructField("event_id", StringType()),
    StructField("flight_id", StringType()),
    StructField("airline", StringType()),
    StructField("origin", StringType()),
    StructField("destination", StringType()),
    StructField("aircraft_type", StringType()),
    StructField("ticket_price", DoubleType()),
    StructField("currency", StringType()),
    StructField("available_seats", IntegerType()),
    StructField("total_seats", IntegerType()),
    StructField("booking_class", StringType()),
    StructField("event_timestamp", StringType())
])

# 2. Read real-time data from Kafka

raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "aviation-pricing-raw") \
    .option("startingOffsets", "earliest") \
    .load()

# 3. Convert Kafka binary messages into JSON

parsed_df = raw_df.select(
    from_json(
        col("value").cast("string"), schema
    ).alias("data")
).select("data.*")

# 4. Convert timestamp

parsed_df = parsed_df.withColumn(
    "event_timestamp",
    to_timestamp(col("event_timestamp"))
)

# 5. Validate incoming records

valid_df = parsed_df.filter(
    col("event_id").isNotNull() &
    col("flight_id").isNotNull() &
    col("event_timestamp").isNotNull() &
    (col("ticket_price") > 0) &
    (col("origin") != col("destination")) &
    (col("total_seats") > 0) &
    (col("available_seats") >= 0) &
    (col("available_seats") <= col("total_seats"))
)

# 6. Apply business transformations

processed_df = valid_df.withColumn(
    "occupied_seats",
    col("total_seats") - col("available_seats")
).withColumn(
    "occupancy_percentage",
    round(
        col("occupied_seats") /
        col("total_seats") * 100, 2
    )
).withColumn(
    "source_system", lit("KAFKA_STREAM")
).withColumn(
    "processing_timestamp", current_timestamp()
)

# 7. Convert transformed records to Kafka format

kafka_df = processed_df.select(
    col("flight_id").cast("string").alias("key"),
    to_json(struct("*")).alias("value")
)

# 8. Publish processed records to Kafka

query = kafka_df.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("topic", "aviation-pricing-processed") \
    .option("checkpointLocation",
            "/app/checkpoints/pricing-stream") \
    .outputMode("append") \
    .trigger(processingTime="5 seconds") \
    .start()

print("Aviation pricing streaming started")

query.awaitTermination()
