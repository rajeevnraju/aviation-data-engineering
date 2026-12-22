from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_json, struct,
    when, round, current_timestamp,
    to_timestamp, date_format
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, IntegerType
)

spark = SparkSession.builder \
    .appName("AircraftPartsStructuredStreaming") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.sql.shuffle.partitions", "3") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 1. Define Kafka JSON schema

schema = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("part_number", StringType()),
    StructField("part_name", StringType()),
    StructField("engine_model", StringType()),
    StructField("part_category", StringType()),
    StructField("manufacturing_cost", DoubleType()),
    StructField("list_price", DoubleType()),
    StructField("selling_price", DoubleType()),
    StructField("currency", StringType()),
    StructField("customer_region", StringType()),
    StructField("customer_id", StringType()),
    StructField("order_id", StringType()),
    StructField("quantity", IntegerType()),
    StructField("order_status", StringType()),
    StructField("warehouse_id", StringType()),
    StructField("stock_quantity", IntegerType()),
    StructField("allocated_quantity", IntegerType()),
    StructField("available_quantity", IntegerType()),
    StructField("reorder_level", IntegerType()),
    StructField("event_timestamp", StringType()),
    StructField("source_system", StringType())
])

# 2. Read streaming data from Kafka

raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "aircraft-parts-raw") \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "true") \
    .load()

# 3. Parse JSON messages

parsed_df = raw_df.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data"),
    col("partition").alias("kafka_partition"),
    col("offset").alias("kafka_offset")
).select(
    "data.*",
    "kafka_partition",
    "kafka_offset"
)

parsed_df = parsed_df.withColumn(
    "event_timestamp",
    to_timestamp(col("event_timestamp"))
)

# 4. Common data validation

valid_df = parsed_df.filter(
    col("event_id").isNotNull() &
    col("part_number").isNotNull() &
    col("event_timestamp").isNotNull() &
    (col("list_price") > 0) &
    (col("manufacturing_cost") > 0) &
    col("event_type").isin(
        "PRICE_UPDATE",
        "SALES_ORDER",
        "INVENTORY_UPDATE"
    )
)

# 5. Event-specific validation

valid_df = valid_df.filter(
    (
        (col("event_type") == "PRICE_UPDATE") &
        (col("selling_price") > 0)
    ) |
    (
        (col("event_type") == "SALES_ORDER") &
        (col("selling_price") > 0) &
        (col("quantity") > 0) &
        col("order_id").isNotNull()
    ) |
    (
        (col("event_type") == "INVENTORY_UPDATE") &
        col("warehouse_id").isNotNull() &
        (col("stock_quantity") >= 0) &
        (col("allocated_quantity") >= 0) &
        (col("allocated_quantity") <= col("stock_quantity")) &
        (col("reorder_level") >= 0) &
        (
            col("available_quantity") ==
            col("stock_quantity") - col("allocated_quantity")
        )
    )
)

# 6. Pricing transformations

processed_df = valid_df.withColumn(
    "discount_percentage",
    when(
        col("event_type").isin("PRICE_UPDATE", "SALES_ORDER"),
        round(
            (col("list_price") - col("selling_price")) /
            col("list_price") * 100, 2
        )
    )
).withColumn(
    "unit_profit",
    when(
        col("event_type").isin("PRICE_UPDATE", "SALES_ORDER"),
        round(
            col("selling_price") -
            col("manufacturing_cost"), 2
        )
    )
).withColumn(
    "gross_margin_percentage",
    when(
        col("event_type").isin("PRICE_UPDATE", "SALES_ORDER"),
        round(
            col("unit_profit") /
            col("selling_price") * 100, 2
        )
    )
)

# 7. Sales order transformations

processed_df = processed_df.withColumn(
    "order_value",
    when(
        col("event_type") == "SALES_ORDER",
        round(col("quantity") * col("selling_price"), 2)
    )
).withColumn(
    "total_manufacturing_cost",
    when(
        col("event_type") == "SALES_ORDER",
        round(
            col("quantity") * col("manufacturing_cost"), 2
        )
    )
).withColumn(
    "potential_gross_profit",
    when(
        col("event_type") == "SALES_ORDER",
        round(
            col("order_value") -
            col("total_manufacturing_cost"), 2
        )
    )
)

# 8. Inventory transformations

processed_df = processed_df.withColumn(
    "inventory_status",
    when(
        col("event_type") == "INVENTORY_UPDATE",
        when(
            col("available_quantity") < col("reorder_level"),
            "REORDER_REQUIRED"
        ).otherwise("SUFFICIENT_STOCK")
    )
)

# 9. Audit timestamps

processed_df = processed_df.withColumn(
    "processing_timestamp",
    current_timestamp()
)

timestamp_format = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"

processed_df = processed_df.withColumn(
    "event_timestamp",
    date_format(col("event_timestamp"), timestamp_format)
).withColumn(
    "processing_timestamp",
    date_format(col("processing_timestamp"), timestamp_format)
)

# 10. Convert transformed records into Kafka JSON

kafka_output = processed_df.select(
    col("part_number").cast("string").alias("key"),
    to_json(
        struct(*[col(c) for c in processed_df.columns])
    ).alias("value")
)

# 11. Publish processed events to Kafka

query = kafka_output.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("topic", "aircraft-parts-processed") \
    .option(
        "checkpointLocation",
        "/app/checkpoints/parts_streaming"
    ) \
    .outputMode("append") \
    .trigger(availableNow=True) \
    .start()

print("AIRCRAFT PARTS STREAMING STARTED")

query.awaitTermination()

print("AIRCRAFT PARTS STREAMING COMPLETED")

spark.stop()

