from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("AviationKafkaTest") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

df = spark.read \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "aviation-pricing-raw") \
    .option("startingOffsets", "earliest") \
    .option("endingOffsets", "latest") \
    .load()

df.selectExpr(
    "CAST(key AS STRING) AS flight_id",
    "CAST(value AS STRING) AS message",
    "topic",
    "partition",
    "offset"
).show(5, truncate=False)

print("Total Kafka records:", df.count())
print("Spark Kafka connectivity test successful")

spark.stop()
