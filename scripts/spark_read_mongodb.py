import os
from pyspark.sql import SparkSession

mongo_uri = os.environ["MONGO_URI"]

# Create Spark Session
spark = SparkSession.builder \
    .appName("AviationMongoDBReader") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.mongodb.read.connection.uri", mongo_uri) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Read MongoDB collection
df = spark.read \
    .format("mongodb") \
    .option("database", "aviation_db") \
    .option("collection", "flight_pricing") \
    .load()

# Total record count
print("Total MongoDB records:", df.count())

# Display schema
print("MongoDB Schema:")
df.printSchema()

# Display sample records
print("Sample Records:")
df.show(5, truncate=False)

# Count records by source system
print("Record Count by Source System:")
df.groupBy("source_system").count().show()

# Stop Spark Session
spark.stop()
