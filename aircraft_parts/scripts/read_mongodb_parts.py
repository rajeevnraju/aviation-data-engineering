import os
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("AircraftPartsMongoDBAnalytics") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

mongo_uri = os.environ["MONGO_URI"]

database = "aircraft_parts_db"

collections = [
    "parts_master",
    "parts_pricing",
    "sales_orders",
    "inventory",
    "business_events"
]

def read_mongodb(collection):

    return spark.read \
        .format("mongodb") \
        .option("connection.uri", mongo_uri) \
        .option("database", database) \
        .option("collection", collection) \
        .load()

total_records = 0

for collection in collections:

    print("\n================================")
    print("COLLECTION:", collection)
    print("================================")

    df = read_mongodb(collection)

    count = df.count()

    total_records += count

    print("Record count:", count)

    print("Schema:")
    df.printSchema()

    print("Sample records:")
    df.drop("_id").show(3, truncate=30)

print("\n================================")
print("TOTAL RECORDS:", total_records)
print("================================")

spark.stop()

print("MONGODB SPARK READ COMPLETED")

