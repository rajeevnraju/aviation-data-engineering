from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round

spark = SparkSession.builder \
    .appName("AviationSparkTest") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

data = [
    ("AC101", "Air Canada", 450.0, 45, 250),
    ("WS201", "WestJet", 350.0, 25, 180),
    ("PD301", "Porter", 550.0, 30, 132)
]

columns = [
    "flight_id",
    "airline",
    "ticket_price",
    "available_seats",
    "total_seats"
]

df = spark.createDataFrame(data, columns)

df = df.withColumn(
    "occupied_seats",
    col("total_seats") - col("available_seats")
)

df = df.withColumn(
    "occupancy_percentage",
    round(col("occupied_seats") / col("total_seats") * 100, 2)
)

df.show(truncate=False)

print("Total records:", df.count())
print("PySpark test completed successfully")

spark.stop()
