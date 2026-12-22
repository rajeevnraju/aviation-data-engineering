from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round, when

spark = (
    SparkSession.builder
    .appName("AircraftPartsAnalytics")
    .getOrCreate()
)

data = [
    ("GE90-TB-1001", "GE90", "Turbine Blade",
     5, 15000.0, 13500.0, 9000.0),

    ("GENX-FB-2001", "GEnx", "Fan Blade",
     20, 10000.0, 8500.0, 6000.0),

    ("GE9X-FN-3001", "GE9X", "Fuel Nozzle",
     10, 5000.0, 4500.0, 3000.0)
]

columns = [
    "part_number",
    "engine_model",
    "part_name",
    "quantity",
    "list_price",
    "selling_price",
    "manufacturing_cost"
]

df = spark.createDataFrame(data, columns)

df = df.withColumn(
    "sales_revenue",
    col("quantity") * col("selling_price")
)

df = df.withColumn(
    "total_cost",
    col("quantity") * col("manufacturing_cost")
)

df = df.withColumn(
    "gross_profit",
    col("sales_revenue") - col("total_cost")
)

df = df.withColumn(
    "gross_margin_percentage",
    when(
        col("sales_revenue") > 0,
        round(
            col("gross_profit") /
            col("sales_revenue") * 100, 2
        )
    )
)

df = df.withColumn(
    "discount_percentage",
    when(
        col("list_price") > 0,
        round(
            (col("list_price") - col("selling_price")) /
            col("list_price") * 100, 2
        )
    )
)

print("===== AIRCRAFT PARTS PRICING ANALYTICS =====")

df.show(truncate=False)

print("===== SELECTED BUSINESS METRICS =====")

df.select(
    "part_number",
    "sales_revenue",
    "total_cost",
    "gross_profit",
    "gross_margin_percentage",
    "discount_percentage"
).show(truncate=False)

spark.stop()
