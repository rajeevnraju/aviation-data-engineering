import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("AircraftPartsInventoryStreamingAnalytics") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

mongo_uri = os.environ["MONGO_URI"]

output_path = "/app/data/processed/analytics"


# 1. Reusable MongoDB reader

def read_mongodb(collection):

    return spark.read \
        .format("mongodb") \
        .option("connection.uri", mongo_uri) \
        .option("database", "aircraft_parts_db") \
        .option("collection", collection) \
        .load() \
        .drop("_id")


# 2. Reusable CSV writer

def write_csv(df, report_name):

    df.coalesce(1).write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(f"{output_path}/{report_name}")

    print(f"Report generated: {report_name}")


# 3. Read MongoDB collections

inventory = read_mongodb("inventory")
events = read_mongodb("business_events")

print("Batch inventory records:", inventory.count())
print("Business events:", events.count())


# 4. Extract Kafka inventory updates

stream_inventory = events.filter(
    F.col("event_type") == "INVENTORY_UPDATE"
)

inventory_columns = [
    "event_id",
    "part_number",
    "part_name",
    "engine_model",
    "part_category",
    "warehouse_id",
    "stock_quantity",
    "allocated_quantity",
    "available_quantity",
    "reorder_level",
    "event_timestamp",
    "source_system"
]

combined_inventory = inventory.select(
    *inventory_columns
).unionByName(
    stream_inventory.select(*inventory_columns)
)


# 5. Select latest inventory snapshot

window_spec = Window.partitionBy(
    "part_number",
    "warehouse_id"
).orderBy(
    F.col("event_timestamp").desc(),
    F.col("event_id").desc()
)

latest_inventory = combined_inventory.withColumn(
    "row_number",
    F.row_number().over(window_spec)
).filter(
    F.col("row_number") == 1
).drop("row_number")


# 6. Inventory business transformations

latest_inventory = latest_inventory.withColumn(
    "available_quantity",
    F.col("stock_quantity") -
    F.col("allocated_quantity")
).withColumn(
    "inventory_status",
    F.when(
        F.col("available_quantity") <
        F.col("reorder_level"),
        "REORDER_REQUIRED"
    ).otherwise("SUFFICIENT_STOCK")
).withColumn(
    "reorder_shortfall",
    F.greatest(
        F.col("reorder_level") -
        F.col("available_quantity"),
        F.lit(0)
    )
)

latest_inventory.cache()


# REPORT 1: Warehouse inventory analysis

inventory_report = latest_inventory.groupBy(
    "warehouse_id"
).agg(
    F.countDistinct("part_number").alias("total_parts"),
    F.sum("stock_quantity").alias("total_stock"),
    F.sum("allocated_quantity").alias("total_allocated"),
    F.sum("available_quantity").alias("total_available"),
    F.sum(
        F.when(
            F.col("inventory_status") == "REORDER_REQUIRED",
            1
        ).otherwise(0)
    ).alias("parts_requiring_reorder")
)

inventory_report.show(truncate=False)

write_csv(inventory_report, "inventory_analysis")


# REPORT 2: Reorder alerts

reorder_report = latest_inventory.filter(
    F.col("inventory_status") == "REORDER_REQUIRED"
).select(
    "part_number",
    "part_name",
    "engine_model",
    "warehouse_id",
    "stock_quantity",
    "allocated_quantity",
    "available_quantity",
    "reorder_level",
    "reorder_shortfall",
    "inventory_status",
    "event_timestamp"
).orderBy(
    F.desc("reorder_shortfall")
)

reorder_report.show(10, truncate=False)

write_csv(reorder_report, "reorder_alerts")


# REPORT 3: Business event analysis

event_report = events.groupBy(
    "event_type",
    "engine_model"
).agg(
    F.countDistinct("event_id").alias("total_events"),
    F.min("event_timestamp").alias("first_event"),
    F.max("event_timestamp").alias("latest_event")
).orderBy(
    F.desc("total_events")
)

event_report.show(truncate=False)

write_csv(event_report, "business_event_analysis")


# REPORT 4: Real-time pricing analysis

price_events = events.filter(
    F.col("event_type") == "PRICE_UPDATE"
)

price_report = price_events.groupBy(
    "engine_model",
    "part_category",
    "currency"
).agg(
    F.countDistinct("event_id").alias("price_updates"),
    F.round(
        F.avg("list_price"), 2
    ).alias("avg_list_price"),
    F.round(
        F.avg("selling_price"), 2
    ).alias("avg_selling_price"),
    F.round(
        F.avg("discount_percentage"), 2
    ).alias("avg_discount_percentage"),
    F.round(
        F.avg("gross_margin_percentage"), 2
    ).alias("avg_gross_margin_percentage")
)

price_report.show(10, truncate=False)

write_csv(price_report, "realtime_pricing_analysis")


# REPORT 5: Real-time sales order analysis

sales_events = events.filter(
    F.col("event_type") == "SALES_ORDER"
)

sales_report = sales_events.groupBy(
    "engine_model",
    "customer_region",
    "order_status",
    "currency"
).agg(
    F.countDistinct("order_id").alias("total_orders"),
    F.sum("quantity").alias("total_order_quantity"),
    F.round(
        F.sum(F.col("order_value").cast("decimal(18,2)")), 2
    ).alias("total_order_value"),
    F.round(
        F.sum(F.col("potential_gross_profit").cast("decimal(18,2)")), 2
    ).alias("potential_gross_profit")
)

sales_report.show(10, truncate=False)

write_csv(sales_report, "realtime_sales_orders")


latest_inventory.unpersist()

spark.stop()

print("======================================")
print("ALL 5 INVENTORY AND STREAMING REPORTS GENERATED")
print("======================================")

