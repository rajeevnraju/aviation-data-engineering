import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("AircraftPartsSalesAnalytics") \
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

parts = read_mongodb("parts_master")
sales = read_mongodb("sales_orders")
pricing = read_mongodb("parts_pricing")

print("Parts master:", parts.count())
print("Sales orders:", sales.count())
print("Historical pricing:", pricing.count())


# 4. Filter completed sales orders

sales = sales.filter(
    (F.col("order_status") == "COMPLETED") &
    (F.col("quantity") > 0) &
    (F.col("selling_price") > 0) &
    (F.col("manufacturing_cost") > 0) &
    (F.col("list_price") > 0)
)


# 5. Join sales with parts master

master = parts.select(
    "part_number",
    "lead_time_days",
    "status"
)

sales = sales.join(
    master,
    on="part_number",
    how="inner"
)


# 6. Convert monetary columns to decimal

for field in [
    "list_price",
    "selling_price",
    "manufacturing_cost"
]:
    sales = sales.withColumn(
        field,
        F.col(field).cast("decimal(18,2)")
    )


# 7. Calculate sales metrics

sales = sales.withColumn(
    "revenue",
    F.round(
        F.col("quantity") * F.col("selling_price"), 2
    )
).withColumn(
    "total_cost",
    F.round(
        F.col("quantity") * F.col("manufacturing_cost"), 2
    )
).withColumn(
    "gross_profit",
    F.col("revenue") - F.col("total_cost")
).withColumn(
    "gross_margin_percentage",
    F.round(
        F.col("gross_profit") / F.col("revenue") * 100, 2
    )
).withColumn(
    "discount_percentage",
    F.round(
        (F.col("list_price") - F.col("selling_price")) /
        F.col("list_price") * 100, 2
    )
)

sales.cache()

print("Completed sales orders:", sales.count())


# 8. Reusable sales aggregation

def aggregate_sales(df, columns):

    return df.groupBy(*columns).agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("quantity").alias("units_sold"),
        F.round(F.sum("revenue"), 2).alias("total_revenue"),
        F.round(F.sum("total_cost"), 2).alias("total_cost"),
        F.round(F.sum("gross_profit"), 2).alias("gross_profit")
    ).withColumn(
        "gross_margin_percentage",
        F.round(
            F.col("gross_profit") /
            F.col("total_revenue") * 100, 2
        )
    ).orderBy(F.desc("total_revenue"))


# REPORT 1: Overall sales profitability

sales_summary = aggregate_sales(
    sales, ["currency"]
)

sales_summary.show(truncate=False)

write_csv(sales_summary, "sales_profitability")


# REPORT 2: Engine model performance

engine_report = aggregate_sales(
    sales, ["engine_model", "currency"]
)

engine_report.show(truncate=False)

write_csv(engine_report, "engine_model_performance")


# REPORT 3: Regional sales

regional_report = aggregate_sales(
    sales, ["customer_region", "currency"]
)

regional_report.show(truncate=False)

write_csv(regional_report, "regional_sales")


# REPORT 4: Customer sales

customer_report = aggregate_sales(
    sales, ["customer_id", "currency"]
)

customer_report.show(10, truncate=False)

write_csv(customer_report, "customer_sales")


# REPORT 5: Product category performance

category_report = aggregate_sales(
    sales, ["part_category", "currency"]
)

category_report.show(truncate=False)

write_csv(category_report, "part_category_performance")


# REPORT 6: Historical pricing analysis

pricing = pricing.filter(
    (F.col("list_price") > 0) &
    (F.col("selling_price") > 0)
)

pricing = pricing.withColumn(
    "discount_percentage",
    F.round(
        (F.col("list_price") - F.col("selling_price")) /
        F.col("list_price") * 100, 2
    )
)

pricing_report = pricing.groupBy(
    "part_number",
    "engine_model",
    "part_category",
    "currency"
).agg(
    F.count("*").alias("pricing_records"),
    F.round(F.avg("list_price"), 2).alias("avg_list_price"),
    F.round(F.avg("selling_price"), 2).alias("avg_selling_price"),
    F.round(F.min("selling_price"), 2).alias("min_selling_price"),
    F.round(F.max("selling_price"), 2).alias("max_selling_price"),
    F.round(
        F.avg("discount_percentage"), 2
    ).alias("avg_discount_percentage")
)

pricing_report.show(10, truncate=False)

write_csv(pricing_report, "part_pricing_analysis")


# REPORT 7: Detailed sales transactions

write_csv(sales, "sales_transaction_details")


sales.unpersist()

spark.stop()

print("======================================")
print("ALL 7 ANALYTICS REPORTS GENERATED")
print("======================================")

