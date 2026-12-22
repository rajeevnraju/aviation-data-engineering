import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("AircraftPartsDemandForecasting") \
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

sales = read_mongodb("sales_orders")
parts = read_mongodb("parts_master")

print("Total sales orders:", sales.count())
print("Total aircraft parts:", parts.count())


# 4. Filter completed sales orders

sales = sales.filter(
    (F.col("order_status") == "COMPLETED") &
    (F.col("quantity") > 0) &
    F.col("order_timestamp").isNotNull()
)


# 5. Define forecasting period

current_month = F.trunc(F.current_date(), "month")

start_month = F.add_months(current_month, -11)

end_month = F.add_months(current_month, -1)


# 6. Extract historical monthly demand

sales = sales.withColumn(
    "demand_month",
    F.trunc(F.to_date("order_timestamp"), "month")
).filter(
    F.col("demand_month").between(
        start_month,
        end_month
    )
)

monthly_sales = sales.groupBy(
    "part_number",
    "demand_month"
).agg(
    F.sum("quantity").alias("monthly_demand"),
    F.countDistinct("order_id").alias("total_orders")
)


# 7. Generate a complete monthly calendar

calendar = spark.range(1).select(
    F.explode(
        F.sequence(
            start_month,
            end_month,
            F.expr("interval 1 month")
        )
    ).alias("demand_month")
)


# 8. Generate all part-month combinations

master = parts.select(
    "part_number",
    "part_name",
    "engine_model",
    "part_category",
    "lead_time_days"
).dropDuplicates(["part_number"])

part_calendar = master.crossJoin(calendar)


# 9. Join monthly demand with calendar

demand = part_calendar.join(
    monthly_sales,
    ["part_number", "demand_month"],
    "left"
).fillna({
    "monthly_demand": 0,
    "total_orders": 0
})


# 10. Define PySpark window functions

monthly_window = Window.partitionBy(
    "part_number"
).orderBy(
    "demand_month"
)

rolling_window = monthly_window.rowsBetween(-2, 0)

previous_three_window = monthly_window.rowsBetween(-3, -1)


# 11. Calculate previous month demand

demand = demand.withColumn(
    "previous_month_demand",
    F.lag("monthly_demand", 1).over(monthly_window)
)


# 12. Calculate month-over-month growth

demand = demand.withColumn(
    "mom_growth_percentage",
    F.when(
        F.col("previous_month_demand") > 0,
        F.round(
            (
                F.col("monthly_demand") -
                F.col("previous_month_demand")
            ) / F.col("previous_month_demand") * 100,
            2
        )
    )
)


# 13. Calculate three-month moving average

demand = demand.withColumn(
    "three_month_moving_average",
    F.when(
        F.count("monthly_demand").over(rolling_window) == 3,
        F.round(
            F.avg("monthly_demand").over(rolling_window),
            2
        )
    )
)


# 14. Calculate historical baseline predictions

demand = demand.withColumn(
    "baseline_prediction",
    F.when(
        F.count("monthly_demand").over(
            previous_three_window
        ) == 3,
        F.round(
            F.avg("monthly_demand").over(
                previous_three_window
            ),
            2
        )
    )
)

demand.cache()


# REPORT 1: Monthly demand history

write_csv(
    demand.orderBy("part_number", "demand_month"),
    "monthly_demand"
)


# REPORT 2: Forecast for current month
# Based on the latest three completed months

forecast = demand.filter(
    F.col("demand_month") == end_month
).select(
    "part_number",
    "part_name",
    "engine_model",
    "part_category",
    "lead_time_days",
    F.col("monthly_demand").alias("last_month_demand"),
    "three_month_moving_average",
    F.add_months(
        F.col("demand_month"), 1
    ).alias("forecast_month"),
    F.round(
        F.col("three_month_moving_average"), 0
    ).cast("long").alias("forecast_quantity")
).withColumn(
    "forecast_method",
    F.lit("SMA_3_MONTH")
)

forecast.show(10, truncate=False)

write_csv(forecast, "parts_demand_forecast")


# REPORT 3: Engine model monthly demand

engine_demand = demand.groupBy(
    "engine_model",
    "demand_month"
).agg(
    F.sum("monthly_demand").alias("total_demand"),
    F.sum("total_orders").alias("total_orders")
).orderBy(
    "engine_model",
    "demand_month"
)

write_csv(engine_demand, "engine_monthly_demand")


# REPORT 4: Engine model demand forecast

engine_forecast = forecast.groupBy(
    "engine_model",
    "forecast_month"
).agg(
    F.sum("forecast_quantity").alias("forecast_quantity"),
    F.sum("last_month_demand").alias("last_month_demand"),
    F.countDistinct("part_number").alias("total_parts")
)

engine_forecast.show(truncate=False)

write_csv(engine_forecast, "engine_demand_forecast")


# REPORT 5: Forecast accuracy evaluation

evaluation = demand.filter(
    F.col("baseline_prediction").isNotNull()
).withColumn(
    "absolute_error",
    F.abs(
        F.col("monthly_demand") -
        F.col("baseline_prediction")
    )
).groupBy(
    "engine_model"
).agg(
    F.count("*").alias("evaluated_records"),
    F.round(
        F.avg("absolute_error"), 2
    ).alias("mean_absolute_error"),
    F.sum("absolute_error").alias("total_absolute_error"),
    F.sum("monthly_demand").alias("actual_demand")
).withColumn(
    "wape_percentage",
    F.when(
        F.col("actual_demand") > 0,
        F.round(
            F.col("total_absolute_error") /
            F.col("actual_demand") * 100,
            2
        )
    )
)

evaluation.show(truncate=False)

write_csv(evaluation, "forecast_accuracy")


demand.unpersist()

spark.stop()

print("======================================")
print("ALL 5 FORECASTING REPORTS GENERATED")
print("======================================")

