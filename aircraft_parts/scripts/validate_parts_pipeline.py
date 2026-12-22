import os
import csv
import json
import requests
import psycopg

from pathlib import Path
from decimal import Decimal
from datetime import datetime, timezone
from pymongo import MongoClient

mongo = MongoClient(os.environ["MONGO_URI"])

db = mongo["aircraft_parts_db"]

base = Path("/app/aircraft_parts/data")
analytics = base / "processed/analytics"
output = base / "processed/data_quality"

results = []


# 1. Reusable validation function

def check(name, actual, expected):

    status = "PASS" if actual == expected else "FAIL"

    results.append({
        "validation": name,
        "actual": actual,
        "expected": expected,
        "status": status
    })

    print(
        f"[{status}] {name} | "
        f"Actual: {actual} | Expected: {expected}"
    )


# 2. JSON source-to-target reconciliation

with open(base / "raw/parts_master.json") as f:
    source_parts = json.load(f)

with open(base / "raw/parts_pricing.json") as f:
    source_pricing = json.load(f)

check(
    "Parts master reconciliation",
    db.parts_master.count_documents({}),
    len(source_parts)
)

check(
    "Historical pricing reconciliation",
    db.parts_pricing.count_documents({}),
    len(source_pricing)
)


# 3. PostgreSQL source-to-target reconciliation

with psycopg.connect(os.environ["POSTGRES_URI"]) as conn:

    with conn.cursor() as cur:

        cur.execute(
            "SELECT COUNT(*) FROM aircraft_parts_sales"
        )

        postgres_count = cur.fetchone()[0]

        cur.execute("""
            SELECT
                COALESCE(SUM(quantity * selling_price), 0),
                COALESCE(SUM(quantity * manufacturing_cost), 0)
            FROM aircraft_parts_sales
            WHERE order_status = 'COMPLETED'
        """)

        source_revenue, source_cost = cur.fetchone()

check(
    "PostgreSQL sales reconciliation",
    db.sales_orders.count_documents({}),
    postgres_count
)


# 4. REST API reconciliation

response = requests.get(
    os.environ["INVENTORY_API_URL"],
    timeout=30
)

response.raise_for_status()

api_data = response.json()

check(
    "REST API inventory reconciliation",
    db.inventory.count_documents({}),
    len(api_data)
)


# 5. Collection counts

collections = {
    "parts_master": "part_number",
    "parts_pricing": "event_id",
    "sales_orders": "order_id",
    "inventory": "event_id",
    "business_events": "event_id"
}

total_records = 0

for collection in collections:

    count = db[collection].count_documents({})

    total_records += count

    print(f"{collection}: {count}")

    check(
        f"{collection} is populated",
        count > 0,
        True
    )

print("Total MongoDB documents:", total_records)


# 6. Duplicate and mandatory key validation

for collection, key in collections.items():

    duplicates = list(db[collection].aggregate([
        {
            "$group": {
                "_id": f"${key}",
                "count": {"$sum": 1}
            }
        },
        {
            "$match": {
                "count": {"$gt": 1}
            }
        }
    ]))

    check(
        f"{collection} duplicate keys",
        len(duplicates),
        0
    )

    missing = db[collection].count_documents({
        "$or": [
            {key: None},
            {key: ""}
        ]
    })

    check(
        f"{collection} missing mandatory keys",
        missing,
        0
    )


# 7. Referential integrity validation

master_parts = set(
    db.parts_master.distinct("part_number")
)

for collection in [
    "parts_pricing",
    "sales_orders",
    "inventory",
    "business_events"
]:

    invalid = db[collection].count_documents({
        "part_number": {
            "$nin": list(master_parts)
        }
    })

    check(
        f"{collection} invalid part references",
        invalid,
        0
    )


# 8. Price and cost validation

for collection in [
    "parts_master",
    "parts_pricing",
    "sales_orders",
    "business_events"
]:

    invalid = db[collection].count_documents({
        "$or": [
            {"list_price": {"$lte": 0}},
            {"list_price": None},
            {"manufacturing_cost": {"$lte": 0}},
            {"manufacturing_cost": None}
        ]
    })

    check(
        f"{collection} invalid prices or costs",
        invalid,
        0
    )


# 9. Sales quantity validation

check(
    "Invalid sales quantities",
    db.sales_orders.count_documents({
        "$or": [
            {"quantity": {"$lte": 0}},
            {"quantity": None}
        ]
    }),
    0
)


# 10. Inventory business rule validation

def validate_inventory(collection, query):

    invalid = 0

    for record in db[collection].find(query):

        stock = record.get("stock_quantity")
        allocated = record.get("allocated_quantity")
        available = record.get("available_quantity")
        reorder = record.get("reorder_level")

        if any(
            value is None
            for value in [stock, allocated, available, reorder]
        ):
            invalid += 1
            continue

        if (
            stock < 0
            or allocated < 0
            or allocated > stock
            or available != stock - allocated
            or reorder < 0
        ):
            invalid += 1

    return invalid


check(
    "Batch inventory reconciliation",
    validate_inventory("inventory", {}),
    0
)

check(
    "Kafka inventory reconciliation",
    validate_inventory(
        "business_events",
        {"event_type": "INVENTORY_UPDATE"}
    ),
    0
)


# 11. Financial reconciliation

mongo_revenue = Decimal("0.00")
mongo_cost = Decimal("0.00")

for order in db.sales_orders.find({
    "order_status": "COMPLETED"
}):

    quantity = Decimal(str(order["quantity"]))

    selling_price = Decimal(
        str(order["selling_price"])
    )

    manufacturing_cost = Decimal(
        str(order["manufacturing_cost"])
    )

    mongo_revenue += quantity * selling_price

    mongo_cost += quantity * manufacturing_cost

check(
    "PostgreSQL to MongoDB revenue difference",
    str((source_revenue - mongo_revenue).quantize(
        Decimal("0.01")
    )),
    "0.00"
)

check(
    "PostgreSQL to MongoDB cost difference",
    str((source_cost - mongo_cost).quantize(
        Decimal("0.01")
    )),
    "0.00"
)


# 12. Validate expected analytical reports

expected_reports = [
    "sales_profitability",
    "engine_model_performance",
    "regional_sales",
    "customer_sales",
    "part_category_performance",
    "part_pricing_analysis",
    "sales_transaction_details",
    "inventory_analysis",
    "reorder_alerts",
    "business_event_analysis",
    "realtime_pricing_analysis",
    "realtime_sales_orders",
    "monthly_demand",
    "parts_demand_forecast",
    "engine_monthly_demand",
    "engine_demand_forecast",
    "forecast_accuracy"
]

for report in expected_reports:

    files = list(
        (analytics / report).glob("part-*.csv")
    )

    check(
        f"CSV report exists: {report}",
        len(files) > 0,
        True
    )


# 13. MongoDB to CSV financial reconciliation

csv_revenue = Decimal("0.00")
csv_cost = Decimal("0.00")

for file in (
    analytics / "sales_profitability"
).glob("part-*.csv"):

    with open(file) as f:

        for row in csv.DictReader(f):

            csv_revenue += Decimal(
                row["total_revenue"]
            )

            csv_cost += Decimal(
                row["total_cost"]
            )

check(
    "MongoDB to CSV revenue difference",
    str((mongo_revenue - csv_revenue).quantize(
        Decimal("0.01")
    )),
    "0.00"
)

check(
    "MongoDB to CSV cost difference",
    str((mongo_cost - csv_cost).quantize(
        Decimal("0.01")
    )),
    "0.00"
)


# 14. Generate data quality summary

passed = sum(
    r["status"] == "PASS" for r in results
)

failed = sum(
    r["status"] == "FAIL" for r in results
)

summary = {
    "validation_timestamp": datetime.now(
        timezone.utc
    ).isoformat(),
    "total_mongodb_documents": total_records,
    "total_checks": len(results),
    "passed_checks": passed,
    "failed_checks": failed,
    "quality_score": round(
        passed / len(results) * 100, 2
    ),
    "pipeline_status": (
        "PASS" if failed == 0 else "FAIL"
    )
}

output.mkdir(parents=True, exist_ok=True)

with open(output / "validation_results.csv", "w") as f:

    writer = csv.DictWriter(
        f,
        fieldnames=[
            "validation",
            "actual",
            "expected",
            "status"
        ]
    )

    writer.writeheader()
    writer.writerows(results)

with open(output / "validation_summary.json", "w") as f:

    json.dump(summary, f, indent=4)

print("\n================================")
print("DATA QUALITY SUMMARY")
print("================================")

print(json.dumps(summary, indent=4))

mongo.close()

if failed > 0:
    raise SystemExit(1)

print("DATA QUALITY VALIDATION COMPLETED")

