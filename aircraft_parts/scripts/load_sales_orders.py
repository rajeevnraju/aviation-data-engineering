import os
import psycopg

from psycopg.rows import dict_row
from pymongo import MongoClient, UpdateOne
from datetime import datetime, timezone

client = MongoClient(os.environ["MONGO_URI"])

db = client["aircraft_parts_db"]
collection = db["sales_orders"]

collection.create_index("order_id", unique=True)
collection.create_index("part_number")
collection.create_index("customer_id")
collection.create_index("order_timestamp")

valid_parts = set(
    db.parts_master.distinct("part_number")
)

with psycopg.connect(
    os.environ["POSTGRES_URI"],
    row_factory=dict_row
) as conn:

    with conn.cursor() as cursor:

        cursor.execute("""
            SELECT *
            FROM aircraft_parts_sales
            ORDER BY order_id
        """)

        records = cursor.fetchall()

operations = []

for record in records:

    if not record.get("order_id"):
        raise ValueError("Missing order ID")

    if record["part_number"] not in valid_parts:
        raise ValueError("Invalid part number")

    if record["quantity"] <= 0:
        raise ValueError("Invalid order quantity")

    for field in [
        "list_price",
        "selling_price",
        "manufacturing_cost"
    ]:
        if record[field] is None or record[field] <= 0:
            raise ValueError(f"Invalid {field}")

        record[field] = float(record[field])

    if record["order_status"] not in [
        "COMPLETED", "PENDING", "CANCELLED"
    ]:
        raise ValueError("Invalid order status")

    record["source_system"] = "POSTGRES_BATCH"

    record["ingestion_timestamp"] = datetime.now(
        timezone.utc
    )

    operations.append(
        UpdateOne(
            {"order_id": record["order_id"]},
            {"$set": record},
            upsert=True
        )
    )

if operations:

    result = collection.bulk_write(operations)

    print("===== SALES ORDERS INGESTION =====")
    print("Source records:", len(records))
    print("Inserted:", result.upserted_count)
    print("Matched:", result.matched_count)
    print("Modified:", result.modified_count)

print("MongoDB total:", collection.count_documents({}))

client.close()

print("SALES ORDERS LOAD COMPLETED")
