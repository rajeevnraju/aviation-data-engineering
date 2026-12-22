import os
import requests

from pymongo import MongoClient, UpdateOne
from datetime import datetime, timezone

client = MongoClient(os.environ["MONGO_URI"])

db = client["aircraft_parts_db"]
collection = db["inventory"]

collection.create_index("event_id", unique=True)
collection.create_index("part_number")
collection.create_index("warehouse_id")
collection.create_index("event_timestamp")

api_url = os.environ["INVENTORY_API_URL"]

response = requests.get(api_url, timeout=30)
response.raise_for_status()

records = response.json()

valid_parts = set(
    db.parts_master.distinct("part_number")
)

operations = []

for record in records:

    if not record.get("event_id"):
        raise ValueError("Missing event ID")

    if record["part_number"] not in valid_parts:
        raise ValueError("Invalid part number")

    stock = record["stock_quantity"]
    allocated = record["allocated_quantity"]
    available = record["available_quantity"]

    if stock < 0 or allocated < 0 or available < 0:
        raise ValueError("Invalid inventory quantity")

    if allocated > stock:
        raise ValueError("Allocated quantity exceeds stock")

    if available != stock - allocated:
        raise ValueError("Inventory reconciliation failed")

    record["event_timestamp"] = datetime.fromisoformat(
        record["event_timestamp"]
    )

    record["ingestion_timestamp"] = datetime.now(
        timezone.utc
    )

    record["source_system"] = "REST_API"

    record["inventory_status"] = (
        "REORDER_REQUIRED"
        if available < record["reorder_level"]
        else "SUFFICIENT_STOCK"
    )

    operations.append(
        UpdateOne(
            {"event_id": record["event_id"]},
            {"$set": record},
            upsert=True
        )
    )

if operations:

    result = collection.bulk_write(operations)

    print("===== INVENTORY INGESTION =====")
    print("Source records:", len(records))
    print("Inserted:", result.upserted_count)
    print("Matched:", result.matched_count)
    print("Modified:", result.modified_count)

print("MongoDB total:", collection.count_documents({}))

client.close()

print("INVENTORY LOAD COMPLETED")

