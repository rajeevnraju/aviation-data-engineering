import os
import json
from pathlib import Path
from pymongo import MongoClient, UpdateOne
from datetime import datetime, timezone

client = MongoClient(os.environ["MONGO_URI"])

db = client["aircraft_parts_db"]
collection = db["parts_pricing"]

collection.create_index("event_id", unique=True)
collection.create_index("part_number")
collection.create_index("event_timestamp")

base_dir = Path(__file__).resolve().parent.parent

with open(base_dir / "data/raw/parts_pricing.json") as f:
    records = json.load(f)

valid_parts = set(
    db.parts_master.distinct("part_number")
)

operations = []

for record in records:

    if not record.get("event_id"):
        raise ValueError("Missing event ID")

    if record["part_number"] not in valid_parts:
        raise ValueError("Invalid part number")

    if record["list_price"] <= 0:
        raise ValueError("Invalid list price")

    if record["selling_price"] <= 0:
        raise ValueError("Invalid selling price")

    if record["manufacturing_cost"] <= 0:
        raise ValueError("Invalid manufacturing cost")

    record["event_timestamp"] = datetime.fromisoformat(
        record["event_timestamp"]
    )

    record["ingestion_timestamp"] = datetime.now(
        timezone.utc
    )

    record["source_system"] = "JSON_BATCH"

    operations.append(
        UpdateOne(
            {"event_id": record["event_id"]},
            {"$set": record},
            upsert=True
        )
    )

if operations:
    result = collection.bulk_write(operations)

    print("===== PARTS PRICING INGESTION =====")
    print("Source records:", len(records))
    print("Inserted:", result.upserted_count)
    print("Matched:", result.matched_count)
    print("Modified:", result.modified_count)

print("MongoDB total:", collection.count_documents({}))

client.close()

print("PARTS PRICING LOAD COMPLETED")
