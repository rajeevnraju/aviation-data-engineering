import os
import json
from pathlib import Path
from pymongo import MongoClient, UpdateOne
from datetime import datetime, timezone

mongo_uri = os.environ["MONGO_URI"]

client = MongoClient(mongo_uri)

db = client["aircraft_parts_db"]
collection = db["parts_master"]

collection.create_index(
    "part_number",
    unique=True
)

base_dir = Path(__file__).resolve().parent.parent

file_path = base_dir / "data/raw/parts_master.json"

with open(file_path) as f:
    records = json.load(f)

operations = []

for record in records:

    if not record.get("part_number"):
        raise ValueError("Missing part number")

    if record["manufacturing_cost"] <= 0:
        raise ValueError("Invalid manufacturing cost")

    if record["list_price"] <= 0:
        raise ValueError("Invalid list price")

    record["source_system"] = "JSON_MASTER"

    record["ingestion_timestamp"] = datetime.now(
        timezone.utc
    )

    operations.append(
        UpdateOne(
            {"part_number": record["part_number"]},
            {"$set": record},
            upsert=True
        )
    )

if operations:

    result = collection.bulk_write(operations)

    print("===== PARTS MASTER INGESTION =====")
    print("Source records:", len(records))
    print("Inserted:", result.upserted_count)
    print("Matched:", result.matched_count)
    print("Modified:", result.modified_count)

print("MongoDB total:", collection.count_documents({}))

client.close()

print("PARTS MASTER LOAD COMPLETED")

