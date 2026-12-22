import os
import logging
import requests

from datetime import datetime
from pymongo import MongoClient, UpdateOne

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

API_URL = os.environ["API_URL"]
MONGO_URI = os.environ["MONGO_URI"]

# 1. Extract data from REST API

logging.info("Connecting to Aviation REST API")

response = requests.get(API_URL, timeout=30)

response.raise_for_status()

payload = response.json()

if payload["status"] != "success":
    raise ValueError("API returned unsuccessful status")

records = payload["data"]

if len(records) != payload["total_records"]:
    raise ValueError("API record count mismatch")

logging.info("HTTP status code: %s", response.status_code)
logging.info("Extracted records: %s", len(records))

# 2. Validate and transform records

valid_records = []
rejected_records = 0

for record in records:

    try:

        if not record["event_id"]:
            raise ValueError("Missing event ID")

        if record["ticket_price"] <= 0:
            raise ValueError("Invalid ticket price")

        if record["origin"] == record["destination"]:
            raise ValueError("Invalid route")

        total = record["total_seats"]
        available = record["available_seats"]

        if total <= 0 or not 0 <= available <= total:
            raise ValueError("Invalid seat capacity")

        record["event_timestamp"] = datetime.fromisoformat(
            record["event_timestamp"]
        )

        record["occupied_seats"] = total - available

        record["occupancy_percentage"] = round(
            ((total - available) / total) * 100,
            2
        )

        record["source_system"] = "REST_API"

        valid_records.append(record)

    except (ValueError, KeyError, TypeError) as error:

        rejected_records += 1
        logging.warning("Rejected record: %s", error)

logging.info("Valid records: %s", len(valid_records))
logging.info("Rejected records: %s", rejected_records)

# 3. Load data into MongoDB

with MongoClient(
    MONGO_URI,
    serverSelectionTimeoutMS=5000
) as client:

    client.admin.command("ping")

    logging.info("MongoDB connection successful")

    collection = client["aviation_db"]["flight_pricing"]

    collection.create_index(
        "event_id",
        unique=True,
        sparse=True
    )

    operations = [
        UpdateOne(
            {"event_id": record["event_id"]},
            {"$set": record},
            upsert=True
        )
        for record in valid_records
    ]

    if operations:

        result = collection.bulk_write(
            operations,
            ordered=False
        )

        logging.info("Inserted records: %s", result.upserted_count)
        logging.info("Matched records: %s", result.matched_count)
        logging.info("Updated records: %s", result.modified_count)

    logging.info(
        "Total MongoDB documents: %s",
        collection.count_documents({})
    )

logging.info("REST API ETL pipeline completed successfully")
