import os
import logging
import psycopg

from psycopg.rows import dict_row
from pymongo import MongoClient, UpdateOne

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

POSTGRES_URI = os.environ["POSTGRES_URI"]
MONGO_URI = os.environ["MONGO_URI"]

# Extract data from PostgreSQL

logging.info("Connecting to PostgreSQL")

with psycopg.connect(
    POSTGRES_URI,
    connect_timeout=10,
    row_factory=dict_row
) as conn:

    with conn.cursor() as cursor:
        cursor.execute("""
            SELECT *
            FROM flight_pricing
            ORDER BY event_id
        """)
        records = cursor.fetchall()

logging.info("Extracted records: %s", len(records))

# Validate and transform records

valid_records = []
rejected_records = 0

for record in records:
    try:
        if not record["event_id"]:
            raise ValueError("Missing event ID")

        record["ticket_price"] = float(
            record["ticket_price"]
        )

        if record["ticket_price"] <= 0:
            raise ValueError("Invalid ticket price")

        if record["origin"] == record["destination"]:
            raise ValueError("Invalid route")

        total = record["total_seats"]
        available = record["available_seats"]

        if total <= 0 or not 0 <= available <= total:
            raise ValueError("Invalid seat capacity")

        record["occupied_seats"] = total - available

        record["occupancy_percentage"] = round(
            ((total - available) / total) * 100, 2
        )

        record["source_system"] = "POSTGRES_BATCH"

        valid_records.append(record)

    except (ValueError, KeyError, TypeError) as error:
        rejected_records += 1
        logging.warning("Rejected record: %s", error)

logging.info("Valid records: %s", len(valid_records))
logging.info("Rejected records: %s", rejected_records)

# Load data into MongoDB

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

logging.info("PostgreSQL ETL pipeline completed successfully")
