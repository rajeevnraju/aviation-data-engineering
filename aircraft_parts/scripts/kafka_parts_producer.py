import json
import random
import time
import os
import uuid

from pathlib import Path
from datetime import datetime, timezone
from confluent_kafka import Producer

base_dir = Path(__file__).resolve().parent.parent

with open(base_dir / "data/raw/parts_master.json") as f:
    parts = json.load(f)

producer = Producer({
    "bootstrap.servers": "kafka:29092",
    "client.id": "aircraft-parts-producer",
    "enable.idempotence": True,
    "acks": "all",
    "compression.type": "snappy"
})

topic = "aircraft-parts-raw"

regions = [
    "North America",
    "Europe",
    "Asia Pacific",
    "Middle East",
    "Latin America",
"Africa"
]

warehouses = [
    "WH-US-001",
    "WH-CA-001",
    "WH-UK-001",
    "WH-DE-001",
    "WH-SG-001",
"WH-AF-001"
]

event_types = [
    "PRICE_UPDATE",
    "SALES_ORDER",
    "INVENTORY_UPDATE"
]

total_events = int(os.getenv("TOTAL_EVENTS", "100"))
interval = float(os.getenv("EVENT_INTERVAL", "1"))

stats = {"success": 0, "failed": 0}

def delivery_report(err, msg):

    if err is not None:
        stats["failed"] += 1
        print("Delivery failed:", err)

    else:
        stats["success"] += 1
        print(
            f"Delivered | "
            f"Partition: {msg.partition()} | "
            f"Offset: {msg.offset()}"
        )

def generate_event():

    part = random.choice(parts)
    event_type = random.choice(event_types)

    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "part_number": part["part_number"],
        "part_name": part["part_name"],
        "engine_model": part["engine_model"],
        "part_category": part["part_category"],
        "manufacturing_cost": part["manufacturing_cost"],
        "list_price": part["list_price"],
        "currency": part["currency"],
        "event_timestamp": datetime.now(
            timezone.utc
        ).isoformat(),
        "source_system": "KAFKA_STREAM"
    }

    if event_type == "PRICE_UPDATE":

        event["selling_price"] = round(
            part["list_price"] *
            random.uniform(0.80, 1.0), 2
        )

        event["customer_region"] = random.choice(regions)

    elif event_type == "SALES_ORDER":

        event["order_id"] = "RT-" + str(uuid.uuid4())
        event["customer_id"] = (
            f"CUST-{random.randint(1, 200):04d}"
        )
        event["customer_region"] = random.choice(regions)
        event["quantity"] = random.randint(1, 50)
        event["selling_price"] = round(
            part["list_price"] *
            random.uniform(0.80, 1.0), 2
        )
        event["order_status"] = "PENDING"

    elif event_type == "INVENTORY_UPDATE":

        stock = random.randint(0, 500)
        allocated = random.randint(0, stock)

        event["warehouse_id"] = random.choice(warehouses)
        event["stock_quantity"] = stock
        event["allocated_quantity"] = allocated
        event["available_quantity"] = stock - allocated
        event["reorder_level"] = random.randint(20, 100)

    return event

print("AIRCRAFT PARTS KAFKA PRODUCER STARTED")

try:

    for i in range(total_events):

        event = generate_event()

        producer.produce(
            topic=topic,
            key=event["part_number"],
            value=json.dumps(event),
            callback=delivery_report
        )

        producer.poll(0)

        print(
            f"Event {i + 1}: "
            f"{event['event_type']} | "
            f"{event['part_number']}"
        )

        time.sleep(interval)

except KeyboardInterrupt:

    print("Producer stopped by user")

finally:

    remaining = producer.flush(30)

    print("Successfully delivered:", stats["success"])
    print("Failed:", stats["failed"])
    print("Undelivered:", remaining)

    if remaining or stats["failed"]:
        raise SystemExit(1)

    print("PRODUCER COMPLETED")

