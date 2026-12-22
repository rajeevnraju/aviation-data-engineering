import os
import json
import time
import uuid
import random
import logging

from datetime import datetime, timezone
from confluent_kafka import Producer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

KAFKA_SERVER = os.getenv(
    "KAFKA_SERVER", "kafka:29092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC", "aviation-pricing-raw"
)

EVENT_INTERVAL = float(
    os.getenv("EVENT_INTERVAL", "1")
)

producer = Producer({
    "bootstrap.servers": KAFKA_SERVER,
    "client.id": "aviation-pricing-producer",
    "enable.idempotence": True,
    "acks": "all",
    "compression.type": "snappy"
})

flights = [
    ("AC101", "Air Canada", "YYZ", "YVR", "Boeing 787", 250),
    ("AC102", "Air Canada", "YYZ", "YUL", "Airbus A320", 150),
    ("WS201", "WestJet", "YYZ", "YYC", "Boeing 737", 180),
    ("WS202", "WestJet", "YYC", "YVR", "Boeing 737", 180),
    ("PD301", "Porter", "YUL", "YVR", "Embraer E195", 132),
    ("AC103", "Air Canada", "YYZ", "LHR", "Boeing 777", 350)
]

def generate_event():

    flight = random.choice(flights)

    return {
        "event_id": "RT-" + str(uuid.uuid4()),
        "flight_id": flight[0],
        "airline": flight[1],
        "origin": flight[2],
        "destination": flight[3],
        "aircraft_type": flight[4],
        "ticket_price": round(
            random.uniform(150, 1500), 2
        ),
        "currency": "CAD",
        "available_seats": random.randint(0, flight[5]),
        "total_seats": flight[5],
        "booking_class": random.choice([
            "Economy",
            "Business",
            "Premium Economy"
        ]),
        "event_timestamp": datetime.now(
            timezone.utc
        ).isoformat()
    }

def delivery_report(error, message):

    if error is not None:
        logging.error(
            "Message delivery failed: %s", error
        )
    else:
        logging.info(
            "Delivered | Topic: %s | Partition: %s | Offset: %s",
            message.topic(),
            message.partition(),
            message.offset()
        )

logging.info("Starting aviation Kafka producer")
logging.info("Kafka server: %s", KAFKA_SERVER)
logging.info("Kafka topic: %s", KAFKA_TOPIC)

try:

    while True:

        event = generate_event()

        producer.produce(
            topic=KAFKA_TOPIC,
            key=event["flight_id"].encode("utf-8"),
            value=json.dumps(event).encode("utf-8"),
            callback=delivery_report
        )

        producer.poll(0)

        logging.info(
            "Generated | Flight: %s | Price: %s CAD | Available seats: %s",
            event["flight_id"],
            event["ticket_price"],
            event["available_seats"]
        )

        time.sleep(EVENT_INTERVAL)

except KeyboardInterrupt:

    logging.info("Stopping Kafka producer")

finally:

    remaining = producer.flush(10)

    if remaining:
        logging.warning(
            "Undelivered messages: %s", remaining
        )

    logging.info("Kafka producer stopped")

