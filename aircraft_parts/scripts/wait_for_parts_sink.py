import os
import json
import time

from uuid import uuid4
from confluent_kafka import Consumer, TopicPartition
from pymongo import MongoClient

topic = "aircraft-parts-processed"

consumer = Consumer({
    "bootstrap.servers": "kafka:29092",
    "group.id": f"parts-validation-{uuid4()}",
    "enable.auto.commit": False,
    "auto.offset.reset": "earliest"
})

mongo = MongoClient(os.environ["MONGO_URI"])
collection = mongo["aircraft_parts_db"]["business_events"]

event_ids = set()
positions = {}
end_offsets = {}
assignments = []

try:

    metadata = consumer.list_topics(topic, timeout=15)

    topic_metadata = metadata.topics[topic]

    if topic_metadata.error is not None:
        raise RuntimeError(str(topic_metadata.error))

    for partition in topic_metadata.partitions:

        tp = TopicPartition(topic, partition)

        low, high = consumer.get_watermark_offsets(
            tp, timeout=15
        )

        positions[partition] = low
        end_offsets[partition] = high

        assignments.append(
            TopicPartition(topic, partition, low)
        )

    consumer.assign(assignments)

    deadline = time.monotonic() + 120

    while any(
        positions[p] < end_offsets[p]
        for p in end_offsets
    ):

        if time.monotonic() > deadline:
            raise RuntimeError("Kafka validation timed out")

        message = consumer.poll(2)

        if message is None:
            continue

        if message.error():
            raise RuntimeError(str(message.error()))

        partition = message.partition()

        if message.offset() < end_offsets[partition]:

            event = json.loads(
                message.value().decode("utf-8")
            )

            event_ids.add(event["event_id"])

        positions[partition] = message.offset() + 1

    print("Unique processed Kafka events:", len(event_ids))

finally:

    consumer.close()


try:

    if not event_ids:
        raise RuntimeError("No processed Kafka events found")

    for attempt in range(1, 31):

        mongo_ids = set(
            collection.distinct("event_id")
        )

        missing = event_ids - mongo_ids

        print(
            f"Attempt {attempt}: "
            f"Missing MongoDB events: {len(missing)}"
        )

        if not missing:

            print("KAFKA TO MONGODB RECONCILIATION PASSED")

            break

        time.sleep(5)

    else:

        raise RuntimeError(
            "Kafka to MongoDB reconciliation failed"
        )

finally:

    mongo.close()

