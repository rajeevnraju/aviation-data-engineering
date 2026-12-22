import json
import random
from datetime import datetime, timezone
from pathlib import Path

airlines = [
    ("AC", "Air Canada"),
    ("WS", "WestJet"),
    ("PD", "Porter Airlines")
]

airports = ["YYZ", "YVR", "YUL", "YYC", "YOW", "YEG"]

aircraft = {
    "Boeing 787": 250,
    "Boeing 737": 180,
    "Airbus A320": 150,
    "Embraer E195": 132
}

records = []

random.seed(42)

for i in range(1000):

    code, airline = random.choice(airlines)

    origin, destination = random.sample(airports, 2)

    aircraft_type = random.choice(list(aircraft))

    total_seats = aircraft[aircraft_type]

    available_seats = random.randint(0, total_seats)

    record = {
        "event_id": f"BATCH-{i+1:06d}",
        "flight_id": f"{code}{random.randint(100,999)}",
        "airline": airline,
        "origin": origin,
        "destination": destination,
        "aircraft_type": aircraft_type,
        "ticket_price": round(random.uniform(150,1500), 2),
        "currency": "CAD",
        "available_seats": available_seats,
        "total_seats": total_seats,
        "booking_class": random.choice(
            ["Economy", "Business"]
        ),
        "event_timestamp": datetime.now(
            timezone.utc
        ).isoformat()
    }

    records.append(record)

output = Path("/app/data/raw/flight_pricing.json")

output.parent.mkdir(parents=True, exist_ok=True)

with output.open("w") as file:
    json.dump(records, file, indent=4)

print(f"Successfully generated {len(records)} records")
print(f"File created: {output}")
