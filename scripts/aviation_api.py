from flask import Flask, jsonify
from datetime import datetime, timezone
import random

app = Flask(__name__)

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

def generate_records():

    rng = random.Random(100)
    records = []

    for i in range(500):

        code, airline = rng.choice(airlines)

        origin, destination = rng.sample(airports, 2)

        aircraft_type = rng.choice(list(aircraft))

        total_seats = aircraft[aircraft_type]

        record = {
            "event_id": f"API-{i+1:06d}",
            "flight_id": f"{code}{rng.randint(100,999)}",
            "airline": airline,
            "origin": origin,
            "destination": destination,
            "aircraft_type": aircraft_type,
            "ticket_price": round(rng.uniform(150,1500), 2),
            "currency": "CAD",
            "available_seats": rng.randint(0,total_seats),
            "total_seats": total_seats,
            "booking_class": rng.choice(
                ["Economy", "Business"]
            ),
            "event_timestamp": datetime.now(
                timezone.utc
            ).isoformat()
        }

        records.append(record)

    return records

# Generate data when the API starts
flight_records = generate_records()

@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "healthy"})

@app.route("/api/flight-pricing", methods=["GET"])
def flight_pricing():
    return jsonify({
        "status": "success",
        "total_records": len(flight_records),
        "data": flight_records
    })

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
