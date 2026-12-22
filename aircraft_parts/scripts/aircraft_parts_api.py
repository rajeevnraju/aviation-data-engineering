from flask import Flask, jsonify
import json
import random
from pathlib import Path
from datetime import datetime, timezone

app = Flask(__name__)

random.seed(45)

base_dir = Path(__file__).resolve().parent.parent

with open(base_dir / "data/raw/parts_master.json") as f:
    parts = json.load(f)

warehouses = [
    "WH-US-001",
    "WH-CA-001",
    "WH-UK-001",
    "WH-DE-001",
    "WH-SG-001"
]

inventory = []

for i, part in enumerate(parts, start=1):

    stock = random.randint(0, 500)
    allocated = random.randint(0, stock)
    available = stock - allocated

    inventory.append({
        "event_id": f"INV-{i:06d}",
        "part_number": part["part_number"],
        "part_name": part["part_name"],
        "engine_model": part["engine_model"],
        "part_category": part["part_category"],
        "warehouse_id": random.choice(warehouses),
        "stock_quantity": stock,
        "allocated_quantity": allocated,
        "available_quantity": available,
        "reorder_level": random.randint(20, 100),
        "lead_time_days": part["lead_time_days"],
        "event_timestamp": datetime.now(
            timezone.utc
        ).isoformat(),
        "source_system": "REST_API"
    })

@app.route("/health")
def health():
    return jsonify({"status": "healthy"})

@app.route("/api/aircraft-parts/inventory")
def get_inventory():
    return jsonify(inventory)

@app.route("/api/aircraft-parts/inventory/<part_number>")
def get_part_inventory(part_number):

    records = [
        item for item in inventory
        if item["part_number"] == part_number
    ]

    if not records:
        return jsonify({"error": "Part not found"}), 404

    return jsonify(records)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5001)

