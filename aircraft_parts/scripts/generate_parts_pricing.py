import json
import random
from pathlib import Path
from datetime import datetime, timedelta, timezone

random.seed(43)

base_dir = Path(__file__).resolve().parent.parent

with open(base_dir / "data/raw/parts_master.json") as f:
    parts = json.load(f)

regions = [
    "North America",
    "Europe",
    "Asia Pacific",
    "Middle East",
    "Latin America"
]

pricing_records = []

for i in range(1, 5001):

    part = random.choice(parts)

    list_price = part["list_price"]
    discount = random.uniform(0, 0.20)
    selling_price = round(list_price * (1 - discount), 2)

    event_date = datetime.now(timezone.utc) - timedelta(
        days=random.randint(0, 365)
    )

    pricing_records.append({
        "event_id": f"PRICE-{i:06d}",
        "event_type": "HISTORICAL_PRICING",
        "part_number": part["part_number"],
        "part_name": part["part_name"],
        "engine_model": part["engine_model"],
        "part_category": part["part_category"],
        "list_price": list_price,
        "selling_price": selling_price,
        "manufacturing_cost": part["manufacturing_cost"],
        "currency": part["currency"],
        "customer_region": random.choice(regions),
        "event_timestamp": event_date.isoformat(),
        "source_system": "JSON_BATCH"
    })

output = base_dir / "data/raw/parts_pricing.json"

with open(output, "w") as f:
    json.dump(pricing_records, f, indent=4)

print(f"Total pricing records generated: {len(pricing_records)}")
print(f"Output file: {output}")

