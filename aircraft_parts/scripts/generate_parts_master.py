import json
import random
from pathlib import Path

random.seed(42)

engine_models = [
    "GE90", "GEnx", "GE9X", "CF6", "CF34"
]

part_categories = {
    "Turbine": "Turbine Blade",
    "Fan": "Fan Blade",
    "Compressor": "Compressor Disk",
    "Fuel System": "Fuel Nozzle",
    "Combustion": "Combustion Chamber",
    "Shaft": "Engine Shaft",
    "Bearing": "Engine Bearing"
}

parts = []

for i in range(1, 1001):

    engine = random.choice(engine_models)
    category = random.choice(list(part_categories))

    cost = round(random.uniform(500, 50000), 2)
    list_price = round(cost * random.uniform(1.3, 2.0), 2)

    parts.append({
        "part_number": f"{engine.upper()}-P-{i:06d}",
        "part_name": part_categories[category],
        "engine_model": engine,
        "part_category": category,
        "manufacturing_cost": cost,
        "list_price": list_price,
        "currency": "USD",
        "lead_time_days": random.randint(15, 180),
        "status": "ACTIVE"
    })

output = Path(__file__).resolve().parent.parent / "data/raw/parts_master.json"

output.parent.mkdir(parents=True, exist_ok=True)

with open(output, "w") as f:
    json.dump(parts, f, indent=4)

print(f"Total parts generated: {len(parts)}")
print(f"Output file: {output}")

