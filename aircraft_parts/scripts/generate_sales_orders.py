import json
import random
import csv
from pathlib import Path
from datetime import datetime, timedelta, timezone

random.seed(44)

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

output = base_dir / "data/raw/sales_orders.csv"

with open(output, "w", newline="") as f:

    writer = csv.writer(f)

    writer.writerow([
        "order_id",
        "part_number",
        "part_name",
        "engine_model",
        "part_category",
        "customer_id",
        "customer_region",
        "quantity",
        "list_price",
        "selling_price",
        "manufacturing_cost",
        "currency",
        "order_timestamp",
        "order_status"
    ])

    for i in range(1, 10001):

        part = random.choice(parts)

        quantity = random.randint(1, 50)

        selling_price = round(
            part["list_price"] *
            random.uniform(0.80, 1.0), 2
        )

        order_date = datetime.now(timezone.utc) - timedelta(
            days=random.randint(0, 365)
        )

        writer.writerow([
            f"SO-{i:06d}",
            part["part_number"],
            part["part_name"],
            part["engine_model"],
            part["part_category"],
            f"CUST-{random.randint(1, 200):04d}",
            random.choice(regions),
            quantity,
            part["list_price"],
            selling_price,
            part["manufacturing_cost"],
            part["currency"],
            order_date.isoformat(),
            random.choices(
                ["COMPLETED", "PENDING", "CANCELLED"],
                weights=[85, 10, 5]
            )[0]
        ])

print("Total sales orders generated: 10000")
print(f"Output file: {output}")

