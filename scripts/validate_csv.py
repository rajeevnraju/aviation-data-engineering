import csv
import math
from pathlib import Path
from collections import Counter

base_path = Path("data/processed/analytics")

def read_report(name):
    files = list((base_path / name).glob("*.csv"))
    if len(files) != 1:
        raise ValueError(f"Expected one CSV for {name}")
    with files[0].open(newline="") as f:
        return list(csv.DictReader(f))

records = read_report("flight_pricing_detail")

source_counts = Counter()
event_ids = []
invalid_prices = 0
invalid_seats = 0
invalid_occupancy = 0
missing_fields = 0
missing_event_ids = 0

for row in records:

    source_counts[row["source_system"]] += 1

    if row["event_id"]:
        event_ids.append(row["event_id"])
    elif row["source_system"] != "MANUAL":
        missing_event_ids += 1

    price = float(row["ticket_price"])
    total = int(row["total_seats"])
    available = int(row["available_seats"])
    occupied = int(row["occupied_seats"])
    occupancy = float(row["occupancy_percentage"])

    if not math.isfinite(price) or price <= 0:
        invalid_prices += 1

    if total <= 0 or available < 0 or available > total:
        invalid_seats += 1

    if total <= 0 or occupied != total - available:
        invalid_occupancy += 1
    elif not math.isclose(
        occupancy, occupied / total * 100,
        rel_tol=0, abs_tol=0.0051
    ):
        invalid_occupancy += 1

    required = [
        "flight_id", "airline", "origin",
        "destination", "event_timestamp"
    ]

    if any(not row.get(field) for field in required):
        missing_fields += 1

duplicates = len(event_ids) - len(set(event_ids))

print("\n===== DATA QUALITY REPORT =====")
print("Total records:", len(records))
print("Duplicate event IDs:", duplicates)
print("Invalid ticket prices:", invalid_prices)
print("Invalid seat counts:", invalid_seats)
print("Invalid occupancy calculations:", invalid_occupancy)
print("Missing mandatory fields:", missing_fields)
print("Missing required event IDs:", missing_event_ids)

print("\n===== SOURCE RECONCILIATION =====")

for source, count in sorted(source_counts.items()):
    print(source, ":", count)

print("\n===== ANALYTICS RECONCILIATION =====")

reconciliation_errors = 0

for name in [
    "airline_pricing",
    "route_pricing",
    "booking_class_pricing",
    "daily_pricing",
    "source_summary"
]:
    report = read_report(name)
    field = "count" if name == "source_summary" else "total_records"
    total = sum(int(row[field]) for row in report)
    print(name, ":", total)

    if total != len(records):
        reconciliation_errors += 1

occupancy_report = read_report("airline_occupancy")

for field, detail_field in [
    ("total_capacity", "total_seats"),
    ("available_seats", "available_seats"),
    ("occupied_seats", "occupied_seats")
]:
    actual = sum(int(row[field]) for row in occupancy_report)
    expected = sum(int(row[detail_field]) for row in records)

    if actual != expected:
        reconciliation_errors += 1

    print(field, ":", actual, "Expected:", expected)

print("\n===== FINAL RESULT =====")

errors = sum([
    duplicates,
    invalid_prices,
    invalid_seats,
    invalid_occupancy,
    missing_fields,
    missing_event_ids,
    reconciliation_errors
])

if errors == 0 and len(records) > 0:
    print("DATA QUALITY CHECK: PASSED")
else:
    print("DATA QUALITY CHECK: FAILED")
    raise SystemExit(1)
