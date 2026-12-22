import csv
from pathlib import Path

source = Path.home() / (
    "aviation-data-engineering/"
    "aircraft_parts/data/processed"
)

target = Path("/mnt/c/aviation-powerbi")

target.mkdir(parents=True, exist_ok=True)

count = 0

for folder in sorted((source / "analytics").iterdir()):

    if not folder.is_dir():
        continue

    files = sorted(folder.glob("part-*.csv"))

    if not files:
        continue

    destination = target / f"{folder.name}.csv"

    with destination.open("w", newline="", encoding="utf-8") as out:

        writer = csv.writer(out)

        expected_header = None

        for file in files:

            with file.open(encoding="utf-8") as inp:

                reader = csv.reader(inp)
                header = next(reader, None)

                if header is None:
                    continue

                if expected_header is None:
                    expected_header = header
                    writer.writerow(header)

                elif header != expected_header:
                    raise ValueError(f"Schema mismatch: {file}")

                writer.writerows(reader)

    print(f"Exported: {destination.name}")

    count += 1

quality_file = (
    source / "data_quality/validation_results.csv"
)

if quality_file.exists():

    destination = target / "validation_results.csv"

    destination.write_bytes(quality_file.read_bytes())

    count += 1

    print(f"Exported: {destination.name}")

print(f"TOTAL EXPORTED CSV FILES: {count}")
