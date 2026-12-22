import os
import psycopg
from psycopg.rows import dict_row

POSTGRES_URI = os.environ["POSTGRES_URI"]

print("Connecting to PostgreSQL...")

with psycopg.connect(
    POSTGRES_URI,
    connect_timeout=10,
    row_factory=dict_row
) as conn:

    print("PostgreSQL connection successful")

    with conn.cursor() as cursor:

        cursor.execute("SELECT version()")
        print("Database version:", cursor.fetchone())

        cursor.execute(
            "SELECT COUNT(*) AS total_records FROM flight_pricing"
        )

        result = cursor.fetchone()

        print("Total records:", result["total_records"])

        cursor.execute("""
            SELECT *
            FROM flight_pricing
            ORDER BY event_id
            LIMIT 3
        """)

        print("\nSample records:")

        for record in cursor.fetchall():
            print(record)

print("\nPostgreSQL connection closed successfully")
