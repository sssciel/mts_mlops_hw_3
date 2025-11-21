import csv
import os

from clickhouse_driver import Client

QUERY = """
SELECT
    us_state AS state,
    argMax(cat_id, amount) AS top_category,
    max(amount) AS max_amount
FROM fraud.train
GROUP BY us_state
ORDER BY state;
"""


def main():
    host = os.getenv("CLICKHOUSE_HOST", "localhost")
    port = int(os.getenv("CLICKHOUSE_PORT", "9000"))
    user = os.getenv("CLICKHOUSE_USER", "click")
    password = os.getenv("CLICKHOUSE_PASSWORD", "click")
    database = os.getenv("CLICKHOUSE_DB", "fraud")

    output_path = os.getenv("OUTPUT_PATH", "result.csv")

    print(f"Connecting to ClickHouse at {host}:{port}, db={database}...")
    client = Client(
        host=host,
        port=port,
        user=user,
        password=password,
        database=database,
    )

    rows = client.execute(QUERY)

    print("\n\tRESULTS\t\n")
    for row in rows:
        print(f"State: {row[0]}, Top category: {row[1]}, Max amount: {row[2]}")

    # сохраняем результат
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["state", "top_category", "max_amount"])
        writer.writerows(rows)

    print(f"\nResults were saved to {output_path}")


if __name__ == "__main__":
    main()
