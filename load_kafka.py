import json
import os

import pandas as pd
from confluent_kafka import Producer

CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", 1000))
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
FRAUD_TRAIN_TOPIC = os.getenv("KAFKA_FRAUD_TRAIN_TOPIC", "fraud_train")
CSV_PATH = os.getenv("CSV_PATH", "train1.csv")


def main():
    print(f"Using Kafka at {KAFKA_BOOTSTRAP_SERVERS}, topic={FRAUD_TRAIN_TOPIC}")
    print(f"Reading CSV from {CSV_PATH}, chunk size = {CHUNK_SIZE}")

    producer_config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    }
    producer = Producer(producer_config)

    def delivery_report(err, msg):
        if err is not None:
            print(f"Message delivery failed: {err}")
        else:
            print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

    for chunk in pd.read_csv(CSV_PATH, chunksize=CHUNK_SIZE):
        for _, row in chunk.iterrows():
            payload = row.to_dict()
            producer.produce(
                FRAUD_TRAIN_TOPIC,
                json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                callback=delivery_report,
            )
        producer.flush()

    print("Done: all rows sent to Kafka topic", FRAUD_TRAIN_TOPIC)


if __name__ == "__main__":
    main()
