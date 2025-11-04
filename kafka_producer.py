#!/usr/bin/env python3
"""
kafka_producer.py
-----------------
Reads /mnt/data/Walmart.csv and publishes each row as a JSON message to a Kafka topic (default: walmart-sales).
Uses kafka-python for the producer. This script is NOT a Spark streaming job — it is a simple Kafka producer
that will feed the topic so the Spark Structured Streaming job (consumer) can read from it.

Usage:
  pip install kafka-python pandas
  python3 kafka_producer.py --brokers localhost:9092 --topic walmart-sales --file /mnt/data/Walmart.csv --sleep 0.01

Options:
  --brokers : Kafka bootstrap servers (comma separated)
  --topic   : Kafka topic to publish to
  --file    : Path to CSV file (default /mnt/data/Walmart.csv)
  --sleep   : Seconds to wait between sending rows (small float) to simulate streaming
"""

import argparse
import json
import time
import pandas as pd
from kafka import KafkaProducer

def df_to_json_rows(df):
    for _, row in df.iterrows():
        # Convert NaN to None so json dumps properly
        yield row.where(pd.notnull(row)).to_dict()

def main():
    parser = argparse.ArgumentParser(description="Kafka producer for Walmart CSV")
    parser.add_argument("--brokers", default="localhost:9092", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="walmart-sales", help="Kafka topic name")
    parser.add_argument("--file", default="/mnt/data/Walmart.csv", help="CSV file path")
    parser.add_argument("--sleep", type=float, default=0.01, help="Sleep between messages (s)")
    args = parser.parse_args()

    print(f"Loading CSV from {args.file} ...")
    df = pd.read_csv(args.file, parse_dates=["Date"] if "Date" in pd.read_csv(args.file, nrows=0).columns else None)
    print(f"Loaded {len(df)} rows. Connecting to Kafka {args.brokers} ...")

    producer = KafkaProducer(
        bootstrap_servers=args.brokers.split(","),
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        linger_ms=5,
        max_request_size=10_000_000
    )

    topic = args.topic
    sent = 0
    try:
        for row in df_to_json_rows(df):
            producer.send(topic, value=row)
            sent += 1
            if sent % 1000 == 0:
                print(f"Sent {sent} messages...")
            time.sleep(args.sleep)
        producer.flush()
        print(f"Finished sending {sent} messages to topic '{topic}'")
    finally:
        producer.close()

if __name__ == "__main__":
    main()
