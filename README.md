# Walmart Spark Streaming + Kafka example

This repository contains two ready-to-run scripts to experiment with Spark Structured Streaming + Kafka using the provided `Walmart.csv` dataset.

Files
- `kafka_producer.py` : A simple Python producer (uses `kafka-python`) that reads `/mnt/data/Walmart.csv` and sends each row as a JSON message to a Kafka topic (default `walmart-sales`). This simulates streaming input.
- `spark_streaming_consumer.py` : A PySpark Structured Streaming job that reads JSON messages from the Kafka topic and computes:
  - average weekly sales per store
  - average weekly sales for holiday vs non-holiday
  - correlation between temperature and weekly sales (if `Temperature` column is present)
  The results are written to CSV folders (streaming sinks) under the `--output` path.

How to run (local test)
1. Start a local Kafka (e.g., using Docker) and create the topic `walmart-sales`.
   Example (using Docker Compose or confluentinc/cp-kafka images).
2. Install dependencies:
   ```bash
   pip install kafka-python pandas
   # and ensure you have Spark + pyspark. For spark-submit you may not need pip installing pyspark.
   ```
3. Produce messages from CSV:
   ```bash
   python3 kafka_producer.py --brokers localhost:9092 --topic walmart-sales --file /mnt/data/Walmart.csv --sleep 0.005
   ```
4. Run the Spark consumer (use spark-submit and include Kafka package):
   ```bash
   spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2 spark_streaming_consumer.py \
     --brokers localhost:9092 --topic walmart-sales --output /tmp/walmart_out --checkpoint /tmp/walmart_ckpt
   ```

Notes and tips
- Make sure the Kafka package coordinate (`org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2`) matches your Spark and Scala versions.
- The scripts assume the CSV columns include names like `Store`, `Date`, `Weekly_Sales`, `IsHoliday`, `Temperature`. If your file uses different names, edit `SCHEMA` in the consumer and/or the producer accordingly.
- For GitHub: upload the three files (`kafka_producer.py`, `spark_streaming_consumer.py`, `README.md`) along with the dataset (or a sample) to your repository.
