#!/usr/bin/env python3
"""
spark_streaming_consumer.py
---------------------------
Spark Structured Streaming job that reads JSON messages from a Kafka topic and computes aggregations:
 - average weekly sales per store
 - average weekly sales for holiday vs non-holiday weeks
 - correlation between temperature and weekly sales (when Temperature column exists)

Outputs are written to CSV files (streaming sinks) with checkpointing so the job can be restarted.

Usage (example):
  pip install pyspark
  # run with spark-submit
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2 spark_streaming_consumer.py \
      --brokers localhost:9092 --topic walmart-sales --output /tmp/walmart_out --checkpoint /tmp/walmart_ckpt

Notes:
 - Adjust package coordinates to match your Spark / Scala versions.
 - The consumer assumes messages are JSON encoded in Kafka 'value' field.
 - If your CSV has different column names, modify the SCHEMA_JSON string accordingly.
"""

import argparse
import json
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import from_json, col, avg, expr, corr

# Define a schema that matches common Walmart dataset columns. Adjust if necessary.
SCHEMA = StructType([
    StructField("Store", IntegerType(), True),
    StructField("Dept", IntegerType(), True),
    StructField("Date", StringType(), True),  # we will parse Date if needed
    StructField("Weekly_Sales", DoubleType(), True),
    StructField("IsHoliday", BooleanType(), True),
    StructField("Temperature", DoubleType(), True),
    StructField("Fuel_Price", DoubleType(), True),
    StructField("CPI", DoubleType(), True),
    StructField("Unemployment", DoubleType(), True)
])

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--brokers", default="localhost:9092")
    parser.add_argument("--topic", default="walmart-sales")
    parser.add_argument("--output", default="/tmp/walmart_results")
    parser.add_argument("--checkpoint", default="/tmp/walmart_checkpoint")
    args = parser.parse_args()

    spark = SparkSession.builder \
        .appName("WalmartKafkaConsumer") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", args.brokers) \
        .option("subscribe", args.topic) \
        .option("startingOffsets", "earliest") \
        .load()

    # Kafka value is bytes; convert to string then parse JSON
    json_df = kafka_df.selectExpr("CAST(value AS STRING) as json_str")

    parsed = json_df.select(from_json(col("json_str"), SCHEMA).alias("data")).select("data.*")

    # Convert Date string to date type if present
    parsed = parsed.withColumn("Date", expr("to_date(Date, 'yyyy-MM-dd')")) if "Date" in parsed.columns else parsed

    # 1) Average weekly sales per store (running)
    avg_per_store = parsed.groupBy("Store").agg(avg("Weekly_Sales").alias("avg_weekly_sales"))

    # 2) Average weekly sales: holiday vs non-holiday
    # Normalize IsHoliday column to boolean-like (some datasets use 0/1)
    is_holiday_col = (col("IsHoliday").isin(True, "true", "True", 1, "1")).alias("IsHoliday_bool")
    parsed = parsed.withColumn("IsHoliday_bool", col("IsHoliday"))
    avg_holiday = parsed.groupBy("IsHoliday_bool").agg(avg("Weekly_Sales").alias("avg_weekly_sales"))

    # 3) Correlation between Temperature and Weekly_Sales (if Temperature exists)
    corr_expr = None
    if "Temperature" in parsed.columns:
        # correlation is a global metric; compute via aggregation query that outputs a single-row dataframe
        corr_df = parsed.agg(corr("Temperature", "Weekly_Sales").alias("temp_sales_correlation"))
    else:
        corr_df = spark.createDataFrame([{"temp_sales_correlation": None}])

    # Write the results to CSV sinks. For small outputs we use complete mode where appropriate.
    avg_per_store_write = avg_per_store.writeStream \
        .outputMode("complete") \
        .format("csv") \
        .option("path", args.output + "/avg_per_store") \
        .option("checkpointLocation", args.checkpoint + "/avg_per_store") \
        .option("header", "true") \
        .trigger(processingTime="30 seconds") \
        .start()

    avg_holiday_write = avg_holiday.writeStream \
        .outputMode("complete") \
        .format("csv") \
        .option("path", args.output + "/avg_holiday") \
        .option("checkpointLocation", args.checkpoint + "/avg_holiday") \
        .option("header", "true") \
        .trigger(processingTime="30 seconds") \
        .start()

    # For correlation, write the latest computed value using foreachBatch to write a single CSV row
    def write_corr(batch_df, batch_id):
        if batch_df.count() > 0:
            batch_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(args.output + "/corr_temp_sales")

    corr_query = corr_df.writeStream.foreachBatch(write_corr).outputMode("complete").start()

    print("Streaming queries started. Press Ctrl+C to stop.")
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Stopping streams...")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
