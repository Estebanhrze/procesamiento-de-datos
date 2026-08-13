"""Pipeline Kafka -> Spark Structured Streaming -> HDFS/Kafka."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    current_timestamp,
    date_format,
    from_json,
    lit,
    max as spark_max,
    min as spark_min,
    struct,
    to_date,
    to_json,
    to_timestamp,
    window,
)
from pyspark.sql.types import DoubleType, StringType, StructField, StructType


KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
HDFS = os.getenv("HDFS_URI", "hdfs://namenode:9000")
CHECKPOINT_ROOT = os.getenv("CHECKPOINT_ROOT", f"{HDFS}/checkpoints/iot/runtime-v2")
SILVER_PATH = os.getenv("SILVER_PATH", f"{HDFS}/data/iot/silver/runtime-v2")
TRIGGER = os.getenv("STREAM_TRIGGER", "10 seconds")
WATERMARK = os.getenv("WATERMARK_DELAY", "2 minutes")
TEMP_ALERT = float(os.getenv("TEMPERATURE_ALERT_THRESHOLD", "35"))
HUMIDITY_ALERT = float(os.getenv("HUMIDITY_ALERT_THRESHOLD", "85"))

SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("sensor_id", StringType()),
        StructField("sensor_type", StringType()),
        StructField("timestamp", StringType()),
        StructField("temperature", DoubleType()),
        StructField("humidity", DoubleType()),
        StructField("location", StringType()),
    ]
)


def kafka_writer(frame, topic: str, checkpoint: str, output_mode: str = "append"):
    return (
        frame.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("topic", topic)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/{checkpoint}")
        .outputMode(output_mode)
        .trigger(processingTime=TRIGGER)
        .start()
    )


def main() -> None:
    spark = SparkSession.builder.appName("iot-real-time-pipeline").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", "iot-sensors-raw")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
        .select(
            col("key").cast("string").alias("kafka_key"),
            col("value").cast("string").alias("raw_value"),
            col("timestamp").alias("kafka_timestamp"),
            "partition",
            "offset",
        )
    )

    bronze_query = (
        raw.withColumn("ingestion_date", to_date("kafka_timestamp"))
        .withColumn("ingestion_hour", date_format("kafka_timestamp", "HH"))
        .writeStream.format("parquet")
        .option("path", f"{HDFS}/data/iot/bronze")
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/bronze")
        .partitionBy("ingestion_date", "ingestion_hour")
        .outputMode("append")
        .trigger(processingTime=TRIGGER)
        .start()
    )

    parsed = raw.withColumn("payload", from_json("raw_value", SCHEMA)).select("raw_value", "kafka_timestamp", "payload.*")
    invalid_condition = (
        col("event_id").isNull()
        | col("sensor_id").isNull()
        | col("timestamp").isNull()
        | col("temperature").isNull()
        | col("humidity").isNull()
        | (~col("temperature").between(-50, 100))
        | (~col("humidity").between(0, 100))
    )

    invalid = parsed.filter(invalid_condition).select(
        lit("validation_failed").alias("key"),
        to_json(struct("raw_value", "kafka_timestamp")).alias("value"),
    )
    invalid_query = kafka_writer(invalid, "iot-sensors-invalid", "invalid")

    clean = (
        parsed.filter(~invalid_condition)
        .withColumn("event_time", to_timestamp("timestamp"))
        .filter(col("event_time").isNotNull())
        .withWatermark("event_time", WATERMARK)
        .dropDuplicates(["event_id"])
        .withColumn("event_date", to_date("event_time"))
        .withColumn("event_hour", date_format("event_time", "HH"))
        .withColumn("processed_at", current_timestamp())
    )

    silver_query = (
        clean.writeStream.format("parquet")
        .option("path", SILVER_PATH)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/silver-v2")
        .partitionBy("event_date", "event_hour")
        .outputMode("append")
        .trigger(processingTime=TRIGGER)
        .start()
    )

    alerts = clean.filter((col("temperature") >= TEMP_ALERT) | (col("humidity") >= HUMIDITY_ALERT)).select(
        col("sensor_id").alias("key"),
        to_json(struct("event_id", "sensor_id", "location", "event_time", "temperature", "humidity")).alias("value"),
    )
    alerts_query = kafka_writer(alerts, "iot-sensors-alerts", "alerts")

    metrics = (
        clean.groupBy(window("event_time", "1 minute", "30 seconds"), "location")
        .agg(
            avg("temperature").alias("avg_temperature"),
            spark_min("temperature").alias("min_temperature"),
            spark_max("temperature").alias("max_temperature"),
            avg("humidity").alias("avg_humidity"),
            count("event_id").alias("event_count"),
        )
        .select(
            "location",
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "avg_temperature",
            "min_temperature",
            "max_temperature",
            "avg_humidity",
            "event_count",
        )
    )
    metric_messages = metrics.select(
        col("location").alias("key"),
        to_json(struct("*")).alias("value"),
    )
    metrics_query = kafka_writer(metric_messages, "iot-sensors-metrics", "metrics-kafka", "update")

    def write_gold(batch, batch_id: int) -> None:
        if not batch.isEmpty():
            (
                batch.withColumn("batch_id", lit(batch_id))
                .withColumn("processing_date", to_date(current_timestamp()))
                .write.mode("append")
                .partitionBy("processing_date")
                .parquet(f"{HDFS}/data/iot/gold")
            )

    gold_query = (
        metrics.writeStream.foreachBatch(write_gold)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/metrics-hdfs")
        .outputMode("update")
        .trigger(processingTime=TRIGGER)
        .start()
    )

    queries = [bronze_query, invalid_query, silver_query, alerts_query, metrics_query, gold_query]
    try:
        spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            query.stop()


if __name__ == "__main__":
    main()
