"""Apache Spark Structured Streaming Job for Spotify Real-Time Data Processing.

Production distributed processing job designed for Azure Databricks / HDInsight
or Kubernetes Spark Operator. Reads pseudonymized playback events from Apache Kafka
or Azure Event Hubs (Kafka-compatible endpoint), computes 5-minute sliding window
aggregations with a 1-minute watermark for late-arriving mobile events, and sinks:
  1. Partitioned Parquet files to HDFS / Azure Data Lake Storage Gen2 (abfss://)
  2. Real-time trending aggregates to Redis / Console for downstream recommendations.

Run on a Spark cluster:
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
      src/services/spark_streaming_job.py
"""

from __future__ import annotations

import os


def run_spark_streaming_job() -> None:
    from pyspark.sql import SparkSession  # type: ignore
    from pyspark.sql.functions import col, count, from_json, to_timestamp, window  # type: ignore
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType  # type: ignore

    kafka_brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("PLAYBACK_TOPIC", "playback-events")
    lake_output_path = os.getenv("DATA_LAKE_PATH", "abfss://datalake@spotifydata.dfs.core.windows.net/playback_agg/")
    checkpoint_path = os.getenv("CHECKPOINT_PATH", "abfss://datalake@spotifydata.dfs.core.windows.net/checkpoints/playback/")

    spark = (
        SparkSession.builder.appName("SpotifyRealTimePlaybackProcessor")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "16"))
        .config("spark.streaming.backpressure.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    event_schema = StructType(
        [
            StructField("pseudonym_id", StringType(), False),
            StructField("track_id", StringType(), False),
            StructField("artist", StringType(), True),
            StructField("genre", StringType(), True),
            StructField("action", StringType(), False),
            StructField("chunk_index", IntegerType(), True),
            StructField("region", StringType(), True),
            StructField("device", StringType(), True),
            StructField("event_ts", DoubleType(), False),
        ]
    )

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_brokers)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_events = (
        raw_stream.selectExpr("CAST(value AS STRING) AS json_payload")
        .select(from_json(col("json_payload"), event_schema).alias("data"))
        .select("data.*")
        .withColumn("event_time", to_timestamp(col("event_ts")))
        .withWatermark("event_time", "1 minute")
    )

    # 5-minute sliding window, updated every 1 minute, partitioned by region & genre
    windowed_trending = (
        parsed_events.filter(col("action").isin("play", "complete", "like"))
        .groupBy(
            window(col("event_time"), "5 minutes", "1 minute"),
            col("region"),
            col("genre"),
            col("track_id"),
        )
        .agg(count("*").alias("play_count"))
    )

    query = (
        windowed_trending.writeStream.outputMode("append")
        .format("parquet")
        .option("path", lake_output_path)
        .option("checkpointLocation", checkpoint_path)
        .partitionBy("region", "genre")
        .trigger(processingTime="30 seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    run_spark_streaming_job()
