import os
import json
import time
import argparse

import psutil
from pyspark.sql import SparkSession, functions as F


def build_spark(app_name: str, master: str, shuffle_partitions: int):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def feature_engineering(df):
    df = (
        df.withColumn("event_ts", F.to_timestamp("event_ts"))
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("event_hour", F.hour("event_ts"))
        .withColumn(
            "is_weekend",
            F.when(F.dayofweek("event_ts").isin([1, 7]), 1).otherwise(0)
        )
        .withColumn(
            "amount_bucket",
            F.when(F.col("amount") < 20, "low")
            .when(F.col("amount") < 100, "medium")
            .otherwise("high")
        )
    )

    user_features = (
        df.groupBy("user_id")
        .agg(
            F.count("*").alias("user_event_count"),
            F.avg("amount").alias("user_avg_amount"),
            F.max("amount").alias("user_max_amount"),
            F.sum(
                F.when(F.col("event_type") == "purchase", 1).otherwise(0)
            ).alias("user_purchase_count")
        )
    )

    session_features = (
        df.groupBy("session_id")
        .agg(
            F.count("*").alias("session_event_count"),
            F.countDistinct("event_type").alias("session_unique_event_types")
        )
    )

    country_hour_features = (
        df.groupBy("country", "event_hour")
        .agg(
            F.count("*").alias("country_hour_event_count"),
            F.avg("amount").alias("country_hour_avg_amount")
        )
    )

    out = (
        df.join(user_features, on="user_id", how="left")
        .join(session_features, on="session_id", how="left")
        .join(country_hour_features, on=["country", "event_hour"], how="left")
    )

    return out


def main():
    parser = argparse.ArgumentParser(description="Distributed feature engineering pipeline")
    parser.add_argument("--input", type=str, required=True, help="Input parquet folder")
    parser.add_argument("--output", type=str, required=True, help="Output parquet folder")
    parser.add_argument("--master", type=str, default="local[*]", help='Spark master, e.g. "local[1]"')
    parser.add_argument("--shuffle_partitions", type=int, default=8, help="Shuffle partitions")
    parser.add_argument("--output_partitions", type=int, default=8, help="Output partitions")
    parser.add_argument("--metrics_file", type=str, default="outputs/metrics.json", help="Path for metrics JSON")
    args = parser.parse_args()

    os.makedirs("outputs", exist_ok=True)

    metrics_dir = os.path.dirname(args.metrics_file)
    if metrics_dir:
        os.makedirs(metrics_dir, exist_ok=True)

    process = psutil.Process(os.getpid())
    mem_before_gb = round(process.memory_info().rss / (1024 ** 3), 3)

    start = time.time()

    spark = build_spark(
        app_name="ids568-milestone4",
        master=args.master,
        shuffle_partitions=args.shuffle_partitions
    )

    print("Reading input parquet files...")
    df = spark.read.parquet(args.input)

    print("Read parquet successfully")
    print("Schema:")
    df.printSchema()

    print("Showing first 5 rows:")
    df.show(5, truncate=False)

    input_rows = df.count()
    print(f"Input row count: {input_rows}")

    input_partitions = df.rdd.getNumPartitions()
    print(f"Input partitions: {input_partitions}")

    print("Repartitioning by user_id...")
    df = df.repartition(args.shuffle_partitions, "user_id")

    print("Running feature engineering...")
    transformed = feature_engineering(df)

    print("Repartitioning final output...")
    transformed = transformed.repartition(args.output_partitions)

    print("Counting transformed rows...")
    output_rows = transformed.count()
    print(f"Output row count: {output_rows}")

    print("Writing output parquet...")
    transformed.write.mode("overwrite").parquet(args.output)

    runtime_sec = round(time.time() - start, 2)
    mem_after_gb = round(process.memory_info().rss / (1024 ** 3), 3)
    peak_memory_gb = max(mem_before_gb, mem_after_gb)

    metrics = {
        "master": args.master,
        "shuffle_partitions": args.shuffle_partitions,
        "output_partitions": args.output_partitions,
        "input_rows": input_rows,
        "output_rows": output_rows,
        "input_partitions": input_partitions,
        "runtime_sec": runtime_sec,
        "peak_memory_gb_driver": peak_memory_gb
    }

    with open(args.metrics_file, "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2)

    print("Run completed successfully.")
    print(json.dumps(metrics, indent=2))

    spark.stop()


if __name__ == "__main__":
    main()