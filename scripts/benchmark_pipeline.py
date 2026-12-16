"""Reproducible local Spark throughput benchmark for increasing input sizes."""
import argparse
import json
import os
import platform
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def benchmark(sizes):
    spark = (
        SparkSession.builder
        .appName("MetroPulse-Performance-Benchmark")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    results = []
    spark_version = spark.version
    runtime = {
        "java_version": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
        "spark_master": spark.sparkContext.master,
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "processor": platform.processor(),
        "logical_cpu_count": os.cpu_count(),
    }
    try:
        # Exclude JVM/session startup from the measured input-size runs.
        spark.range(0, 1000).select(
            F.sha2(F.col("id").cast("string"), 256).alias("warmup_hash")
        ).count()
        for size in sizes:
            started = time.perf_counter()
            frame = (
                spark.range(0, size)
                .withColumn("zone_id", (F.col("id") % 260).cast("int"))
                .withColumn("fare", ((F.col("id") % 4500) / 100.0).cast("double"))
                .withColumn("record_hash", F.sha2(F.concat_ws(":", "id", "zone_id", "fare"), 256))
            )
            aggregates = frame.groupBy("zone_id").agg(
                F.count("*").alias("trip_count"),
                F.round(F.sum("fare"), 2).alias("revenue"),
                F.countDistinct("record_hash").alias("unique_records"),
            )
            summary = aggregates.agg(
                F.sum("trip_count").alias("rows"),
                F.sum("unique_records").alias("unique_records"),
            ).first()
            elapsed = time.perf_counter() - started
            results.append({
                "input_rows": size,
                "output_rows": int(summary["rows"]),
                "unique_records": int(summary["unique_records"]),
                "duration_seconds": round(elapsed, 4),
                "rows_per_second": round(size / elapsed, 2) if elapsed else None,
            })
            print(f"BENCHMARK_ROWS={size}")
            print(f"BENCHMARK_SECONDS={elapsed:.4f}")
            print(f"BENCHMARK_ROWS_PER_SECOND={size / elapsed:.2f}")
    finally:
        spark.stop()
    return {
        "benchmark": "MetroPulse Spark hash-and-aggregate",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "python": platform.python_version(),
        "platform": platform.platform(),
        "spark_version": spark_version,
        "runtime": runtime,
        "results": results,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sizes", nargs="+", type=int, default=[10000, 100000, 500000])
    parser.add_argument("--output", default="artifacts/benchmark.json")
    args = parser.parse_args()
    if any(size <= 0 for size in args.sizes):
        parser.error("All benchmark sizes must be positive")
    report = benchmark(args.sizes)
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"BENCHMARK_REPORT={output.as_posix()}")


if __name__ == "__main__":
    main()
