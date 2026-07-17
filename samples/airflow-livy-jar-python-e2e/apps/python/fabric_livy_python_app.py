"""Deterministic PySpark application for the Fabric Livy batch E2E."""

from __future__ import annotations

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


RECORD_COUNT = 1_000_000


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("Usage: fabric_livy_python_app.py <output-abfss-path>")

    output_path = sys.argv[1]
    spark = SparkSession.builder.appName("fabric-livy-e2e-python").getOrCreate()

    try:
        stats = (
            spark.range(0, RECORD_COUNT, 1, 8)
            .agg(
                F.count("*").alias("record_count"),
                F.sum("id").alias("id_sum"),
            )
            .withColumn("app", F.lit("python"))
            .withColumn("status", F.lit("SUCCESS"))
            .select("app", "status", "record_count", "id_sum")
        )
        stats.coalesce(1).write.mode("overwrite").json(output_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
