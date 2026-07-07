"""Wheel-only batch app: imports fabric_hello from the pyFiles wheel."""

from pyspark.sql import SparkSession

import fabric_hello


def main() -> None:
    spark = SparkSession.builder.appName("WheelOnlyBatch").getOrCreate()
    print("wheel import OK -> fabric_hello", fabric_hello.__version__)
    print("spark.range(5).count() =", spark.range(5).count())
    print("Wheel-only batch completed successfully.")


if __name__ == "__main__":
    main()
