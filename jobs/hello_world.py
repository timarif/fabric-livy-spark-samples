"""
Hello World PySpark job for Microsoft Fabric.

Run through a Livy session (as a statement) or a Livy batch (as the app file).
Prints a greeting, echoes the effective executor configuration, and runs a tiny
distributed DataFrame so the cluster does real work.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    spark = SparkSession.builder.appName("HelloWorldLivy").getOrCreate()

    print("=" * 60)
    print("Hello World from Microsoft Fabric Spark (via the Livy API)!")
    print("=" * 60)

    conf_keys = [
        "spark.executor.instances",
        "spark.executor.cores",
        "spark.executor.memory",
        "spark.dynamicAllocation.enabled",
    ]
    print("\nEffective Spark executor configuration:")
    for key in conf_keys:
        print(f"  {key} = {spark.conf.get(key, '<unset>')}")

    data = [(i, f"greeting-{i}") for i in range(1, 11)]
    df = spark.createDataFrame(data, ["id", "label"])
    result = df.withColumn("message", F.concat(F.lit("Hello World #"), F.col("id"))).select("id", "message")

    print(f"\nDataFrame computed across the cluster ({result.count()} rows):")
    result.show(truncate=False)
    print("Job completed successfully.")


if __name__ == "__main__":
    main()
