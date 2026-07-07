"""The Hello World Spark job, importable from the built wheel."""

import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def report_deployed_executors(spark) -> None:
    """Prove how many executors actually deployed on the cluster."""
    sc = spark.sparkContext
    requested = spark.conf.get("spark.executor.instances", "<unset>")
    try:
        requested_n = int(requested)
    except (TypeError, ValueError):
        requested_n = None

    max_deployed = 0
    peak_hosts = []
    deadline = time.time() + 90
    while time.time() < deadline:
        sc.parallelize(range(64), 64).foreach(lambda _: __import__("time").sleep(1))
        infos = sc._jsc.sc().statusTracker().getExecutorInfos()
        hosts = [infos[i].host() for i in range(len(infos))]
        deployed = len(infos) - 1  # minus driver
        if deployed > max_deployed:
            max_deployed = deployed
            peak_hosts = hosts
        if requested_n is not None and max_deployed >= requested_n:
            break

    print("\n" + "-" * 60)
    print("EXECUTOR DEPLOYMENT VERIFICATION")
    print("-" * 60)
    print(f"  Requested numExecutors       : {requested}")
    print(f"  Peak deployed executors      : {max_deployed}")
    print(f"  Application ID               : {sc.applicationId}")
    print(f"  Hosts at peak (driver+execs) : {peak_hosts}")
    match = (
        "MATCH" if requested_n is not None and max_deployed >= requested_n
        else "below requested (capacity/on-demand limited)"
    )
    print(f"  Requested vs deployed        : {match}")
    print("-" * 60)


def run() -> None:
    """Entry point invoked from the Livy session/batch."""
    spark = SparkSession.builder.appName("HelloWorldLivyWheel").getOrCreate()

    print("=" * 60)
    print("Hello World from Microsoft Fabric Spark (deployed as a WHEEL)!")
    print(f"Loaded from package fabric_hello, module: {__name__}")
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
    result = (
        df.withColumn("message", F.concat(F.lit("Hello World #"), F.col("id")))
        .select("id", "message")
    )
    print(f"\nDataFrame computed across the cluster ({result.count()} rows):")
    result.show(truncate=False)

    report_deployed_executors(spark)
    print("Wheel job completed successfully.")


if __name__ == "__main__":
    run()
