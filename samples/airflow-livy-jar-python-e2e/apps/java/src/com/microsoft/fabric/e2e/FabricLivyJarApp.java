package com.microsoft.fabric.e2e;

import java.lang.reflect.Method;

/**
 * Dependency-free-at-compile-time Spark application.
 *
 * Spark classes are loaded reflectively from the Fabric runtime, allowing this
 * thin JAR to be compiled with only a Java 11 JDK.
 */
public final class FabricLivyJarApp {
    private FabricLivyJarApp() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            throw new IllegalArgumentException(
                "Usage: com.microsoft.fabric.e2e.FabricLivyJarApp <output-abfss-path>"
            );
        }

        String outputPath = args[0];
        ClassLoader contextLoader = Thread.currentThread().getContextClassLoader();
        Class<?> sparkSessionClass = Class.forName(
            "org.apache.spark.sql.SparkSession", true, contextLoader
        );

        Object builder = sparkSessionClass.getMethod("builder").invoke(null);
        builder = builder.getClass()
            .getMethod("appName", String.class)
            .invoke(builder, "fabric-livy-e2e-java");
        Object spark = builder.getClass().getMethod("getOrCreate").invoke(builder);

        try {
            String query =
                "SELECT 'java' AS app, 'SUCCESS' AS status, " +
                "COUNT(*) AS record_count, SUM(id) AS id_sum " +
                "FROM range(0, 1000000)";
            Object dataset = sparkSessionClass
                .getMethod("sql", String.class)
                .invoke(spark, query);
            Object coalesced = dataset.getClass()
                .getMethod("coalesce", int.class)
                .invoke(dataset, 1);
            Object writer = coalesced.getClass().getMethod("write").invoke(coalesced);
            Object overwriteWriter = writer.getClass()
                .getMethod("mode", String.class)
                .invoke(writer, "overwrite");
            overwriteWriter.getClass()
                .getMethod("json", String.class)
                .invoke(overwriteWriter, outputPath);
        } finally {
            Method stop = sparkSessionClass.getMethod("stop");
            stop.invoke(spark);
        }
    }
}
