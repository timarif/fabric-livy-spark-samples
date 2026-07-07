"""
Helper to call a static method of a Java class that was delivered to a Fabric
Spark session via the Livy ``jars`` field.

Why this is needed on Fabric:
  * The py4j gateway's default classloader does NOT see jars added through
    ``spark.jars`` / the Livy ``jars`` field, so ``spark._jvm.my.Class`` fails
    with "does not exist in the JVM".
  * The jar IS visible on the *thread context classloader*, so we load the class
    with ``Class.forName(name, true, contextClassLoader)`` and invoke reflectively.
  * The jar MUST be compiled for the Fabric Spark runtime's Java version
    (Java 11 / class file version 55). A Java 17 jar throws
    UnsupportedClassVersionError.

Use inside a Livy statement (where ``spark`` is defined):

    from java_interop import call_java_static
    print(call_java_static(spark, "com.fabrictest.FabricHello", "greet"))
"""

from __future__ import annotations


def call_java_static(spark, class_name: str, method_name: str):
    """Invoke a no-arg static method on a jar class via the context classloader."""
    gw = spark.sparkContext._gateway
    jvm = spark._jvm
    ccl = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    cls = jvm.java.lang.Class.forName(class_name, True, ccl)
    empty_classes = gw.new_array(jvm.java.lang.Class, 0)
    empty_objects = gw.new_array(jvm.java.lang.Object, 0)
    method = cls.getMethod(method_name, empty_classes)
    return method.invoke(None, empty_objects)
