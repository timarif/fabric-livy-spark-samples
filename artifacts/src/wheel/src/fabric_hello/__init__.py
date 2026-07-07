"""fabric_hello: a Hello World PySpark job packaged as a wheel.

Deployed to Microsoft Fabric through the Livy API via the `pyFiles` field.
The Fabric Spark runtime provides `pyspark`, so this package declares no
runtime dependencies.
"""

from .job import run

__all__ = ["run"]
__version__ = "0.1.0"
