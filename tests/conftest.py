import os
import sys
import pytest


def pytest_configure(config):
    """Point PySpark at a compatible JDK (Spark 3.5 supports Java 11/17/21, not 26)."""
    if os.environ.get("JAVA_HOME"):
        return
    candidates = [
        "/opt/homebrew/opt/openjdk@17",
        "/opt/homebrew/opt/openjdk@21",
        "/opt/homebrew/opt/openjdk@11",
        "/usr/lib/jvm/java-17-openjdk",
    ]
    for home in candidates:
        if os.path.isdir(os.path.join(home, "bin")):
            os.environ["JAVA_HOME"] = home
            os.environ["PATH"] = f"{home}/bin:{os.environ.get('PATH', '')}"
            return


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder
         .master("local[2]")
         .appName("kyc-tests")
         .config("spark.sql.shuffle.partitions", "1")
         .getOrCreate())
    yield s
    s.stop()
