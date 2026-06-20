import os
import sys
import pytest


def pytest_configure(config):
    """Ensure Java is available in PATH for PySpark."""
    homebrew_java_path = "/opt/homebrew/opt/openjdk/bin"
    if homebrew_java_path not in os.environ.get("PATH", ""):
        os.environ["PATH"] = f"{homebrew_java_path}:{os.environ.get('PATH', '')}"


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
