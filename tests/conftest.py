import pytest
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark_session():
    """
    Creates a local Spark session for the duration of the test session.
    Configured for speed on a single machine.
    """
    spark = (SparkSession.builder
             .master("local[1]")
             .appName("Aladia-Unit-Tests")
             # Limit memory usage to prevent Error 137
             .config("spark.driver.memory", "512m") 
             .config("spark.executor.memory", "512m")
             .config("spark.default.parallelism", "1")
             .config("spark.sql.shuffle.partitions", "1")
             .getOrCreate())
    yield spark
    spark.stop()