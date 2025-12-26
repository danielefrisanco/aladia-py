import pytest
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark_session():
    """
    Creates a local Spark session for the duration of the test session.
    Configured for speed on a single machine.
    """
    spark = (SparkSession.builder
             .master("local[1]")  # Use 1 core for stable unit testing
             .appName("Aladia-Unit-Tests")
             # Optimization: reduce shuffle partitions for small data
             .config("spark.sql.shuffle.partitions", "1")
             .config("spark.default.parallelism", "1")
             .getOrCreate())
    
    yield spark
    
    # Teardown: Stop the session after all tests are finished
    spark.stop()