import pytest
from pyspark.sql.functions import col
from pipeline.transforms.order_transforms import transform_order_data
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, Row

def test_transform_order_standard_conversion(spark_session):
    """Test 130.26 (13026 -> 0x32E2) -> Base64: MuI="""
    # Arrange: Match the 'after' structure Spark expects after parsing Kafka
    data = [{"id": 1, "customer_id": 101, "total_amount": "MuI=", "status": "pending"}]
    df = spark_session.createDataFrame(data)
    
    transformed_df = transform_order_data(df)
    result = transformed_df.collect()[0]
    
    # Assert
    assert result["order_id"] == 1
    assert result["customer_id"] == 101
    assert round(result["total_amount"], 2) == 130.26
    # 130.26 * 0.15 = 19.539
    assert round(result["tax_amount"], 3) == 19.539 
    assert result["status"] == "PENDING"
    assert result["is_high_value"] is False

def test_transform_order_high_value(spark_session):
    """Test 500.00 (50000 -> 0x00C350) -> Base64: AMNQ"""
    data = [{"id": 2, "customer_id": 102, "total_amount": "AMNQ", "status": "shipped"}]
    df = spark_session.createDataFrame(data)
    
    result = transform_order_data(df).collect()[0]
    
    # Assert
    assert result["total_amount"] == 500.00
    assert result["is_high_value"] is True
    assert result["status"] == "SHIPPED"
    
def test_transform_order_resilience(spark_session):
    """Test that the pipeline handles null IDs by filtering them out."""
    # Define a flat schema that matches the 4 fields in your Row
    flat_schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("customer_id", IntegerType(), True),
        StructField("total_amount", StringType(), True),
        StructField("status", StringType(), True)
    ])
    
    data = [Row(id=None, customer_id=103, total_amount="AMNQ", status="completed")]
    df = spark_session.createDataFrame(data, schema=flat_schema)
    
    # This will now find 'id' correctly
    results = transform_order_data(df).collect()
    assert len(results) == 0