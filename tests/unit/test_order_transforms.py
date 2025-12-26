import pytest
from pipeline.transforms.order_transforms import transform_order_data

def test_transform_order_standard_conversion(spark_session):
    """Test 130.26 (13026 -> 0x32E2) -> Base64: MuI="""
    data = [(1, 101, "MuI=", "pending")]
    schema = ["id", "customer_id", "total_amount", "status"]
    df = spark_session.createDataFrame(data, schema)
    
    result = transform_order_data(df).collect()[0]
    
    assert "order_id" in result 
    assert result["order_id"] == 1
    assert result["total_amount"] == 130.26
    assert result["tax_amount"] == 19.539  # 15% of 130.26 is ~19.539
    assert result["status"] == "PENDING"
    assert result["is_high_value"] is False

def test_transform_order_high_value(spark_session):
    """Test 500.00 (50000 -> 0x00C350) -> Base64: AMNQ"""
    data = [(2, 102, "AMNQ", "shipped")]
    schema = ["id", "customer_id", "total_amount", "status"]
    df = spark_session.createDataFrame(data, schema)
    
    result = transform_order_data(df).collect()[0]
    
    assert result["total_amount"] == 500.00
    assert result["is_high_value"] is True
    assert result["status"] == "SHIPPED"

def test_transform_order_resilience(spark_session):
    """Test that the pipeline handles nulls gracefully."""
    # Arrange: ID is missing (should be filtered out)
    data = [(None, 103, "AMNQ", "completed")]
    schema = ["id", "customer_id", "total_amount", "status"]
    df = spark_session.createDataFrame(data, schema)
    
    results = transform_order_data(df).collect()
    
    # Assert: Should return an empty list because of the .filter(col("id").isNotNull())
    assert len(results) == 0