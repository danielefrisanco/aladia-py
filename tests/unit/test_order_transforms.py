import pytest
from pipeline.transforms.order_transforms import transform_order

def test_transform_order_standard_conversion():
    """Test 130.26 (13026 -> 0x32E2) -> Base64: MuI="""
    raw_payload = {
        "id": 1,
        "customer_id": 101,
        "total_amount": "MuI=", 
        "status": "pending"
    }
    result = transform_order(raw_payload)
    assert result["total_amount"] == 130.26
    assert result["tax_amount"] == 19.54
    assert result["status"] == "PENDING"

def test_transform_order_high_value():
    """Test 500.00 (50000 -> 0x00C350) -> Base64: AMNQ"""
    raw_payload = {
        "id": 2,
        "customer_id": 102,
        "total_amount": "AMNQ", 
        "status": "shipped"
    }
    result = transform_order(raw_payload)
    assert result["total_amount"] == 500.00
    assert result["is_high_value"] is True

def test_transform_order_resilience():
    """Test fallback to plain string parsing."""
    raw_payload = {
        "id": 3,
        "total_amount": "150.00",
        "status": "completed"
    }
    result = transform_order(raw_payload)
    assert result["total_amount"] == 150.00