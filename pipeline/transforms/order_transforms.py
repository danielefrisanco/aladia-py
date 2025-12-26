import base64
from decimal import Decimal

def transform_order(raw_payload):
    """
    Takes the 'after' block from Debezium and returns a cleaned version.
    Handles Debezium's Base64 encoded Decimal values.
    """
    total_raw = raw_payload.get('total_amount', '0')
    
    try:
        # 1. Decode Base64 string to bytes
        decoded_bytes = base64.b64decode(total_raw)
        
        # 2. Convert bytes to integer (Postgres Decimals are signed, big-endian)
        integer_value = int.from_bytes(decoded_bytes, byteorder='big', signed=True)
        
        # 3. Apply the scale (Postgres Numeric usually has a scale of 2 for money)
        total = Decimal(integer_value) / Decimal(100)
    except Exception:
        try:
            # Fallback for plain strings/numbers
            total = Decimal(str(total_raw))
        except:
            total = Decimal('0.00')
    
    transformed = {
        "order_id": raw_payload.get('id'),
        "customer_id": raw_payload.get('customer_id'),
        "total_amount": float(total),
        "tax_amount": float(round(total * Decimal('0.15'), 2)),
        "status": str(raw_payload.get('status', 'UNKNOWN')).upper(),
        "is_high_value": total > 400
    }
    return transformed