import base64
from decimal import Decimal

def transform_order(raw_payload):
    """
    Takes the 'after' block from Debezium and returns a cleaned version.
    Handles Debezium's Base64 encoded Decimal values.
    """
    total_raw = raw_payload.get('total_amount', '0')
    
    try:
        # Debezium sends Decimals as Base64 encoded bytes
        # We decode the Base64, then convert the bytes to an integer, 
        # and finally apply the scale (which is 2 for your currency)
        decoded_bytes = base64.b64decode(total_raw)
        integer_value = int.from_bytes(decoded_bytes, byteorder='big', signed=True)
        # Using Decimal for financial accuracy: 1234 becomes 12.34
        total = Decimal(integer_value) / Decimal(100)
    except Exception:
        # Fallback if the data isn't Base64 (e.g., if configuration changes)
        try:
            total = Decimal(str(total_raw))
        except:
            total = Decimal('0.00')
    
    return {
        "order_id": raw_payload.get('id'),
        "customer_id": raw_payload.get('customer_id'),
        "total_amount": float(total),
        "tax_amount": float(round(total * Decimal('0.15'), 2)),
        "status": raw_payload.get('status', 'UNKNOWN').upper(),
        "is_high_value": total > 400
    }