def transform_order(raw_payload):
    """
    Takes the 'after' block from Debezium and returns a cleaned version
    """
    # Debezium decimals often come in as base64 or encoded strings
    # For now, we'll assume a standard float conversion for the example
    total = float(raw_payload.get('total_amount', 0))
    
    return {
        "order_id": raw_payload.get('id'),
        "customer_id": raw_payload.get('customer_id'),
        "total_amount": total,
        "tax_amount": round(total * 0.15, 2), # Example: 15% tax
        "status": raw_payload.get('status').upper(),
        "is_high_value": total > 400
    }