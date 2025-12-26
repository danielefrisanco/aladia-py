import os
import psycopg2
import pytest
from pipeline.transforms.order_transforms import transform_order

def test_database_write_capability():
    """Verifies that we can connect to the Warehouse and write/read a transformed order."""
    # 1. Setup connection using env vars (same as the main app)
    conn = psycopg2.connect(
        host=os.getenv('WAREHOUSE_DB_HOST', 'warehouse-db'),
        database=os.getenv('WAREHOUSE_DB_NAME', 'warehouse_db'),
        user=os.getenv('WAREHOUSE_DB_USER', 'admin'),
        password=os.getenv('WAREHOUSE_DB_PASSWORD', 'admin_pass'),
        port=5432 # Internal Docker port
    )
    conn.autocommit = True
    cur = conn.cursor()

    # 2. Prepare dummy data
    test_id = 9999
    raw_data = {"id": test_id, "total_amount": "AMNV", "status": "test_status"}
    transformed = transform_order(raw_data)

    try:
        # 3. Test Write
        cur.execute("""
            INSERT INTO processed_orders (order_id, total_amount, tax_amount, status, is_high_value)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (order_id) DO NOTHING;
        """, (transformed['order_id'], transformed['total_amount'], 
              transformed['tax_amount'], transformed['status'], transformed['is_high_value']))

        # 4. Test Read
        cur.execute("SELECT status FROM processed_orders WHERE order_id = %s", (test_id,))
        row = cur.fetchone()
        
        assert row is not None
        assert row[0] == "TEST_STATUS" # Check if uppercasing worked and was saved

    finally:
        # 5. Cleanup
        cur.execute("DELETE FROM processed_orders WHERE order_id = %s", (test_id,))
        cur.close()
        conn.close()