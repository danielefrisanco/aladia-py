import os
import time
import psycopg2
import json
import random
from confluent_kafka import Producer
import pytest

def test_kafka_to_db_flow():
    # 1. Setup
    kafka_conf = {'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')}
    producer = Producer(kafka_conf)
    topic = "fullfillment.public.orders"
    
    # Generate a random ID so we can run the test multiple times
    test_order_id = random.randint(10000, 99999)
    
    payload = {
        "payload": {
            "after": {
                "id": test_order_id,
                "customer_id": 42,
                "total_amount": "AMNQ", # This becomes 500.00 in your transform
                "status": "integrated"
            }
        }
    }

    # 2. Produce and FORCE flush
    producer.produce(topic, json.dumps(payload).encode('utf-8'))
    producer.flush(timeout=10) # Wait up to 10s to ensure Kafka received it

    # 3. Connect to DB
    conn = psycopg2.connect(
        host=os.getenv('WAREHOUSE_DB_HOST', 'warehouse-db'),
        database=os.getenv('WAREHOUSE_DB_NAME', 'warehouse_db'),
        user=os.getenv('WAREHOUSE_DB_USER', 'admin'),
        password=os.getenv('WAREHOUSE_DB_PASSWORD', 'admin_pass')
    )
    cur = conn.cursor()

    # 4. Smart Polling (Wait up to 30 seconds, checking every 1s)
    found = False
    result = None
    for _ in range(10):
        cur.execute("SELECT total_amount, status FROM processed_orders WHERE order_id = %s", (test_order_id,))
        result = cur.fetchone()
        if result:
            found = True
            break
        time.sleep(1)

    try:
        assert found, f"Order {test_order_id} never appeared in the database"
        assert float(result[0]) == 500.00
        assert result[1] == "INTEGRATED"
    finally:
        if found:
            cur.execute("DELETE FROM processed_orders WHERE order_id = %s", (test_order_id,))
            conn.commit()
        cur.close()
        conn.close()