import json
import os
import time
import psycopg2
from confluent_kafka import Consumer
from transforms.order_transforms import transform_order


def save_to_warehouse(data):
    """Inserts or updates processed data in the warehouse database."""
    conn = None
    try:
        conn = psycopg2.connect(
            host=os.getenv('WAREHOUSE_DB_HOST'),
            database=os.getenv('WAREHOUSE_DB_NAME'),
            user=os.getenv('WAREHOUSE_DB_USER'),
            password=os.getenv('WAREHOUSE_DB_PASSWORD')
        )
        cur = conn.cursor()
        
        upsert_query = """
        INSERT INTO processed_orders (order_id, customer_id, total_amount, tax_amount, status, is_high_value)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (order_id) DO UPDATE SET
            status = EXCLUDED.status,
            total_amount = EXCLUDED.total_amount,
            tax_amount = EXCLUDED.tax_amount,
            is_high_value = EXCLUDED.is_high_value,
            processed_at = CURRENT_TIMESTAMP;
        """
        
        cur.execute(upsert_query, (
            data['order_id'], data['customer_id'], data['total_amount'], 
            data['tax_amount'], data['status'], data['is_high_value']
        ))
        
        conn.commit()
        cur.close()
    except Exception as e:
        print(f"Database Error: {e}")
    finally:
        if conn:
            conn.close()
            
def run_consumer():
    conf = {
        'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS'),
        'group.id': 'warehouse-workers',
        'auto.offset.reset': 'earliest'
    }

    consumer = None
    while consumer is None:
        try:
            consumer = Consumer(conf)
            print("Connected to Kafka")
        except Exception as e:
            print(f"Waiting for Kafka... {e}")
            time.sleep(5)

    consumer.subscribe(['fullfillment.public.orders'])

    print("Transformer Service Started. Watching for changes...")
    
    try:
      while True:
          msg = consumer.poll(1.0)
          if msg is None: continue
          if msg.error():
              print(f"Consumer error: {msg.error()}")
              continue      
          value = msg.value()
          if value is None:
              print("Received a tombstone message (null). Skipping...")
              continue
     
          try:
              event = json.loads(msg.value().decode('utf-8'))
              payload = event.get('payload', {})
              after_data = payload.get('after')

              if after_data:
                  # Transform it!
                  processed_data = transform_order(after_data)
                  # INSERT this into warehouse-db
                  save_to_warehouse(processed_data)
                  print(f"Processed Order {processed_data['order_id']} | Total: ${processed_data['total_amount']}")
                  
          except json.JSONDecodeError as e:
              print(f"Failed to decode message: {e}")
          except Exception as e:
              print(f"Unexpected error processing message: {e}")
    except KeyboardInterrupt:
        pass
    finally:    
        consumer.close()

if __name__ == "__main__":
    run_consumer()