import json
import os
import time
from confluent_kafka import Consumer
from transforms.order_transforms import transform_order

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
                  print(f"Processed Order {processed_data['order_id']} | Total: ${processed_data['total_amount']}")
                  
                  # TODO: INSERT this into warehouse-db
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