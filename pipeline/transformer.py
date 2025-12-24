import json
import os
from confluent_kafka import Consumer
from transforms.order_transforms import transform_order

def run_consumer():
    conf = {
        'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS'),
        'group.id': 'warehouse-workers',
        'auto.offset.reset': 'earliest'
    }

    consumer = Consumer(conf)
    consumer.subscribe(['fullfillment.public.orders'])

    print("Transformer Service Started. Watching for changes...")

    while True:
        msg = consumer.poll(1.0)
        if msg is None: continue
        
        event = json.loads(msg.value().decode('utf-8'))
        payload = event.get('payload', {})
        after_data = payload.get('after')

        if after_data:
            # Transform it!
            processed_data = transform_order(after_data)
            print(f"Processed Order {processed_data['order_id']} | Total: ${processed_data['total_amount']}")
            
            # TODO: INSERT this into warehouse-db
            
    consumer.close()

if __name__ == "__main__":
    run_consumer()