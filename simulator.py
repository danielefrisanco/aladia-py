import psycopg2
import random
import time
import os

DB_CONFIG = {
    "host": os.getenv("SOURCE_DB_HOST", "localhost"),
    "port": 5432,
    "user": os.getenv("SOURCE_DB_USER", "aladia_user"),
    "password": os.getenv("SOURCE_DB_PASSWORD", "aladia_pass"),
    "database": os.getenv("SOURCE_DB_NAME", "source_db")
}

def simulate_data():
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    print("Starting Data Simulation...")

    try:
        while True:
            if random.random() < 0.7:
                cust_id = random.randint(100, 999)
                amount = round(random.uniform(10.0, 500.0), 2)
                cur.execute(
                    "INSERT INTO orders (customer_id, total_amount) VALUES (%s, %s) RETURNING id",
                    (cust_id, amount)
                )
                order_id = cur.fetchone()[0]
                print(f"INSERT: Order #{order_id} created for ${amount}")
            
            else:
                cur.execute("SELECT id FROM orders ORDER BY RANDOM() LIMIT 1")
                row = cur.fetchone()
                if row:
                    order_id = row[0]
                    new_status = random.choice(['SHIPPED', 'DELIVERED', 'CANCELLED'])
                    cur.execute(
                        "UPDATE orders SET status = %s WHERE id = %s",
                        (new_status, order_id)
                    )
                    print(f"UPDATE: Order #{order_id} set to {new_status}")

            conn.commit()
            time.sleep(random.uniform(1, 3)) # Wait 1-3 seconds between actions

    except KeyboardInterrupt:
        print("\nSimulator stopped.")
    finally:
        cur.close()
        conn.close()

if __name__ == "__main__":
    simulate_data()