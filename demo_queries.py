import psycopg2
import os

def run_demo():
    print("\n" + "="*50)
    print("ALADIA ETL PIPELINE - WAREHOUSE DEMO")
    print("="*50)
    
    try:
        conn = psycopg2.connect(
            host=os.getenv("WAREHOUSE_DB_HOST", "warehouse-db"),
            database=os.getenv("WAREHOUSE_DB_NAME", "warehouse_db"),
            user=os.getenv("WAREHOUSE_DB_USER", "admin"),
            password=os.getenv("WAREHOUSE_DB_PASSWORD", "admin_pass"),
            connect_timeout=5
        )
        cur = conn.cursor()

        queries = [
            ("Total Orders Processed", "SELECT count(*) FROM processed_orders;"),
            ("High Value Orders (> $500)", "SELECT count(*) FROM processed_orders WHERE is_high_value = true;"),
            ("Recent 5 Processed Orders", "SELECT order_id, total_amount, tax_amount, status FROM processed_orders ORDER BY processed_at DESC LIMIT 5;")
        ]

        for description, sql in queries:
            print(f"\n {description}")
            print("-" * len(description))
            cur.execute(sql)
            
            # Fetch column names
            colnames = [desc[0] for desc in cur.description]
            print(" | ".join(colnames))
            
            rows = cur.fetchall()
            for row in rows:
                print(" | ".join(str(val) for val in row))

        cur.close()
        conn.close()
        print("\n" + "="*50)
        print(" Demo Complete")
        print("="*50 + "\n")

    except Exception as e:
        print(f" Error connecting to warehouse: {e}")

if __name__ == "__main__":
    run_demo()