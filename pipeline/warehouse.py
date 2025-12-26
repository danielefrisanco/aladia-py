import psycopg2
import os
from pyspark.sql import Window
from pyspark.sql.functions import col, row_number
from pipeline.config import WAREHOUSE_URL, WAREHOUSE_PROPS, WAREHOUSE_STAGING_TABLE, WAREHOUSE_TYPE

def write_to_warehouse(batch_df, batch_id):
    if WAREHOUSE_TYPE == "snowflake":
        snowflake_options = {
            "sfURL": os.getenv("SNOWFLAKE_URL"),
            "sfUser": os.getenv("SNOWFLAKE_USER"),
            "sfPassword": os.getenv("SNOWFLAKE_PASSWORD"),
            "sfDatabase": os.getenv("SNOWFLAKE_DATABASE"),
            "sfSchema": os.getenv("SNOWFLAKE_SCHEMA"),
            "sfWarehouse": os.getenv("SNOWFLAKE_WAREHOUSE")
        }
        batch_df.write \
            .format("snowflake") \
            .options(**snowflake_options) \
            .option("dbtable", "processed_orders") \
            .mode("append") \
            .save()
    else:
        if batch_df.count() == 0:
            return

        # --- DEDUPLICATION LOGIC ---
        # If a batch contains multiple updates for the same order_id, 
        # we take only the most recent one (based on processed_at).
        window_spec = Window.partitionBy("order_id").orderBy(col("processed_at").desc())
        deduplicated_df = batch_df.withColumn("rn", row_number().over(window_spec)) \
            .filter(col("rn") == 1) \
            .drop("rn")

        # 1. Spark writes the deduplicated batch to the staging table
        deduplicated_df.write \
            .jdbc(
                url=WAREHOUSE_URL,
                table=WAREHOUSE_STAGING_TABLE,
                mode="overwrite",
                properties=WAREHOUSE_PROPS
            )
            
        # 2. Perform the Upsert and Clean up
        upsert_sql = f"""
            INSERT INTO processed_orders (
                order_id, customer_id, total_amount, tax_amount, status, is_high_value, processed_at
            )
            SELECT 
                order_id, customer_id, total_amount, tax_amount, status, is_high_value, processed_at 
            FROM {WAREHOUSE_STAGING_TABLE}
            ON CONFLICT (order_id) 
            DO UPDATE SET 
                customer_id = EXCLUDED.customer_id,
                total_amount = EXCLUDED.total_amount,
                status = EXCLUDED.status,
                tax_amount = EXCLUDED.tax_amount,
                is_high_value = EXCLUDED.is_high_value,
                processed_at = EXCLUDED.processed_at;
            
            TRUNCATE TABLE {WAREHOUSE_STAGING_TABLE};
        """

        db_parts = WAREHOUSE_URL.replace("jdbc:postgresql://", "").split("/")
        host_port = db_parts[0].split(":")
        
        conn = psycopg2.connect(
            host=host_port[0],
            port=host_port[1] if len(host_port) > 1 else 5432,
            database=db_parts[1],
            user=WAREHOUSE_PROPS["user"],
            password=WAREHOUSE_PROPS["password"]
        )
        
        try:
            with conn.cursor() as curr:
                curr.execute(upsert_sql)
                conn.commit()
        except Exception as e:
            print(f"Failed to upsert batch {batch_id}: {e}")
            conn.rollback()
            raise e
        finally:
            conn.close()