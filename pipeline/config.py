import os
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# 1. Spark Dependencies
SPARK_PACKAGES = [
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
    "org.postgresql:postgresql:42.7.1"
]

# Allow dynamic overrides (Senior flexibility)
extra_packages = os.getenv("ADDITIONAL_SPARK_PACKAGES")
if extra_packages:
    SPARK_PACKAGES.append(extra_packages)

SPARK_PACKAGES_STR = ",".join(SPARK_PACKAGES)

# 2. Database & Kafka Settings
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = "fullfillment.public.orders"
# Dead-Letter Queue (DLQ) for data loss prevention
DLQ_PATH = "/app/dlq_output"
CHECKPOINT_BASE_PATH = "/tmp/spark-checkpoints"
# Internal Docker connection for Spark
WAREHOUSE_HOST = os.getenv('WAREHOUSE_DB_HOST', 'warehouse-db')
WAREHOUSE_PORT = os.getenv('WAREHOUSE_DB_PORT_INTERNAL', '5432')
WAREHOUSE_NAME = os.getenv('WAREHOUSE_DB_NAME', 'warehouse_db')

WAREHOUSE_URL = f"jdbc:postgresql://{WAREHOUSE_HOST}:{WAREHOUSE_PORT}/{WAREHOUSE_NAME}"
WAREHOUSE_PROPS = {
    "user": os.getenv("WAREHOUSE_DB_USER", "admin"),
    "password": os.getenv("WAREHOUSE_DB_PASSWORD", "admin_pass"),
    "driver": "org.postgresql.Driver"
}
WAREHOUSE_STAGING_TABLE = "staging_processed_orders"


WAREHOUSE_TYPE = os.getenv("WAREHOUSE_TYPE", "postgres")
# Debezium JSON Schema for Kafka messages
schema = StructType([
    StructField("payload", StructType([
        StructField("after", StructType([
            StructField("id", IntegerType()),
            StructField("customer_id", IntegerType()),
            StructField("total_amount", StringType()),
            StructField("status", StringType()),
            StructField("updated_at", StringType())
        ]))
    ]))
])