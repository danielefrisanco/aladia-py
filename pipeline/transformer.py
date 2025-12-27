import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pipeline.transforms.order_transforms import transform_order_data
from pipeline.warehouse import write_to_warehouse
from pipeline.config import SPARK_PACKAGES_STR, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, schema, DLQ_PATH, CHECKPOINT_BASE_PATH

# Ensure DLQ and Checkpoint directories exist locally
os.makedirs(DLQ_PATH, exist_ok=True)
os.makedirs(CHECKPOINT_BASE_PATH, exist_ok=True)
# 1. Spark Session
spark = SparkSession.builder \
    .appName("Aladia-Transformer") \
    .config("spark.jars.packages", SPARK_PACKAGES_STR) \
    .getOrCreate()

# 2. Read from Kafka
# Note: failOnDataLoss is set to false for local dev to handle ephemeral Kafka restarts.
# In production, this should be true for strict data integrity.
raw_kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("failOnDataLoss", "false") \
    .load()

# 3. Parse and Branching Logic (DLQ)
# We select the raw value to keep it for the DLQ if parsing fails
parsed_raw_df = raw_kafka_df.selectExpr("CAST(value AS STRING) as raw_payload") \
    .select(
        col("raw_payload"),
        from_json(col("raw_payload"), schema).alias("data")
    )

# Filter for Valid Records (where data.payload.after is not null)
valid_records_df = parsed_raw_df.filter(col("data.payload.after").isNotNull()) \
    .select("data.payload.after.*")

# Filter for Invalid Records (DLQ)
invalid_records_df = parsed_raw_df.filter(col("data.payload.after").isNull()) \
    .select("raw_payload")

# 4. Transform Valid Data
transformed_df = transform_order_data(valid_records_df)

# 5. Write Main Stream to Warehouse
query_warehouse = transformed_df.writeStream \
    .foreachBatch(write_to_warehouse) \
    .option("checkpointLocation", f"{CHECKPOINT_BASE_PATH}/warehouse") \
    .start()

# 6. Write DLQ to Local Filesystem (for Reviewer to see)
query_dlq = invalid_records_df.writeStream \
    .format("json") \
    .option("path", DLQ_PATH) \
    .option("checkpointLocation", f"{CHECKPOINT_BASE_PATH}/dlq") \
    .outputMode("append") \
    .start()

# Wait for both to run
spark.streams.awaitAnyTermination()