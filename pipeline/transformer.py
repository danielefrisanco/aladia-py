import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pipeline.transforms.order_transforms import transform_order_data
from pipeline.warehouse import write_to_warehouse
from pipeline.config import SPARK_PACKAGES_STR, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, schema

# 1. Spark Session
spark = SparkSession.builder \
    .appName("Aladia-Transformer") \
    .config("spark.jars.packages", SPARK_PACKAGES_STR) \
    .getOrCreate()

# 2. Read from Kafka
raw_kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", KAFKA_TOPIC) \
    .load()

# 3. Parse and Transform
parsed_df = raw_kafka_df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.payload.after.*")

transformed_df = transform_order_data(parsed_df)

# 4. Write Stream using our external function and setup checkpoint
query = transformed_df.writeStream \
    .foreachBatch(write_to_warehouse) \
    .option("checkpointLocation", "/tmp/spark-checkpoints") \
    .start()

query.awaitTermination()