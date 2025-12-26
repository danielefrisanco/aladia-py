import base64
import struct
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, when, upper, udf
from pyspark.sql.types import DoubleType
from pyspark.sql.functions import col, upper, current_timestamp

def decode_base64_to_price(b64_str):
    """Decodes Debezium base64 strings to float prices (cents to dollars)."""
    try:
        if not b64_str: return 0.0
        # Decode base64 to bytes
        decoded_bytes = base64.b64decode(b64_str)
        # Handle padding to ensure 4 bytes for 'I' (unsigned int)
        padding = b'\x00' * (4 - len(decoded_bytes))
        # Unpack as Big Endian integer
        cents = struct.unpack('>I', padding + decoded_bytes)[0]
        return float(cents) / 100.0
    except Exception:
        return 0.0

# Register as a Spark UDF
decode_price_udf = udf(decode_base64_to_price, DoubleType())

def transform_order_data(df: DataFrame) -> DataFrame:
    return df \
        .filter(col("id").isNotNull()) \
        .withColumnRenamed("id", "order_id") \
        .withColumn("status", upper(col("status"))) \
        .withColumn("total_amount", decode_price_udf(col("total_amount"))) \
        .withColumn("tax_amount", col("total_amount") * 0.15) \
        .withColumn("is_high_value", col("total_amount") >= 500.00) \
        .withColumn("processed_at", current_timestamp()) \
        .select(
            "order_id", 
            "customer_id",
            "total_amount", 
            "tax_amount", 
            "status", 
            "is_high_value", 
            "processed_at"
        )