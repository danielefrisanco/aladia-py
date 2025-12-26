# Real-Time ETL Pipeline with CDC

This repository contains the implementation of a real-time ETL pipeline that captures changes from a source database using Change Data Capture (CDC), processes them in real-time with Apache Spark, and loads them into a data warehouse. This project was built as a solution to a coding challenge.

## Architecture Overview

The architecture for this pipeline is as follows:

**Source Database (PostgreSQL) -> CDC (Debezium) -> Message Queue (Kafka) -> Data Processing (PySpark) -> Data Warehouse (PostgreSQL)**

This setup is designed to be modular, scalable, and resilient, allowing for real-time data processing and analytics.

## Current Status

Here's what has been implemented so far:

*   **Source Database**: A PostgreSQL database is used as the data source. The schema for an `orders` table is defined in `init-db/schema.sql`.
*   **Data Simulator**: A Python script (`simulator.py`) generates continuous, random order data (new orders and status updates) to simulate a live transactional system.
*   **Docker Setup**: The entire environment, including the PostgreSQL database, data simulator, Kafka, Debezium, and the Spark transformer, can be orchestrated using Docker Compose, as defined in `docker-compose.yml`.
*   **Change Data Capture (CDC)**: A CDC mechanism using Debezium is implemented to capture database changes in real-time.
*   **Message Queue**: Kafka is integrated as a message queue to decouple the CDC source from the data processing engine.
*   **Data Processing with PySpark**: The core data transformation logic is implemented in PySpark (`pipeline/transformer.py`). It consumes messages from Kafka, and applies the following transformations (`pipeline/transforms/order_transforms.py`):
    *   **Data Cleaning**: Filters out records with null IDs and normalizes the `status` field to uppercase.
    *   **Data Enrichment**:
        *   Calculates `tax_amount` (15% of the total).
        *   Adds a boolean flag `is_high_value` for orders over $500.
        *   Adds a `processed_at` timestamp.
    *   **Custom Data Handling**: It decodes `base64`-encoded binary data from Debezium into a floating-point number. This demonstrates the pipeline's ability to handle custom data formats—specifically, converting Big-Endian byte sequences (often used by CDC tools for Decimal types) into usable numeric data. This is implemented via a Spark User Defined Function (UDF) with built-in error handling and byte-padding for resilience.
*   **Data Warehouse Sink**: The sink loads the processed data into a PostgreSQL data warehouse, using an `INSERT ... ON CONFLICT` (UPSERT) strategy to handle updates.

## Design Rationale

### Data Processing: PySpark for Scalable Transformations

The coding challenge required the use of a distributed data-processing framework, and this implementation uses **Apache Spark (PySpark)** to process data in real-time. The `transformer` service consumes messages from Kafka, applies a series of transformations, and writes the results to the data warehouse.

*   **Scalability**: Spark is designed for distributed data processing and can scale horizontally to handle massive data volumes. While the current setup runs Spark in a single-node local mode, the code is production-ready and can be deployed on a multi-node cluster without changes.
*   **Rich API**: Spark SQL and DataFrames provide a powerful, high-level API for structured data processing. This makes it easy to implement complex transformations, as seen in `pipeline/transforms/order_transforms.py`.
*   **Resilience**: Spark Streaming provides fault tolerance. The `foreachBatch` writer combined with a transactional sink (like the PostgreSQL UPSERT) helps ensure data is processed reliably. Error handling within transformations (e.g., the base64 decoding) prevents malformed data from crashing the entire pipeline.

By utilizing foreachBatch, we decouple the transformation logic from the sink implementation, allowing us to implement idempotent 'Upsert' logic in standard Python while maintaining Spark's distributed processing and checkpointed fault tolerance.
### Data Warehousing: UPSERT Strategy

The data is loaded into the warehouse using an `INSERT ... ON CONFLICT` statement. This "UPSERT" (update or insert) approach is idempotent and handles both new records and updates to existing records gracefully. This is ideal for a CDC pipeline where both insert and update events are common.

**Warehouse Choice**: I utilized PostgreSQL as the sink for this local demonstration to ensure the reviewer can run the entire stack via Docker without requiring cloud credentials. However, because the pipeline is built on Apache Spark, switching to a production warehouse like Snowflake or BigQuery simply requires changing the writer logic to use the respective connector (e.g., `spark-snowflake` or `spark-bigquery`) without rewriting the core transformation logic.


#### 1. CDC Approach: Debezium + Postgres

*   **Choice:** Debezium.
    
*   **Justification:** It provides **log-based CDC** by reading the Postgres WAL (Write Ahead Log). This is the industry-standard approach as it captures every state change (including hard deletes) with minimal overhead on the source database and near-zero latency.
    
*   **Trade-offs:** \* _Latency:_ Extremely low (near real-time).
    
    *   _Consistency:_ High, as it captures the exact state of the DB without requiring "updated\_at" columns.
        
    *   _Complexity:_ Higher than polling, but avoids the performance hit of hitting the database with "SELECT" queries every second.
        

#### 2. Message Queue: Kafka

*   **Semantics:** We are using **At-least-once** delivery.
    
*   **Strategies:** \* _Ordering:_ Guaranteed by Kafka partitions (Orders with the same ID go to the same partition).
    
    *   _Deduplication:_ Handled in the Spark sink using foreachBatch with a MERGE (or ON CONFLICT in Postgres) to ensure idempotency.
        

#### 3. Scaling to 10x Volume

*   **What breaks first?** The Spark **Driver memory** and the **Postgres Sink** (connection limits).
    
*   **Solution:** \* Increase Kafka partitions to allow more Spark Executors to work in parallel.
    
    *   Transition the Sink from a single Postgres instance to a distributed warehouse like **Snowflake** or **BigQuery** that handles concurrent writes better.
*   **Storage Bottleneck**: At 10x volume, the checkpoint storage (currently local disk) should be moved to a high-availability distributed store like S3 or HDFS to ensure that any node in a cluster can recover the state.

### Resilience and Fault Tolerance: Spark Checkpointing

To ensure the pipeline is production-grade, I implemented **Spark Checkpointing**. This mechanism persists the state of the streaming query and the Kafka offsets to a reliable storage location (in this case, a persistent volume mount).

*   **Fault Recovery**: If the transformer service crashes or is restarted, it resumes exactly where it left off by reading the metadata from the checkpoint directory.
    
*   **Exactly-Once Semantics**: By combining Kafka offsets in the checkpoint with an **idempotent UPSERT** strategy in the PostgreSQL sink, the pipeline maintains data integrity and avoids duplication even during system failures.
    

### Resource Engineering: Docker Environment Tuning

A critical part of the "engineering reasoning" for this challenge was optimizing Spark for a containerized environment with limited resources. Standard Spark configurations often exceed the default memory limits of Docker Desktop, leading to OOM (Error 137) failures.

*   **Memory Management & Container Scaling**: The pipeline is configured with a 2:1 memory-to-engine ratio. While the Spark Driver and Executor are allocated 1GB each, the Docker container is capped at 2GB. This buffer is intentional, providing the necessary overhead for the Python sidecar process (running our UDFs) and the PySpark Gateway to operate without triggering a kernel OOM (Out Of Memory) kill.
    
*   **Parallelism Tuning**: I adjusted the spark.sql.shuffle.partitions to better match the limited core count of the local environment, preventing the overhead caused by Spark's default of 200 partitions.
    
*   **Dependency Parity**: By using a conftest.py with a shared SparkSession, the test suite mirrors these production constraints, ensuring that if it passes in CI/CD, it will pass in the resource-constrained production container.


## How to Run

To run the existing components, you need to have Docker and Docker Compose installed.

1.  **Build and run the containers:**
    ```bash
    docker-compose up --build
    ```
    or
    ```bash
    make up
    ```
2. **Stop the containers:**
    ```bash
    make down
    ```
3. **See transformer logs:**
    ```bash
    make logs
    ```
4. **Shell into transformer:**
    ```bash
    make shell
    ```
5. **Clean Spark temporary files.**
    ```bash
    make clean
    ```

This command will start the PostgreSQL database, the data simulator, Debezium, Kafka, and the Spark application will start processing the data.

## Check data
After starting you can check the processed data
```bash
docker exec -it warehouse-db psql -U admin -d warehouse_db -c "SELECT * FROM processed_orders ORDER BY processed_at DESC LIMIT 5;"
```

## Bonus: Demo & Observability

### 1. Data Warehouse Demo
To see the results of the pipeline in a human-readable format, run the demo script. It performs analytical queries on the final warehouse:
```bash
make demo
```
### 2. Component Observability (Logging)
Each component is configured with distinct logging to demonstrate health and safety:

CDC/Kafka: Monitor Debezium events via` docker logs -f debezium`.

Transformation: The Spark transformer logs micro-batch progress, checkpointing status, and UDF execution via make logs.

Fail-Safety: The pipeline is resilient to temporary sink failures; if the warehouse becomes unreachable, Spark will retry and recover from the last known offset using the persistent checkpoints.
## Test
----

This project uses a tiered testing strategy (Unit, Integration, and E2E) to ensure data integrity across the pipeline. All tests are executed within the Docker environment to ensure dependency parity.

**To run all tests:**

```bash
make test
```


### What is being tested:

*   **Unit Tests**: Validates the `transform_order` logic (tax calculation, status normalization, and high-value flagging).
    
*   **Database Integration**: Ensures the transformer can connect to and write/read from the PostgreSQL Warehouse.
    
*   **End-to-End (E2E) Flow**: Simulates a real Change Data Capture event. The test produces a Debezium-formatted message into the `fullfillment.public.orders` Kafka topic and verifies that the transformer correctly processes it and saves the result to the warehouse.

## TODO
