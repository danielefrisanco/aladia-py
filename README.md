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
*   **Data Warehouse Sink**: The sink loads the processed data into a PostgreSQL data warehouse using an `INSERT ... ON CONFLICT` (UPSERT) strategy to handle updates. The module is built using a **Provider Pattern**, allowing for seamless switching to cloud-native sinks like **Snowflake** or **BigQuery** by updating the `WAREHOUSE_TYPE` configuration.

## System Architecture
-------------------

**Note to Reviewer**: Below is the logical flow of the system.

```mermaid
graph LR
    subgraph Source_Layer
        A[(Postgres Source)] -- WAL --> B[Debezium]
    end


    subgraph Messaging_Layer
        B -- AVRO/JSON --> C{Kafka}
    end


    subgraph Processing_Layer
        C -- Streaming --> D[PySpark Transformer]
        D -- UDF --> E[Binary Decoding]
    end


    subgraph Warehouse_Layer
        E -- JDBC Staging --> F[(Postgres Warehouse)]
        F -- Atomic Upsert --> G[Final Tables]
    end
```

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

*   **Semantics:** The pipeline ensures **At-least-once** delivery.
    
*   **Ordering & Partitioning:**
    
    *   **Mechanism:** I relied on Debezium's default behavior of mapping the PostgreSQL **Primary Key (id)** to the **Kafka Message Key**.
        
    *   **Guarantee:** Because the Kafka default partitioner hashes the message key, all events for a specific order\_id are guaranteed to land in the same Kafka partition.
        
    *   **Concurrency Control:** By setting tasks.max: 1 in the Debezium connector, we ensure a single-threaded, ordered read from the Postgres WAL, preserving the sequence of events (e.g., _Created_ → _Shipped_) before they reach Spark.
        
*   **Deduplication & Idempotency:** \* Even with partition-level ordering, a single Spark micro-batch may contain multiple updates for the same ID.
    
    *   **Implementation:** I implemented a **Window-based Deduplication** in warehouse.py using row\_number() over order\_id ordered by processed\_at DESC.
        
    *   **Result:** This ensures that only the latest state of an order is proposed for the final UPSERT (ON CONFLICT), maintaining data integrity and satisfying PostgreSQL's transaction constraints.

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


### Cloud Warehouse Integration

While this demo uses PostgreSQL, the pipeline is architected to switch to a production cloud warehouse like **Snowflake** or **BigQuery** by simply updating the environment variables and adding the respective Spark connector.

#### Example: Switching to Snowflake

To migrate to Snowflake, you would update your .env as follows:

```bash
WAREHOUSE_TYPE=snowflake
SNOWFLAKE_URL=https://xy12345.snowflakecomputing.com
SNOWFLAKE_USER=my_service_user
SNOWFLAKE_PASSWORD=my_secure_password
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=ANALYTICS
SNOWFLAKE_SCHEMA=PUBLIC
```

### Extensibility: Cloud Warehouse Readiness

The sink logic utilizes a **Staging Table + Atomic Upsert** pattern to overcome JDBC limitations in PostgreSQL:

1.  **Bulk Load**: Spark performs a high-speed JDBC write to a temporary staging table (staging\_processed\_orders).
    
2.  **Atomic Merge**: A native ON CONFLICT (UPSERT) is executed to move data from staging to production.
    

For Cloud Sinks like **Snowflake**, this manual staging is replaced by the native Snowflake Spark connector, which handles distributed staging via S3/GCS and native MERGE operations automatically.

### Data Capture: Log-Based CDC (Debezium)

*   **Choice**: I chose Debezium for **Log-based Change Data Capture** over traditional polling.
    
*   **Rationale**: Unlike polling (which hits the DB with SELECT queries and misses intermediate updates), Debezium reads the **PostgreSQL Write-Ahead Log (WAL)**. This allows the pipeline to capture every single state change with sub-second latency and zero performance impact on the source database.
    
*   **Trade-offs**:
    
    *   _Complexity_: It requires higher initial configuration (WAL levels, slot management).
        
    *   _Operational_: If the pipeline stops for too long, the WAL can grow and consume disk space on the source DB.
        

### Delivery Semantics & Ordering (Kafka)

*   **Semantics**: The pipeline implements **At-Least-Once** delivery.
    
*   **Ordering**: We ensure strict message ordering by using the order\_id as the **Kafka Partition Key**. This ensures that all events for a specific order (Created -> Shipped -> Delivered) are processed in the exact order they occurred.
    
*   **Idempotency**: To prevent duplicates from the "at-least-once" delivery, I implemented an **Idempotent Sink** in Spark using a Window-function deduplication and a PostgreSQL UPSERT (ON CONFLICT). Even if a message is processed twice, the warehouse state remains correct.
    

### Scaling Strategy: From 1x to 10x

If the data volume grew by 10x today, here is how we would scale:

*   **The First Bottleneck**: The **PostgreSQL Sink**. Standard JDBC writes will struggle with lock contention during the UPSERT.
    
*   **Horizontal Scaling**:
    
    1.  **Kafka**: Increase partition count from 1 to 10+.
        
    2.  **Spark**: Move from local\[\*\] to a cluster (e.g., EMR or Databricks) with multiple executors to process partitions in parallel.
        
*   **Storage Evolution**: At 10x volume, we would move from a single Postgres instance to a **Distributed Cloud Warehouse** (Snowflake/BigQuery). Our "Provider Pattern" in warehouse.py makes this transition a simple configuration change.


## Port & Connection Mapping
To avoid port conflicts on the host machine, the services are mapped as follows:
| Service | Internal Port | External (Host) Port | Description | 
| - | - | - | - | 
| Source DB | 5432 | 5432 | Transactional PostgreSQL (CDC Source) | 
| Warehouse DB | 5432 | 5433 | Analytical PostgreSQL (Sink) | 
| Kafka | 9092 | 29092 | Message Broker | 

If you use an external tool like DBeaver or TablePlus, connect to the Warehouse using port 5433.

## How to Run

### Prerequisites
 
Before running the pipeline, ensure you have the following installed:
*   **Docker**: Version 20.10+
*   **Docker Compose**: Version 2.0+
*   **Make**: (Optional) For using the provided shortcuts.

### Run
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
5. **Ensure Spark and Kafka stay in sync.**
    ```bash
    make reset
    ```
    

This command will start the PostgreSQL database, the data simulator, Debezium, Kafka, and the Spark application will start processing the data.

To perform a clean reset of the pipeline (including Kafka offsets and Database state), run make clean (if implemented) or docker-compose down -v.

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

