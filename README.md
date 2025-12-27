# Real-Time ETL Pipeline with CDC

This repository contains the implementation of a real-time ETL pipeline that captures changes from a source database using Change Data Capture (CDC), processes them in real-time with Apache Spark, and loads them into a data warehouse. This project was built as a solution to a coding challenge.

## Architecture Overview

The architecture for this pipeline is as follows:

**Source Database (PostgreSQL) -> CDC (Debezium) -> Message Queue (Kafka) -> Data Processing (PySpark) -> Data Warehouse (PostgreSQL)**

This setup is designed to be modular, scalable, and resilient, allowing for real-time data processing and analytics.

## Current Status

Here's what has been implemented so far for local setup:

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
        D -- Valid --> E[Warehouse Sink]
        D -- Invalid --> DLQ[Dead-Letter Queue]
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
**Warehouse Choice**: I utilized PostgreSQL as the sink for this local demonstration to ensure the reviewer can run the entire stack via Docker without requiring cloud credentials. However, because the pipeline is built on Apache Spark, switching to a production warehouse like Snowflake or BigQuery simply requires changing the writer logic to use the respective connector (e.g., `spark-snowflake` or `spark-bigquery`) without rewriting the core transformation logic.


#### 1. Data Capture: Log-Based CDC (Debezium)

*   **Choice**: I selected **Debezium** for Log-based Change Data Capture (CDC).
    
*   **Rationale & Justification**:
    
    *   **WAL Integration**: Unlike traditional polling—which hits the database with SELECT queries and risks missing intermediate updates between intervals—Debezium reads the **PostgreSQL Write-Ahead Log (WAL)**.
        
    *   **Accuracy**: This allows the pipeline to capture every single state change (including DELETE operations) with sub-second latency and near-zero performance overhead on the source transactional system.
        
    *   **Consistency**: It eliminates the need for "shadow columns" like updated_at or is_deleted in the source schema.
        
*   **Trade-offs & Operational Considerations**:
    
    *   **Latency vs. Complexity**: While it provides extremely low latency, it requires a more complex initial configuration (e.g., setting wal_level=logical and managing replication slots).
        
    *   **Storage Risk**: If the downstream pipeline stops for an extended period, the WAL can grow significantly on the source database. This is a critical operational trade-off that requires active monitoring of replication slot lag in a production environment.



#### 2. Message Queue: Kafka (Delivery & Ordering)

*   **Delivery Semantics**: The pipeline implements **At-Least-Once** delivery. To handle potential duplicates arising from this, I implemented an **Idempotent Sink** in the warehouse layer.
    
*   **Message Ordering**:
    
    *   **Mechanism**: I relied on Debezium's default behavior of mapping the PostgreSQL **Primary Key (id)** to the **Kafka Message Key**.
        
    *   **Guarantee**: Because Kafka’s default partitioner hashes the message key, all events for a specific order\_id (e.g., _Created_ → _Shipped_ → _Delivered_) are guaranteed to land in the same partition and be processed in their original sequence.
        
    *   **Concurrency Control**: By setting tasks.max: 1 in the Debezium connector, we ensure a single-threaded, ordered read from the Postgres Write-Ahead Log (WAL), preserving event integrity before it reaches Spark.
        
*   **Deduplication & Idempotency**:
    
    *   **Challenge**: Even with partition-level ordering, a single Spark micro-batch may contain multiple updates for the same ID (e.g., an order created and updated within the same 5-second trigger interval).
        
    *   **Implementation**: I implemented **Window-based Deduplication** in warehouse.py using row\_number() over order\_id ordered by processed\_at DESC.
        
    *   **Result**: This ensures that only the latest state of an order is used for the final **UPSERT** (ON CONFLICT), maintaining data integrity and preventing "out-of-order" overwrites in the warehouse.


#### 3. Scaling to 10x Volume

If the data volume grew by 10x today, here is how we would scale:

*   **The Primary Bottleneck**: 
    1. **Database Contention**: The PostgreSQL Sink will face lock contention during high-frequency `UPSERT` operations.
    2. **Resource Exhaustion**: The Spark Driver memory will become a bottleneck as it manages more metadata for larger micro-batches.
    
*   **Future Scaling Strategy**:
    1.  **Parallelism**: Increase Kafka partition count to 10+ and move Spark from `local[*]` to a **distributed cluster** (e.g., EMR, Databricks). This allows multiple executors to process data in parallel.
    2.  **Distributed State**: Move Spark checkpoints from the local filesystem to a high-availability store like **Amazon S3** or **HDFS** to ensure fault tolerance across a multi-node cluster.
    3.  **Warehouse Migration**: Transition from a single-instance PostgreSQL sink to a distributed cloud warehouse like **Snowflake** or **BigQuery**. Our "Provider Pattern" in `warehouse.py` makes this architectural shift a simple configuration change, utilizing native connectors for optimized bulk-loading.

### Resilience and Fault Tolerance

To ensure the pipeline is production-grade, I implemented a multi-layered resilience strategy:

*   **Spark Checkpointing**: The system persists the state of the streaming query and Kafka offsets to a reliable storage location (./spark-checkpoints). This allows the transformer to resume exactly where it left off after a crash or restart.
    
*   **Exactly-Once Semantics**: By combining Kafka offsets in the checkpoint with an **idempotent UPSERT** strategy in the PostgreSQL sink, the pipeline maintains data integrity and avoids duplication even during system failures.
    
*   **Dead-Letter Queue (DLQ) & Fault Isolation**:The pipeline is designed with a **Side-Output pattern**. If a message is received that does not conform to the expected schema (e.g., malformed JSON or "poison pills"), it is not silently dropped. Instead, it is routed to a dedicated DLQ. This prevents a single bad record from stalling the entire streaming process while ensuring data is captured for manual recovery.
    

### How to Inspect the Dead-Letter Queue (DLQ)

If the pipeline encounters data it cannot parse, it will quarantine the raw payload in the dlq_output directory.

**1. Check for quarantined records:**

```bash
ls -la ./dlq_output   
```

**2. View the malformed data:**

```bash
# This will show the raw JSON strings that failed validation
cat ./dlq_output/*.json
```

**3. Reset the DLQ:**
To clear the quarantine zone for a fresh run, use the provided shortcut:

```bash
   make clean
```
**4. See it working**
To see how it works we can send manually a malformed JSON
```bash
docker exec -i kafka kafka-console-producer --bootstrap-server localhost:9092 --topic fullfillment.public.orders << EOF
{"this_is": "corrupt_data"}
EOF
```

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

## Operational & Design Decisions
------------------------------

### 1\. Handling Offset Mismatches (failOnDataLoss)

In this development environment, I have set .option("failOnDataLoss", "false") within the Spark Kafka source.

*   **The Context:** Because the Kafka brokers in this Docker Compose setup are ephemeral, the topic offsets reset to zero whenever the cluster is fully wiped. However, Spark checkpoints are persisted on the host machine to demonstrate recovery.
    
*   **Production Implementation:** In a production environment using a persistent cluster (e.g., Confluent Cloud, Amazon MSK), this would be set to true. This ensures strict data lineage and forces the system to alert engineers if data is missing from Kafka before it has been processed, rather than silently skipping it.
    

### 2\. Dead-Letter Queue (DLQ) vs. Silent Dropping

Standard ETL pipelines often filter out bad data, making it "invisible" to downstream consumers. This project implements a **quarantine strategy**:

*   **Validation:** Messages that do not conform to the expected Debezium JSON schema are captured.
    
*   **Isolation:** These "poison pills" are diverted to a separate stream and written to `./dlq_output`.
    
*   **Benefit:** This allows the main pipeline to maintain high throughput without crashing, while providing data engineers with the raw payloads needed to debug upstream producer issues.


## Future Improvements & Scalability
---------------------------------

While the current pipeline provides a robust solution, the following steps would make it a resilient, fully production-grade data platform.

### 1\. Schema Evolution Strategy (Phase 2)

Currently, the pipeline uses a static schema defined in config.py. To handle "Schema Drift" (where the source table changes without notice), I would implement a **Contract-Based Architecture**:

*   **Technology:** Integrate **Confluent Schema Registry** and switch serialization from JSON to **Avro**.
    
*   **Graceful Evolution:** Configure the Registry for **Backward Compatibility**. This allows the Spark job to dynamically fetch new schema versions, ensuring that adding a new column to the source database doesn't crash the downstream transformer.
    
*   **Why this approach:** It moves the pipeline from "fixed code" to a "dynamic contract," reducing maintenance overhead as the data ecosystem grows.
    

### 2\. Enhanced Observability & Real-Time Monitoring

While the current logs provide visibility into the DLQ and batch success, true production environments require **Metric-Driven Observability**:

*   **Implementation:** Use the **Spark Prometheus Servlet** to export internal metrics and a custom listener for the DLQ.
    
*   **Dashboarding:** Deploy **Prometheus & Grafana** via Docker Compose to track:
    
    *   **Consumer Lag:** How far behind Kafka the Spark job is.
        
    *   **DLQ Rate:** A sudden spike in quarantined records would trigger an automated alert.
        
    *   **Batch Duration:** Monitoring the "Micro-batch" latency to ensure we are meeting real-time SLAs.
        

### 3\. Scaling to 10x (Distributed Sinks)

As data volume grows, a single PostgreSQL instance will eventually hit I/O limits.

*   **The Move:** Transition the warehouse.py sink to a distributed solution like **Snowflake or BigQuery**.
    
*   **Partitioning:** Implement partitioning in Kafka (by customer\_id) and in the destination (by created\_at) to ensure parallel processing remains efficient at scale.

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

