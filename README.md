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
    *   **Custom Data Handling**: It decodes a `base64`-encoded price field from Debezium into a floating-point number, demonstrating how the pipeline can handle custom data formats. This is done using a User Defined Function (UDF) in Spark.
*   **Data Warehouse Sink**: The sink loads the processed data into a PostgreSQL data warehouse, using an `INSERT ... ON CONFLICT` (UPSERT) strategy to handle updates.

## Design Rationale

### Data Processing: PySpark for Scalable Transformations

The coding challenge required the use of a distributed data-processing framework, and this implementation uses **Apache Spark (PySpark)** to process data in real-time. The `transformer` service consumes messages from Kafka, applies a series of transformations, and writes the results to the data warehouse.

*   **Scalability**: Spark is designed for distributed data processing and can scale horizontally to handle massive data volumes. While the current setup runs Spark in a single-node local mode, the code is production-ready and can be deployed on a multi-node cluster without changes.
*   **Rich API**: Spark SQL and DataFrames provide a powerful, high-level API for structured data processing. This makes it easy to implement complex transformations, as seen in `pipeline/transforms/order_transforms.py`.
*   **Resilience**: Spark Streaming provides fault tolerance. The `foreachBatch` writer combined with a transactional sink (like the PostgreSQL UPSERT) helps ensure data is processed reliably. Error handling within transformations (e.g., the base64 decoding) prevents malformed data from crashing the entire pipeline.

### Data Warehousing: UPSERT Strategy

The data is loaded into the warehouse using an `INSERT ... ON CONFLICT` statement. This "UPSERT" (update or insert) approach is idempotent and handles both new records and updates to existing records gracefully. This is ideal for a CDC pipeline where both insert and update events are common.

**Warehouse Choice**: I utilized PostgreSQL as the sink for this local demonstration to ensure the reviewer can run the entire stack via Docker without requiring cloud credentials. However, because the pipeline is built on Apache Spark, switching to a production warehouse like Snowflake or BigQuery simply requires changing the writer logic to use the respective connector (e.g., `spark-snowflake` or `spark-bigquery`) without rewriting the core transformation logic.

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

The following items are planned for future development:

*   **Architecture Diagram**: Create a visual representation of the pipeline architecture.
*   **Expanded Design Rationale**: Add more detailed explanations for the design choices and trade-offs for each component (e.g., choice of CDC tool, message queue configuration).