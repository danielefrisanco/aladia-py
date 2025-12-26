# Real-Time ETL Pipeline with CDC

This repository contains the implementation of a real-time ETL pipeline that captures changes from a source database using Change Data Capture (CDC), processes them in real-time, and loads them into a data warehouse. This project was built as a solution to a coding challenge.

## Architecture Overview

The architecture for this pipeline is as follows:

**Source Database (PostgreSQL) -> CDC (Debezium) -> Message Queue (Kafka) -> Data Processing (Python) -> Data Warehouse (PostgreSQL)**

This setup is designed to be modular, scalable, and resilient, allowing for real-time data processing and analytics.

## Current Status

Here's what has been implemented so far:

*   **Source Database**: A PostgreSQL database is used as the data source. The schema for an `orders` table is defined in `init-db/schema.sql`.
*   **Data Simulator**: A Python script (`simulator.py`) generates continuous, random order data (new orders and status updates) to simulate a live transactional system.
*   **Docker Setup**: The entire environment, including the PostgreSQL database and the data simulator, can be orchestrated using Docker Compose, as defined in `docker-compose.yml`.
*   **Change Data Capture (CDC)**: A CDC mechanism using Debezium is implemented to capture database changes in real-time.
*   **Message Queue**: Kafka is integrated as a message queue to decouple the CDC source from the data processing engine.
*   **Data Processing Logic**: The core data transformation, cleaning, and enrichment logic is implemented using a Python script in the `pipeline/` directory. It consumes messages from Kafka, transforms the data (e.g., calculating tax, adding a high-value flag), and loads it into the data warehouse.
*   **Data Warehouse Sink**: The sink loads the processed data into a PostgreSQL data warehouse, using an `INSERT ... ON CONFLICT` (UPSERT) strategy to handle updates.

## Design Rationale

### Data Processing: Python vs. PySpark

The coding challenge suggested using a distributed data processing framework like Apache Spark (PySpark). However, for this implementation, a simple Python script using the `confluent-kafka` and `psycopg2` libraries was chosen.

*   **Simplicity and Speed of Development**: For the given scale and complexity of the transformations, a simple script is sufficient and much faster to develop and debug than a full-fledged Spark application.
*   **Resource Overhead**: A Spark cluster has a significant resource overhead, which is not justified for this use case. The current Python-based transformer is lightweight and efficient.
*   **Scalability**: While Spark is known for its scalability, the current architecture can also be scaled. The transformer service can be horizontally scaled by running multiple instances (with the same Kafka consumer group ID) to process messages in parallel.

### Data Warehousing: UPSERT Strategy

The data is loaded into the warehouse using an `INSERT ... ON CONFLICT` statement. This "UPSERT" (update or insert) approach is idempotent and handles both new records and updates to existing records gracefully. This is ideal for a CDC pipeline where both insert and update events are common.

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

This command will start the PostgreSQL database, the data simulator, Debezium, Kafka, and the Python application will start processing the data.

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

*   **Unit Tests**: Validates the transform\_order logic (tax calculation, status normalization, and high-value flagging).
    
*   **Database Integration**: Ensures the transformer can connect to and write/read from the PostgreSQL Warehouse.
    
*   **End-to-End (E2E) Flow**: Simulates a real Change Data Capture event. The test produces a Debezium-formatted message into the fullfillment.public.orders Kafka topic and verifies that the transformer correctly processes it and saves the result to the warehouse.

## TODO

The following components and features are yet to be implemented to complete the pipeline:

*   **Architecture Diagram**: Create a visual representation of the pipeline architecture.
*   **Design Rationale**: Add detailed explanations for the design choices and trade-offs for each component.