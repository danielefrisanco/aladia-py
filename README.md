# Real-Time ETL Pipeline with CDC

This repository contains the implementation of a real-time ETL pipeline that captures changes from a source database using Change Data Capture (CDC), processes them in real-time, and loads them into a data warehouse.

## Architecture Overview

The planned architecture for this pipeline is as follows:

**Source Database (PostgreSQL) -> CDC (Debezium) -> Message Queue (Kafka/RabbitMQ) -> Data Processing (PySpark) -> Data Warehouse**

This setup is designed to be modular, scalable, and resilient, allowing for real-time data processing and analytics.

## Current Status

Here's what has been implemented so far:

*   **Source Database**: A PostgreSQL database is used as the data source. The schema for an `orders` table is defined in `init-db/schema.sql`.
*   **Data Simulator**: A Python script (`simulator.py`) generates continuous, random order data (new orders and status updates) to simulate a live transactional system.
*   **Docker Setup**: The entire environment, including the PostgreSQL database and the data simulator, can be orchestrated using Docker Compose, as defined in `docker-compose.yml`.
*   **Change Data Capture (CDC)**: A CDC mechanism using Debezium is implemented to capture database changes in real-time.
*   **Message Queue**: Kafka is integrated as a message queue to decouple the CDC source from the data processing engine.
*   **Data Processing Logic**: The core data transformation, cleaning, and enrichment logic is implemented using PySpark in the `pipeline/transforms` directory.

*   **Data Warehouse Sink**: Implement the sink to load the processed data from Spark into a data warehouse (e.g., BigQuery, Redshift, or Snowflake).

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

This command will start the PostgreSQL database, the data simulator, Debezium, and Kafka, and the PySpark application will start processing the data.

## Check data
After starting you can check the processed data
```bash
docker exec -it warehouse-db psql -U admin -d warehouse_db -c "SELECT * FROM processed_orders ORDER BY processed_at DESC LIMIT 5;"
```

## Test

After starting in DEVELOPMENT you can run all tests
```bash
make test
```

## TODO

The following components and features are yet to be implemented to complete the pipeline:

*   **Testing**: Add unit and integration tests for the pipeline components.
*   **Architecture Diagram**: Create a visual representation of the pipeline architecture.
*   **Design Rationale**: Add detailed explanations for the design choices and trade-offs for each component.
