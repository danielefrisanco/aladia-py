CREATE TABLE IF NOT EXISTS processed_orders (
    order_id INTEGER PRIMARY KEY,
    customer_id INTEGER,
    total_amount NUMERIC(10, 2),
    tax_amount NUMERIC(10, 2),
    status VARCHAR(50),
    is_high_value BOOLEAN,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
-- Staging Table for Spark Bulk Loads
CREATE TABLE IF NOT EXISTS staging_processed_orders (
    order_id INTEGER,
    customer_id INTEGER,
    total_amount NUMERIC(10, 2),
    tax_amount NUMERIC(10, 2),
    status VARCHAR(50),
    is_high_value BOOLEAN,
    processed_at TIMESTAMP
);