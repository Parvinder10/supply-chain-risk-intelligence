-- Supply Chain Risk Intelligence Platform SQL Schema
-- Target: PostgreSQL

CREATE SCHEMA IF NOT EXISTS oltp;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS metadata;

-- ==========================================
-- 1. OLTP Source Schema
-- ==========================================

CREATE TABLE IF NOT EXISTS oltp.suppliers (
    id VARCHAR(50) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    location VARCHAR(255) NOT NULL,
    contact VARCHAR(100),
    risk_rating DECIMAL(3, 2) CHECK (risk_rating BETWEEN 1.0 AND 5.0),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS oltp.warehouses (
    id VARCHAR(50) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    location VARCHAR(255) NOT NULL,
    capacity INT CHECK (capacity > 0),
    current_utilization DECIMAL(5, 2) CHECK (current_utilization BETWEEN 0.0 AND 100.0),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS oltp.purchase_orders (
    id VARCHAR(50) PRIMARY KEY,
    supplier_id VARCHAR(50) REFERENCES oltp.suppliers(id),
    order_date DATE NOT NULL,
    expected_delivery DATE NOT NULL,
    status VARCHAR(50) NOT NULL, -- Pending, Approved, Shipped, Delivered, Cancelled
    total_amount DECIMAL(15, 2) NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS oltp.order_items (
    id VARCHAR(50) PRIMARY KEY,
    order_id VARCHAR(50) REFERENCES oltp.purchase_orders(id),
    item_name VARCHAR(255) NOT NULL,
    quantity INT CHECK (quantity > 0),
    unit_price DECIMAL(15, 2) CHECK (unit_price > 0),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS oltp.shipments (
    id VARCHAR(50) PRIMARY KEY,
    order_id VARCHAR(50) REFERENCES oltp.purchase_orders(id),
    status VARCHAR(50) NOT NULL, -- In Transit, Delayed, Delivered, Scheduled, Cancelled
    origin VARCHAR(255) NOT NULL,
    destination VARCHAR(255) NOT NULL,
    estimated_arrival TIMESTAMP NOT NULL,
    actual_arrival TIMESTAMP,
    carrier_name VARCHAR(255) NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ==========================================
-- 2. Bronze Schema (Raw Data Ingestion)
-- ==========================================

CREATE TABLE IF NOT EXISTS bronze.suppliers (
    id VARCHAR(50),
    raw_data JSONB NOT NULL,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_system VARCHAR(100) DEFAULT 'oltp_db'
);

CREATE TABLE IF NOT EXISTS bronze.warehouses (
    id VARCHAR(50),
    raw_data JSONB NOT NULL,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_system VARCHAR(100) DEFAULT 'oltp_db'
);

CREATE TABLE IF NOT EXISTS bronze.purchase_orders (
    id VARCHAR(50),
    raw_data JSONB NOT NULL,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_system VARCHAR(100) DEFAULT 'oltp_db'
);

CREATE TABLE IF NOT EXISTS bronze.shipments (
    id VARCHAR(50),
    raw_data JSONB NOT NULL,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_system VARCHAR(100) DEFAULT 'oltp_db'
);

CREATE TABLE IF NOT EXISTS bronze.gps_tracking (
    shipment_id VARCHAR(50),
    raw_data JSONB NOT NULL,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_system VARCHAR(100) DEFAULT 'kafka_streaming'
);

CREATE TABLE IF NOT EXISTS bronze.weather_alerts (
    location VARCHAR(255),
    raw_data JSONB NOT NULL,
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_system VARCHAR(100) DEFAULT 'kafka_streaming'
);

-- ==========================================
-- 3. Silver Schema (Cleaned & Standardized)
-- ==========================================

CREATE TABLE IF NOT EXISTS silver.suppliers (
    supplier_id VARCHAR(50) PRIMARY KEY,
    supplier_name VARCHAR(255) NOT NULL,
    location VARCHAR(255) NOT NULL,
    risk_rating DECIMAL(3, 2),
    is_active BOOLEAN DEFAULT TRUE,
    ingested_at TIMESTAMP,
    updated_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.warehouses (
    warehouse_id VARCHAR(50) PRIMARY KEY,
    warehouse_name VARCHAR(255) NOT NULL,
    location VARCHAR(255) NOT NULL,
    capacity INT,
    current_utilization DECIMAL(5, 2),
    is_active BOOLEAN DEFAULT TRUE,
    ingested_at TIMESTAMP,
    updated_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.purchase_orders (
    order_id VARCHAR(50) PRIMARY KEY,
    supplier_id VARCHAR(50),
    order_date DATE,
    expected_delivery DATE,
    status VARCHAR(50),
    total_amount DECIMAL(15, 2),
    ingested_at TIMESTAMP,
    updated_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.shipments (
    shipment_id VARCHAR(50) PRIMARY KEY,
    order_id VARCHAR(50),
    status VARCHAR(50),
    origin VARCHAR(255),
    destination VARCHAR(255),
    estimated_arrival TIMESTAMP,
    actual_arrival TIMESTAMP,
    carrier_name VARCHAR(255),
    delay_hours DECIMAL(10, 2) DEFAULT 0.0,
    ingested_at TIMESTAMP,
    updated_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS silver.shipment_tracking (
    tracking_id SERIAL PRIMARY KEY,
    shipment_id VARCHAR(50),
    latitude DECIMAL(9, 6),
    longitude DECIMAL(9, 6),
    speed_mph DECIMAL(5, 2),
    weather_temp_f DECIMAL(5, 2),
    weather_condition VARCHAR(100),
    weather_severity VARCHAR(50), -- Normal, Medium, High, Extreme
    tracking_timestamp TIMESTAMP,
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ==========================================
-- 4. Gold Schema (Analytical Star Schema)
-- ==========================================

CREATE TABLE IF NOT EXISTS gold.dim_suppliers (
    supplier_key SERIAL PRIMARY KEY,
    supplier_id VARCHAR(50) NOT NULL,
    supplier_name VARCHAR(255) NOT NULL,
    location VARCHAR(255),
    risk_rating DECIMAL(3, 2),
    risk_category VARCHAR(50) -- Low, Medium, High
);

CREATE TABLE IF NOT EXISTS gold.dim_warehouses (
    warehouse_key SERIAL PRIMARY KEY,
    warehouse_id VARCHAR(50) NOT NULL,
    warehouse_name VARCHAR(255) NOT NULL,
    location VARCHAR(255),
    capacity INT
);

CREATE TABLE IF NOT EXISTS gold.dim_routes (
    route_key SERIAL PRIMARY KEY,
    origin VARCHAR(255) NOT NULL,
    destination VARCHAR(255) NOT NULL,
    distance_miles DECIMAL(10, 2)
);

CREATE TABLE IF NOT EXISTS gold.dim_calendar (
    date_key INT PRIMARY KEY, -- YYYYMMDD
    date DATE NOT NULL,
    day INT,
    month INT,
    year INT,
    quarter INT,
    day_name VARCHAR(10),
    is_weekend BOOLEAN
);

CREATE TABLE IF NOT EXISTS gold.fact_inventory_health (
    inventory_health_key SERIAL PRIMARY KEY,
    warehouse_key INT REFERENCES gold.dim_warehouses(warehouse_key),
    date_key INT REFERENCES gold.dim_calendar(date_key),
    capacity INT,
    utilized_capacity DECIMAL(15, 2),
    utilization_percentage DECIMAL(5, 2),
    utilization_category VARCHAR(50) -- Underutilized, Optimal, Overutilized
);

CREATE TABLE IF NOT EXISTS gold.fact_shipment_sla (
    shipment_sla_key SERIAL PRIMARY KEY,
    shipment_id VARCHAR(50) NOT NULL,
    supplier_key INT REFERENCES gold.dim_suppliers(supplier_key),
    route_key INT REFERENCES gold.dim_routes(route_key),
    scheduled_date_key INT REFERENCES gold.dim_calendar(date_key),
    actual_date_key INT REFERENCES gold.dim_calendar(date_key),
    carrier_name VARCHAR(255),
    delay_hours DECIMAL(10, 2),
    is_delayed BOOLEAN,
    sla_adhered BOOLEAN
);

CREATE TABLE IF NOT EXISTS gold.fact_route_efficiency (
    route_efficiency_key SERIAL PRIMARY KEY,
    route_key INT REFERENCES gold.dim_routes(route_key),
    shipment_id VARCHAR(50) NOT NULL,
    average_speed_mph DECIMAL(5, 2),
    weather_alert_count INT,
    risk_score DECIMAL(5, 2) -- Calculated based on delay and weather risk
);

-- ==========================================
-- 5. Metadata, Audit & Alerting Tables
-- ==========================================

CREATE TABLE IF NOT EXISTS metadata.audit_logs (
    run_id VARCHAR(100) PRIMARY KEY,
    job_name VARCHAR(255) NOT NULL,
    task_name VARCHAR(255) NOT NULL,
    start_time TIMESTAMP NOT NULL,
    end_time TIMESTAMP,
    status VARCHAR(50) NOT NULL, -- STARTED, SUCCESS, FAILED
    records_processed INT DEFAULT 0,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS metadata.data_lineage (
    lineage_id SERIAL PRIMARY KEY,
    run_id VARCHAR(100),
    source_table VARCHAR(255) NOT NULL,
    target_table VARCHAR(255) NOT NULL,
    operation_type VARCHAR(50) NOT NULL, -- INGEST, TRANSFORM, AGGREGATE
    fields_mapped TEXT,
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS metadata.data_quality_metrics (
    metric_id SERIAL PRIMARY KEY,
    run_id VARCHAR(100),
    table_name VARCHAR(255) NOT NULL,
    rule_name VARCHAR(255) NOT NULL,
    total_records INT NOT NULL,
    failed_records INT NOT NULL,
    status VARCHAR(50) NOT NULL, -- PASS, FAIL
    checked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS metadata.alerts (
    alert_id SERIAL PRIMARY KEY,
    entity_type VARCHAR(50) NOT NULL, -- SHIPMENT, WAREHOUSE, SUPPLIER
    entity_id VARCHAR(50) NOT NULL,
    severity VARCHAR(50) NOT NULL, -- Low, Medium, High, Extreme
    alert_message TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    resolved BOOLEAN DEFAULT FALSE,
    resolved_at TIMESTAMP
);
