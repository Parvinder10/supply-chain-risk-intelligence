# Supply Chain Risk Intelligence Platform

An enterprise-grade, scalable Data Engineering platform designed to proactively monitor, analyze, and alert on supply chain operations. It integrates supplier data, warehouse capacities, purchase orders, shipments, and live sensor telemetry (GPS + Weather metrics) to predict delivery delays and warehouse bottlenecks.

Developed with best practices representing data platforms at Amazon and Walmart Global Tech.

---

## 1. System Architecture

The platform uses a **Medallion Data Lakehouse Architecture** (Bronze, Silver, Gold layers) combining batch ETL processes and real-time streaming correlation.

```
+-----------------------------------------------------------------------------------+
|                                 1. SOURCE LAYER                                   |
|   +-----------------------+   +-----------------------+   +-------------------+   |
|   |   OLTP Database       |   |   IoT GPS Tracking    |   |   Weather Sensors |   |
|   |   (PostgreSQL / SQLi) |   |   (Kafka Stream)      |   |   (Kafka Stream)  |   |
+---+-----------+-----------+---+-----------+-----------+---+-----------+-----------+
                |                           |                           |
                | [Airflow batch]           | [Spark streaming]         | [Spark streaming]
                v                           v                           v
+---------------+---------------------------+---------------------------+-----------+
|                                 2. BRONZE LAYER                                   |
|   +-----------------------+   +-----------------------+   +-------------------+   |
|   |   bronze.suppliers    |   |   bronze.gps_tracking |   |   bronze.weather  |   |
+---+-----------+-----------+---+-----------+-----------+---+-----------+-----------+
                |                           |                           |
                | [Standardize & Deduplicate]                           | [Join streams]
                v                           v                           v
+---------------+---------------------------+---------------------------+-----------+
|                                 3. SILVER LAYER                                   |
|   +-----------------------+   +-----------------------+   +-------------------+   |
|   |   silver.suppliers    |   |   silver.shipments    |   |   silver.tracking |   |
+---+-----------+-----------+---+-----------+-----------+---+-----------+-----------+
                |                           |                           |
                | [Star Schema Aggregation]                             | [Alert Engine]
                v                           v                           v
+---------------+---------------------------+---------------------------+-----------+
|                                 4. GOLD LAYER (DWH)                               |
|   +---------------------------------------+   +-----------------------------------+   |
|   |   Dimension Tables                    |   |   Fact Tables                     |   |
|   |   - dim_suppliers, dim_warehouses         |   |   - fact_shipment_sla             |   |
|   |   - dim_routes, dim_calendar              |   |   - fact_inventory_health         |   |
+---+---------------------------------------+---+-----------------------------------+
                                            |
                                            v
+-------------------------------------------+---------------------------------------+
|                               5. CONSUMPTION LAYER                                |
|          +-------------------------------------------------------------+          |
|          |                  FastAPI REST Endpoints                     |          |
|          |          - Inventory Health    - Shipment Delays            |          |
|          |          - Supplier Risks      - Lineage / Quality Metrics  |          |
|          +------------------------------+------------------------------+          |
|                                         |
|                                         v
|                          Power BI Enterprise Dashboard                            |
+-----------------------------------------------------------------------------------+
```

---

## 2. Mandatory Tech Stack & Infrastructure

-   **Data Processing**: Apache Spark & PySpark (batch processing and structured streaming correlation).
-   **Workflow Orchestration**: Apache Airflow (scheduled DAG execution, dependency management).
-   **Messaging & Streaming**: Apache Kafka (high-throughput GPS telemetry and weather alerts queue).
-   **Storage**: PostgreSQL (OLTP systems + DWH Medallion layers + Airflow metadata) & Hive Metastore catalog.
-   **API Framework**: FastAPI (high-performance async REST endpoints serving Power BI metrics).
-   **DevOps & Deployment**: Docker, Docker Compose, GitHub Actions (CI/CD workflows).

---

## 3. Directory Layout

```
├── docker-compose.yml           # Multi-container orchestration
├── Dockerfile                   # Python/Java build definition
├── requirements.txt             # Project library dependencies
├── config/
│   ├── pipeline_config.yaml     # Config-driven parameters (DB, Spark, Kafka thresholds)
│   └── data_quality_rules.json  # Data Quality rules configuration (Null, Range constraints)
├── src/
│   ├── api/
│   │   ├── main.py              # FastAPI application server and background triggers
│   │   ├── models.py            # Pydantic schemas for request/response serialization
│   │   └── services.py          # Database mapping logic and business aggregates
│   ├── airflow/
│   │   └── dags/
│   │       └── supply_chain_dag.py # Orchestrator workflow DAG
│   ├── kafka/
│   │   ├── producer.py          # Sensor simulator streaming events to Kafka
│   │   └── consumer.py          # Queue ingestion service pushing valid events to Bronze
│   ├── spark/
│   │   ├── batch_etl.py         # Batch PySpark loading (Bronze -> Silver -> Gold)
│   │   └── streaming_gps_weather.py # Streaming PySpark parsing telemetry & creating weather alerts
│   ├── database/
│   │   ├── schema.sql           # PostgreSQL database schema definitions
│   │   ├── seed_data.py         # Initial master dataset generation
│   │   ├── cdc_simulation.py    # Simulates updates on OLTP tables to test CDC
│   │   └── db_helper.py         # Database connection wrapper (Postgre/SQLite fallback)
│   ├── utils/
│   │   ├── logger.py            # Structured JSON formatter logging
│   │   ├── data_quality.py      # Validation engine tracking DQ passing rates
│   │   └── metadata_catalog.py  # System execution logs & lineage directory helper
│   └── power_bi/
│       └── README.md            # Power BI specs (Relationships, Layouts, DAX code)
└── tests/
    ├── test_api.py              # Unit tests for REST API endpoints
    ├── test_etl.py              # Integration tests for seed -> cdc -> etl pipelines
    └── test_data_quality.py     # Unit tests for constraint validations
```

---

## 4. Getting Started & Deployment

### Local Desktop Environment (Self-Contained)
For rapid local validation, the codebase has a zero-config SQLite mode, meaning you do not need Kafka or Postgres installed locally to test the business logic:

1.  **Initialize Environment & Install Packages**:
    ```bash
    python -m venv .venv
    source .venv/bin/activate  # Or .venv\Scripts\activate on Windows
    pip install -r requirements.txt
    ```

2.  **Seed and Validate Initial Database**:
    ```bash
    # Set the SQLite fallback environment variable
    export USE_SQLITE=true  # On Windows PowerShell: $env:USE_SQLITE="true"
    python src/database/seed_data.py
    ```

3.  **Run CDC Update & Batch ETL Pipeline**:
    ```bash
    python src/database/cdc_simulation.py
    python src/spark/batch_etl.py
    ```

4.  **Run Telemetry & Stream Ingestion**:
    ```bash
    python src/kafka/producer.py
    python src/kafka/consumer.py
    python src/spark/streaming_gps_weather.py
    ```

5.  **Launch FastAPI REST Server**:
    ```bash
    uvicorn src.api.main:app --reload
    ```
    Open `http://localhost:8000/docs` in your browser to view the interactive OpenAPI specs.

---

## 5. Dockerized Production Deployment

To run the complete PostgreSQL, Kafka, Spark, and Airflow stack:

1.  **Build and Start Containers**:
    ```bash
    docker-compose up -d --build
    ```

2.  **Verify Services**:
    -   FastAPI Endpoint: `http://localhost:8000/docs`
    -   Spark UI: `http://localhost:8000` (or `http://localhost:8080`)
    -   Airflow Webserver: `http://localhost:8080`

---

## 6. Verification & Automated Testing

The platform is backed by a pytest suite running mock databases to test constraints:
```bash
$env:USE_SQLITE="true"
pytest tests/ -v
```
The CI/CD pipeline runs this test suite automatically on push or pull requests to the `main` branch.
