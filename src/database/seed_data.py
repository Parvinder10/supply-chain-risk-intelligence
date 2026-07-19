import datetime
import random
import uuid
import sqlite3
from src.database.db_helper import get_db_connection, execute_query, execute_batch

SUPPLIERS = [
    ("SUP001", "Global Logistics Corp", "Shanghai, CN", "contact@globalog.com", 2.1),
    ("SUP002", "EuroTrans Logistics", "Hamburg, DE", "info@eurotrans.de", 1.5),
    ("SUP003", "Apex Supply Co", "Chicago, US", "sales@apexsupply.com", 3.4),
    ("SUP004", "Pacific Rim Shipping", "Tokyo, JP", "support@pacrim.jp", 4.2),
    ("SUP005", "Andes Agri-Group", "Santiago, CL", "trade@andesagri.cl", 2.8)
]

WAREHOUSES = [
    ("WH001", "DFW Fulfillment Center", "Dallas, TX", 500000, 75.5),
    ("WH002", "ORD Distribution Hub", "Chicago, IL", 750000, 88.2),
    ("WH003", "LAX Gateway Warehouse", "Los Angeles, CA", 600000, 92.1),
    ("WH004", "ATL Logistics Facility", "Atlanta, GA", 450000, 62.0)
]

ITEMS = [
    ("Semiconductors", 12.50),
    ("Lithium Batteries", 45.00),
    ("Automotive Parts", 150.00),
    ("Cold Chain Pharma", 320.00),
    ("Consumer Electronics", 95.00),
    ("Industrial Steel", 800.00)
]

CARRIERS = ["FedEx", "DHL", "UPS", "Maersk", "CMA CGM"]
STATUSES = ["Pending", "Approved", "Shipped", "Delivered", "Cancelled"]

def init_sqlite_schema(conn):
    """Initializes schema in SQLite if we are running in SQLite mode."""
    print("Initializing SQLite Schema...")
    schema_sql = """
    -- SQLite equivalent schemas (no nested schema syntax, tables prefixed)
    CREATE TABLE IF NOT EXISTS oltp_suppliers (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        location TEXT NOT NULL,
        contact TEXT,
        risk_rating REAL,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS oltp_warehouses (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        location TEXT NOT NULL,
        capacity INTEGER,
        current_utilization REAL,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS oltp_purchase_orders (
        id TEXT PRIMARY KEY,
        supplier_id TEXT REFERENCES oltp_suppliers(id),
        order_date TEXT NOT NULL,
        expected_delivery TEXT NOT NULL,
        status TEXT NOT NULL,
        total_amount REAL NOT NULL,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS oltp_order_items (
        id TEXT PRIMARY KEY,
        order_id TEXT REFERENCES oltp_purchase_orders(id),
        item_name TEXT NOT NULL,
        quantity INTEGER,
        unit_price REAL,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS oltp_shipments (
        id TEXT PRIMARY KEY,
        order_id TEXT REFERENCES oltp_purchase_orders(id),
        status TEXT NOT NULL,
        origin TEXT NOT NULL,
        destination TEXT NOT NULL,
        estimated_arrival TEXT NOT NULL,
        actual_arrival TEXT,
        carrier_name TEXT NOT NULL,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    -- DWH tables
    CREATE TABLE IF NOT EXISTS bronze_suppliers (
        id TEXT, raw_data TEXT, ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP, source_system TEXT
    );
    CREATE TABLE IF NOT EXISTS bronze_warehouses (
        id TEXT, raw_data TEXT, ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP, source_system TEXT
    );
    CREATE TABLE IF NOT EXISTS bronze_purchase_orders (
        id TEXT, raw_data TEXT, ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP, source_system TEXT
    );
    CREATE TABLE IF NOT EXISTS bronze_shipments (
        id TEXT, raw_data TEXT, ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP, source_system TEXT
    );
    CREATE TABLE IF NOT EXISTS bronze_gps_tracking (
        shipment_id TEXT, raw_data TEXT, ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP, source_system TEXT
    );
    CREATE TABLE IF NOT EXISTS bronze_weather_alerts (
        location TEXT, raw_data TEXT, ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP, source_system TEXT
    );

    CREATE TABLE IF NOT EXISTS silver_suppliers (
        supplier_id TEXT PRIMARY KEY, supplier_name TEXT, location TEXT, risk_rating REAL, is_active INTEGER, ingested_at TIMESTAMP, updated_at TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS silver_warehouses (
        warehouse_id TEXT PRIMARY KEY, warehouse_name TEXT, location TEXT, capacity INTEGER, current_utilization REAL, is_active INTEGER, ingested_at TIMESTAMP, updated_at TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS silver_purchase_orders (
        order_id TEXT PRIMARY KEY, supplier_id TEXT, order_date TEXT, expected_delivery TEXT, status TEXT, total_amount REAL, ingested_at TIMESTAMP, updated_at TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS silver_shipments (
        shipment_id TEXT PRIMARY KEY, order_id TEXT, status TEXT, origin TEXT, destination TEXT, estimated_arrival TEXT, actual_arrival TEXT, carrier_name TEXT, delay_hours REAL, ingested_at TIMESTAMP, updated_at TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS silver_shipment_tracking (
        tracking_id INTEGER PRIMARY KEY AUTOINCREMENT, shipment_id TEXT, latitude REAL, longitude REAL, speed_mph REAL, weather_temp_f REAL, weather_condition TEXT, weather_severity TEXT, tracking_timestamp TEXT, ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );

    CREATE TABLE IF NOT EXISTS gold_dim_suppliers (
        supplier_key INTEGER PRIMARY KEY AUTOINCREMENT, supplier_id TEXT, supplier_name TEXT, location TEXT, risk_rating REAL, risk_category TEXT
    );
    CREATE TABLE IF NOT EXISTS gold_dim_warehouses (
        warehouse_key INTEGER PRIMARY KEY AUTOINCREMENT, warehouse_id TEXT, warehouse_name TEXT, location TEXT, capacity INTEGER
    );
    CREATE TABLE IF NOT EXISTS gold_dim_routes (
        route_key INTEGER PRIMARY KEY AUTOINCREMENT, origin TEXT, destination TEXT, distance_miles REAL
    );
    CREATE TABLE IF NOT EXISTS gold_dim_calendar (
        date_key INTEGER PRIMARY KEY, date TEXT, day INTEGER, month INTEGER, year INTEGER, quarter INTEGER, day_name TEXT, is_weekend INTEGER
    );
    CREATE TABLE IF NOT EXISTS gold_fact_inventory_health (
        inventory_health_key INTEGER PRIMARY KEY AUTOINCREMENT, warehouse_key INTEGER REFERENCES gold_dim_warehouses(warehouse_key), date_key INTEGER REFERENCES gold_dim_calendar(date_key), capacity INTEGER, utilized_capacity REAL, utilization_percentage REAL, utilization_category TEXT
    );
    CREATE TABLE IF NOT EXISTS gold_fact_shipment_sla (
        shipment_sla_key INTEGER PRIMARY KEY AUTOINCREMENT, shipment_id TEXT, supplier_key INTEGER REFERENCES gold_dim_suppliers(supplier_key), route_key INTEGER REFERENCES gold_dim_routes(route_key), scheduled_date_key INTEGER REFERENCES gold_dim_calendar(date_key), actual_date_key INTEGER REFERENCES gold_dim_calendar(date_key), carrier_name TEXT, delay_hours REAL, is_delayed INTEGER, sla_adhered INTEGER
    );
    CREATE TABLE IF NOT EXISTS gold_fact_route_efficiency (
        route_efficiency_key INTEGER PRIMARY KEY AUTOINCREMENT, route_key INTEGER REFERENCES gold_dim_routes(route_key), shipment_id TEXT, average_speed_mph REAL, weather_alert_count INTEGER, risk_score REAL
    );

    CREATE TABLE IF NOT EXISTS metadata_audit_logs (
        run_id TEXT PRIMARY KEY, job_name TEXT, task_name TEXT, start_time TIMESTAMP, end_time TIMESTAMP, status TEXT, records_processed INTEGER, error_message TEXT
    );
    CREATE TABLE IF NOT EXISTS metadata_data_lineage (
        lineage_id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, source_table TEXT, target_table TEXT, operation_type TEXT, fields_mapped TEXT, timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS metadata_data_quality_metrics (
        metric_id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, table_name TEXT, rule_name TEXT, total_records INTEGER, failed_records INTEGER, status TEXT, checked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    CREATE TABLE IF NOT EXISTS metadata_alerts (
        alert_id INTEGER PRIMARY KEY AUTOINCREMENT, entity_type TEXT, entity_id TEXT, severity TEXT, alert_message TEXT, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, resolved INTEGER DEFAULT 0, resolved_at TIMESTAMP
    );
    """
    for query in schema_sql.strip().split(";"):
        if query.strip():
            conn.execute(query.strip())
    conn.commit()

def seed_oltp_data(conn):
    """Seeds the OLTP database tables."""
    print("Seeding OLTP tables...")
    is_sqlite = isinstance(conn, sqlite3.Connection)
    prefix = "" if not is_sqlite else "oltp_"

    # 1. Suppliers
    supplier_query = f"""
        INSERT INTO {prefix}suppliers (id, name, location, contact, risk_rating)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (id) DO UPDATE SET risk_rating = EXCLUDED.risk_rating;
    """ if not is_sqlite else f"""
        INSERT OR REPLACE INTO {prefix}suppliers (id, name, location, contact, risk_rating)
        VALUES (?, ?, ?, ?, ?);
    """
    execute_batch(conn, supplier_query, SUPPLIERS)

    # 2. Warehouses
    warehouse_query = f"""
        INSERT INTO {prefix}warehouses (id, name, location, capacity, current_utilization)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (id) DO UPDATE SET current_utilization = EXCLUDED.current_utilization;
    """ if not is_sqlite else f"""
        INSERT OR REPLACE INTO {prefix}warehouses (id, name, location, capacity, current_utilization)
        VALUES (?, ?, ?, ?, ?);
    """
    execute_batch(conn, warehouse_query, WAREHOUSES)

    # 3. Purchase Orders, Items, Shipments
    today = datetime.date.today()
    orders = []
    order_items = []
    shipments = []

    for i in range(1, 31):
        order_id = f"PO{i:03d}"
        supplier = random.choice(SUPPLIERS)
        order_date = today - datetime.timedelta(days=random.randint(1, 20))
        expected_delivery = order_date + datetime.timedelta(days=random.randint(5, 10))
        status = random.choice(STATUSES)
        
        # Calculate amount from items
        num_items = random.randint(1, 3)
        po_total = 0.0
        for j in range(num_items):
            item_name, unit_price = random.choice(ITEMS)
            qty = random.randint(10, 100)
            item_id = f"OI{i:03d}{j}"
            po_total += qty * unit_price
            order_items.append((item_id, order_id, item_name, qty, unit_price))
            
        orders.append((order_id, supplier[0], order_date, expected_delivery, status, po_total))

        # Shipments for Shipped or Delivered orders
        if status in ["Shipped", "Delivered", "Delayed"]:
            shipment_id = f"SH{i:03d}"
            origin = supplier[2]
            dest_wh = random.choice(WAREHOUSES)
            destination = dest_wh[2]
            
            est_arrival = datetime.datetime.combine(expected_delivery, datetime.time(12, 0))
            if status == "Delivered":
                act_arrival = est_arrival + datetime.timedelta(hours=random.randint(-12, 12))
            else:
                act_arrival = None
                
            carrier = random.choice(CARRIERS)
            shipments.append((shipment_id, order_id, "In Transit" if status == "Shipped" else status, origin, destination, est_arrival, act_arrival, carrier))

    # Insert Orders
    po_query = f"""
        INSERT INTO {prefix}purchase_orders (id, supplier_id, order_date, expected_delivery, status, total_amount)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (id) DO NOTHING;
    """ if not is_sqlite else f"""
        INSERT OR IGNORE INTO {prefix}purchase_orders (id, supplier_id, order_date, expected_delivery, status, total_amount)
        VALUES (?, ?, ?, ?, ?, ?);
    """
    execute_batch(conn, po_query, [(o[0], o[1], str(o[2]), str(o[3]), o[4], o[5]) for o in orders])

    # Insert Items
    items_query = f"""
        INSERT INTO {prefix}order_items (id, order_id, item_name, quantity, unit_price)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (id) DO NOTHING;
    """ if not is_sqlite else f"""
        INSERT OR IGNORE INTO {prefix}order_items (id, order_id, item_name, quantity, unit_price)
        VALUES (?, ?, ?, ?, ?);
    """
    execute_batch(conn, items_query, order_items)

    # Insert Shipments
    shipment_query = f"""
        INSERT INTO {prefix}shipments (id, order_id, status, origin, destination, estimated_arrival, actual_arrival, carrier_name)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (id) DO NOTHING;
    """ if not is_sqlite else f"""
        INSERT OR IGNORE INTO {prefix}shipments (id, order_id, status, origin, destination, estimated_arrival, actual_arrival, carrier_name)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?);
    """
    execute_batch(conn, shipment_query, [(s[0], s[1], s[2], s[3], s[4], str(s[5]), str(s[6]) if s[6] else None, s[7]) for s in shipments])

    print("OLTP Seeding complete!")

def seed_calendar_dim(conn):
    """Populates the gold_dim_calendar table with dates for the current year."""
    print("Seeding Calendar Dimension...")
    is_sqlite = isinstance(conn, sqlite3.Connection)
    prefix = "" if not is_sqlite else "gold_"
    
    start_date = datetime.date(2026, 1, 1)
    dates = []
    for d in range(365):
        curr = start_date + datetime.timedelta(days=d)
        date_key = int(curr.strftime("%Y%m%d"))
        day = curr.day
        month = curr.month
        year = curr.year
        quarter = (month - 1) // 3 + 1
        day_name = curr.strftime("%A")
        is_weekend = 1 if curr.weekday() >= 5 else 0
        dates.append((date_key, str(curr), day, month, year, quarter, day_name, is_weekend))
        
    cal_query = f"""
        INSERT INTO {prefix}dim_calendar (date_key, date, day, month, year, quarter, day_name, is_weekend)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (date_key) DO NOTHING;
    """ if not is_sqlite else f"""
        INSERT OR IGNORE INTO {prefix}dim_calendar (date_key, date, day, month, year, quarter, day_name, is_weekend)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?);
    """
    execute_batch(conn, cal_query, dates)
    print("Calendar Dimension seeded!")

def main():
    # Targets both OLTP and DWH for seeding purposes
    for target in ["oltp", "dwh"]:
        conn = get_db_connection(target)
        if isinstance(conn, sqlite3.Connection):
            init_sqlite_schema(conn)
        
        if target == "oltp":
            seed_oltp_data(conn)
        elif target == "dwh":
            seed_calendar_dim(conn)
        conn.close()

if __name__ == "__main__":
    main()
