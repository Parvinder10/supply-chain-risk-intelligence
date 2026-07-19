import os
import pytest
import sqlite3
from src.database.db_helper import get_db_connection
from src.database.seed_data import main as seed_main
from src.database.cdc_simulation import simulate_cdc
from src.spark.batch_etl import SupplyChainBatchETL

@pytest.fixture(scope="module")
def setup_environment():
    # Setup testing environment variables
    os.environ["USE_SQLITE"] = "true"
    os.environ["SQLITE_PATH"] = "/tmp/test_supply_chain.db"
    
    # Run seed script to generate databases & schema
    seed_main()
    
    yield
    
    # Teardown
    for db in ["oltp", "dwh"]:
        path = f"/tmp/supply_chain_{db}.db"
        if os.path.exists(path):
            try:
                os.remove(path)
            except Exception:
                pass

def test_seeding_results(setup_environment):
    conn = get_db_connection("oltp")
    cursor = conn.cursor()
    
    # Check that tables contain seeded data
    cursor.execute("SELECT COUNT(*) FROM oltp_suppliers")
    assert cursor.fetchone()[0] > 0
    
    cursor.execute("SELECT COUNT(*) FROM oltp_warehouses")
    assert cursor.fetchone()[0] > 0
    
    cursor.execute("SELECT COUNT(*) FROM oltp_purchase_orders")
    assert cursor.fetchone()[0] > 0
    
    conn.close()

def test_cdc_simulation(setup_environment):
    conn = get_db_connection("oltp")
    cursor = conn.cursor()
    
    # Record PO counts before
    cursor.execute("SELECT COUNT(*) FROM oltp_purchase_orders WHERE status = 'Approved'")
    approved_before = cursor.fetchone()[0]
    
    # Run CDC
    simulate_cdc()
    
    # PO counts or update counts should change or remain healthy
    cursor.execute("SELECT COUNT(*) FROM oltp_purchase_orders")
    assert cursor.fetchone()[0] > 0
    conn.close()

def test_batch_etl_execution(setup_environment):
    # Run batch ETL
    etl = SupplyChainBatchETL(run_id="TEST-ETL-RUN")
    etl.execute()
    
    # Verify DWH Silver and Gold tables are populated
    conn = get_db_connection("dwh")
    cursor = conn.cursor()
    
    # Silver check
    cursor.execute("SELECT COUNT(*) FROM silver_suppliers")
    assert cursor.fetchone()[0] > 0
    
    cursor.execute("SELECT COUNT(*) FROM silver_shipments")
    assert cursor.fetchone()[0] > 0
    
    # Gold check
    cursor.execute("SELECT COUNT(*) FROM gold_dim_suppliers")
    assert cursor.fetchone()[0] > 0
    
    cursor.execute("SELECT COUNT(*) FROM gold_fact_shipment_sla")
    assert cursor.fetchone()[0] > 0
    
    # Audit log check
    cursor.execute("SELECT COUNT(*) FROM metadata_audit_logs WHERE status = 'SUCCESS'")
    assert cursor.fetchone()[0] > 0
    
    conn.close()
