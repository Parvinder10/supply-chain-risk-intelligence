import os
import pytest
import sqlite3
import json
from src.utils.data_quality import DataQualityEngine
from src.database.db_helper import execute_query

@pytest.fixture
def temp_db():
    # Setup test sqlite database
    db_path = "/tmp/test_dq.db"
    os.environ["USE_SQLITE"] = "true"
    os.environ["SQLITE_PATH"] = db_path
    
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    
    # Create test silver_suppliers table
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS silver_suppliers (
            supplier_id TEXT PRIMARY KEY,
            supplier_name TEXT,
            location TEXT,
            risk_rating REAL,
            is_active INTEGER,
            ingested_at TIMESTAMP,
            updated_at TIMESTAMP
        )
    """)
    cursor.execute("DELETE FROM silver_suppliers")
    
    # Create test metadata table for logging dq metrics
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS metadata_data_quality_metrics (
            metric_id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT,
            table_name TEXT,
            rule_name TEXT,
            total_records INTEGER,
            failed_records INTEGER,
            status TEXT,
            checked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    cursor.execute("DELETE FROM metadata_data_quality_metrics")
    conn.commit()
    
    yield conn
    
    conn.close()
    if os.path.exists(db_path):
        os.remove(db_path)

def test_data_quality_valid_data(temp_db):
    cursor = temp_db.cursor()
    # Insert valid supplier (risk rating = 2.5 is between 1.0 and 5.0)
    cursor.execute(
        "INSERT INTO silver_suppliers (supplier_id, supplier_name, location, risk_rating) VALUES (?, ?, ?, ?)",
        ("SUP-TEST-01", "Test Supplier", "US", 2.5)
    )
    temp_db.commit()
    
    engine = DataQualityEngine(run_id="TEST-RUN-1")
    # suppliers is the table name key in data_quality_rules.json
    passed = engine.validate_table("suppliers")
    
    assert passed is True
    
    # Check if metric was logged
    cursor.execute("SELECT status, failed_records FROM metadata_data_quality_metrics WHERE rule_name = 'risk_rating_range'")
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == "PASS"
    assert row[1] == 0

def test_data_quality_invalid_data(temp_db):
    cursor = temp_db.cursor()
    # Insert invalid supplier (risk rating = 0.5 is out of range 1.0 to 5.0)
    cursor.execute(
        "INSERT INTO silver_suppliers (supplier_id, supplier_name, location, risk_rating) VALUES (?, ?, ?, ?)",
        ("SUP-TEST-02", "Bad Supplier", "CN", 0.5)
    )
    temp_db.commit()
    
    engine = DataQualityEngine(run_id="TEST-RUN-2")
    passed = engine.validate_table("suppliers")
    
    assert passed is False
    
    # Check if metric failure was logged
    cursor.execute("SELECT status, failed_records FROM metadata_data_quality_metrics WHERE rule_name = 'risk_rating_range'")
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == "FAIL"
    assert row[1] == 1
