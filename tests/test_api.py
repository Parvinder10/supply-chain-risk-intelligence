import os
import pytest
from fastapi.testclient import TestClient

# Setup test variables before import
os.environ["USE_SQLITE"] = "true"
os.environ["SQLITE_PATH"] = "/tmp/test_supply_chain.db"

from src.api.main import app
from src.database.seed_data import main as seed_main
from src.spark.batch_etl import SupplyChainBatchETL

client = TestClient(app)

@pytest.fixture(scope="module", autouse=True)
def setup_db():
    # Generate seed data for API testing
    seed_main()
    # Run a quick ETL run to ensure silver/gold tables exist for queries
    etl = SupplyChainBatchETL()
    etl.execute()
    
    yield
    
    # Clean up test files
    for db in ["oltp", "dwh"]:
        path = f"/tmp/supply_chain_{db}.db"
        if os.path.exists(path):
            try:
                os.remove(path)
            except Exception:
                pass

def test_api_health():
    response = client.get("/api/v1/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "healthy"
    assert data["sqlite_mode"] is True

def test_api_shipment_delays():
    response = client.get("/api/v1/shipments/delays")
    assert response.status_code == 200
    data = response.json()
    assert isinstance(data, list)

def test_api_inventory_health():
    response = client.get("/api/v1/inventory/health")
    assert response.status_code == 200
    data = response.json()
    assert isinstance(data, list)
    if len(data) > 0:
        assert "warehouse_id" in data[0]
        assert "status" in data[0]

def test_api_supplier_performance():
    response = client.get("/api/v1/suppliers/performance")
    assert response.status_code == 200
    data = response.json()
    assert isinstance(data, list)
    if len(data) > 0:
        assert "supplier_id" in data[0]
        assert "sla_adherence_rate" in data[0]

def test_api_trigger_endpoints():
    # Test trigger endpoints return successful acceptance statuses
    triggers = ["trigger-etl", "trigger-cdc", "trigger-telemetry", "trigger-stream"]
    for t in triggers:
        response = client.post(f"/api/v1/{t}")
        assert response.status_code == 200
        assert response.json()["status"] == "success"
