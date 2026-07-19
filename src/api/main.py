import datetime
import threading
from fastapi import FastAPI, BackgroundTasks, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from typing import List

from src.api.models import (
    HealthCheck, ShipmentDelay, InventoryHealth, 
    SupplierPerformance, AlertItem, DataLineageItem
)
from src.api.services import DataService
from src.spark.batch_etl import SupplyChainBatchETL
from src.database.cdc_simulation import simulate_cdc
from src.kafka.producer import SupplyChainProducer
from src.kafka.consumer import SupplyChainConsumer
from src.spark.streaming_gps_weather import SupplyChainStreamingETL

app = FastAPI(
    title="Supply Chain Risk Intelligence Platform API",
    description="Enterprise API for proactive logistics delay tracking, supplier risks, and inventory health.",
    version="1.0.0"
)

# Enable CORS for Power BI and web clients
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

data_service = DataService()

@app.get("/api/v1/health", response_model=HealthCheck, tags=["System"])
def health_check():
    try:
        sqlite_mode = data_service.check_sqlite()
        return HealthCheck(
            status="healthy",
            timestamp=datetime.datetime.now(),
            sqlite_mode=sqlite_mode
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Database connectivity issue: {e}")

@app.get("/api/v1/shipments/delays", response_model=List[ShipmentDelay], tags=["Analytics"])
def get_delays():
    return data_service.get_shipment_delays()

@app.get("/api/v1/inventory/health", response_model=List[InventoryHealth], tags=["Analytics"])
def get_inventory():
    return data_service.get_inventory_health()

@app.get("/api/v1/suppliers/performance", response_model=List[SupplierPerformance], tags=["Analytics"])
def get_suppliers():
    return data_service.get_supplier_performance()

@app.get("/api/v1/alerts", response_model=List[AlertItem], tags=["Monitoring"])
def get_alerts(active_only: bool = True):
    return data_service.get_alerts(active_only=active_only)

@app.get("/api/v1/lineage", response_model=List[DataLineageItem], tags=["Metadata"])
def get_lineage():
    return data_service.get_data_lineage()

# Pipeline Orchestration Webhooks

def run_etl_job():
    print("Background Trigger: Starting Batch ETL...")
    etl = SupplyChainBatchETL()
    etl.execute()
    print("Background Trigger: Batch ETL Complete.")

@app.post("/api/v1/trigger-etl", tags=["Orchestration"])
def trigger_etl(background_tasks: BackgroundTasks):
    background_tasks.add_task(run_etl_job)
    return {"status": "success", "message": "Batch ETL execution triggered in background."}

def run_cdc_job():
    print("Background Trigger: Starting CDC Simulation...")
    simulate_cdc()

@app.post("/api/v1/trigger-cdc", tags=["Orchestration"])
def trigger_cdc(background_tasks: BackgroundTasks):
    background_tasks.add_task(run_cdc_job)
    return {"status": "success", "message": "CDC Simulation triggered in background."}

def run_telemetry_job():
    print("Background Trigger: Generating IoT shipment telemetry...")
    producer = SupplyChainProducer()
    producer.generate_events()

@app.post("/api/v1/trigger-telemetry", tags=["Orchestration"])
def trigger_telemetry(background_tasks: BackgroundTasks):
    background_tasks.add_task(run_telemetry_job)
    return {"status": "success", "message": "IoT Shipment telemetry generation triggered in background."}

def run_streaming_job():
    print("Background Trigger: Parsing streaming telemetry queue...")
    consumer = SupplyChainConsumer()
    consumer.consume_streaming()
    # Also trigger Spark Streaming correlation
    stream = SupplyChainStreamingETL()
    stream.start()

@app.post("/api/v1/trigger-stream", tags=["Orchestration"])
def trigger_stream(background_tasks: BackgroundTasks):
    background_tasks.add_task(run_streaming_job)
    return {"status": "success", "message": "Streaming telemetry queue processing triggered in background."}
