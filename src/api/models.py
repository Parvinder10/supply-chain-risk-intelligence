from pydantic import BaseModel
from typing import Optional, List
from datetime import datetime

class HealthCheck(BaseModel):
    status: str
    timestamp: datetime
    sqlite_mode: bool

class ShipmentDelay(BaseModel):
    shipment_id: str
    order_id: str
    status: str
    origin: str
    destination: str
    estimated_arrival: str
    actual_arrival: Optional[str] = None
    carrier_name: str
    delay_hours: float

class InventoryHealth(BaseModel):
    warehouse_id: str
    warehouse_name: str
    location: str
    capacity: int
    current_utilization: float
    status: str  # Underutilized, Optimal, Overutilized

class SupplierPerformance(BaseModel):
    supplier_id: str
    supplier_name: str
    location: str
    risk_rating: float
    risk_category: str
    sla_adherence_rate: float
    total_shipments: int

class AlertItem(BaseModel):
    alert_id: int
    entity_type: str
    entity_id: str
    severity: str
    alert_message: str
    created_at: str
    resolved: bool

class DataLineageItem(BaseModel):
    lineage_id: int
    run_id: str
    source_table: str
    target_table: str
    operation_type: str
    fields_mapped: Optional[str] = None
    timestamp: str

class AuditLogItem(BaseModel):
    run_id: str
    job_name: str
    task_name: str
    start_time: str
    end_time: Optional[str] = None
    status: str
    records_processed: int
    error_message: Optional[str] = None
