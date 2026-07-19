import sys
import os
from datetime import datetime, timedelta

# Ensure src is in python path
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    from airflow.operators.empty import EmptyOperator
except ImportError:
    # Fallback/mock class for Airflow if not running in Airflow server environment
    class EmptyOperator:
        def __init__(self, task_id, **kwargs):
            self.task_id = task_id
    class PythonOperator:
        def __init__(self, task_id, python_callable, **kwargs):
            self.task_id = task_id
            self.python_callable = python_callable
    class DAG:
        def __init__(self, dag_id, default_args=None, schedule_interval=None, **kwargs):
            self.dag_id = dag_id

from src.database.db_helper import get_db_connection
from src.database.cdc_simulation import simulate_cdc
from src.spark.batch_etl import SupplyChainBatchETL
from src.utils.data_quality import DataQualityEngine
from src.utils.metadata_catalog import MetadataCatalog

default_args = {
    'owner': 'principal_data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email': ['supply-chain-alerts@enterprise.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

# Define DAG (runs every 30 minutes)
dag = DAG(
    'supply_chain_risk_intelligence',
    default_args=default_args,
    description='Orchestrates the incremental ingestion, Medallion DWH transformation, and Data Quality checking.',
    schedule_interval='*/30 * * * *',
    catchup=False,
    max_active_runs=1
)

def task_db_check():
    """Verify connections to OLTP and DWH databases."""
    for db in ["oltp", "dwh"]:
        conn = get_db_connection(db)
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        val = cursor.fetchone()
        conn.close()
        print(f"Database check for '{db}' returned: {val}")

def task_cdc_simulation():
    """Simulates real-world changes occurring on the OLTP database."""
    simulate_cdc()

def task_batch_etl():
    """Runs the Batch ETL Spark/SQLite pipeline converting Bronze -> Silver -> Gold."""
    etl = SupplyChainBatchETL()
    etl.execute()

def task_data_quality():
    """Validates data constraints and logs metadata quality reports."""
    dq = DataQualityEngine()
    tables = ["suppliers", "warehouses", "purchase_orders", "shipments"]
    all_passed = True
    for table in tables:
        passed = dq.validate_table(table)
        if not passed:
            all_passed = False
            
    if not all_passed:
        raise ValueError("Data quality validations failed! Review data_quality_metrics tables.")

# Define Airflow Operators
try:
    check_db = PythonOperator(
        task_id='check_database_connections',
        python_callable=task_db_check,
        dag=dag
    )

    trigger_cdc = PythonOperator(
        task_id='simulate_cdc_updates',
        python_callable=task_cdc_simulation,
        dag=dag
    )

    run_etl = PythonOperator(
        task_id='execute_spark_batch_etl',
        python_callable=task_batch_etl,
        dag=dag
    )

    run_dq = PythonOperator(
        task_id='validate_data_quality_rules',
        python_callable=task_data_quality,
        dag=dag
    )

    pipeline_completed = EmptyOperator(
        task_id='pipeline_completed',
        dag=dag
    )

    # Establish dependency graph
    check_db >> trigger_cdc >> run_etl >> run_dq >> pipeline_completed

except Exception as e:
    # When importing DAG outside of airflow environment
    print(f"Warning: Airflow operators not fully bound due to missing server libraries ({e})")
