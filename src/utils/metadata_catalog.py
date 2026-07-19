import os
import sqlite3
import datetime
from src.database.db_helper import get_db_connection, execute_query

class MetadataCatalog:
    def __init__(self):
        pass

    def get_job_history(self, limit=10):
        """Fetches the latest job executions."""
        conn = get_db_connection("dwh")
        is_sqlite = isinstance(conn, sqlite3.Connection)
        table = "metadata_audit_logs" if is_sqlite else "metadata.audit_logs"
        
        query = f"SELECT run_id, job_name, task_name, start_time, end_time, status, records_processed, error_message FROM {table} ORDER BY start_time DESC LIMIT {limit}"
        cursor = conn.cursor()
        cursor.execute(query)
        rows = cursor.fetchall()
        
        history = []
        for r in rows:
            if isinstance(r, dict):
                history.append(dict(r))
            else:
                history.append({
                    "run_id": r[0], "job_name": r[1], "task_name": r[2],
                    "start_time": r[3], "end_time": r[4], "status": r[5],
                    "records_processed": r[6], "error_message": r[7]
                })
        conn.close()
        return history

    def get_data_lineage(self):
        """Fetches dependency map/lineage."""
        conn = get_db_connection("dwh")
        is_sqlite = isinstance(conn, sqlite3.Connection)
        table = "metadata_data_lineage" if is_sqlite else "metadata.data_lineage"
        
        query = f"SELECT lineage_id, run_id, source_table, target_table, operation_type, fields_mapped, timestamp FROM {table} ORDER BY timestamp DESC"
        cursor = conn.cursor()
        cursor.execute(query)
        rows = cursor.fetchall()
        
        lineage = []
        for r in rows:
            if isinstance(r, dict):
                lineage.append(dict(r))
            else:
                lineage.append({
                    "lineage_id": r[0], "run_id": r[1], "source_table": r[2],
                    "target_table": r[3], "operation_type": r[4], "fields_mapped": r[5],
                    "timestamp": r[6]
                })
        conn.close()
        return lineage

    def get_data_quality_summary(self):
        """Fetches summary of recent data quality runs."""
        conn = get_db_connection("dwh")
        is_sqlite = isinstance(conn, sqlite3.Connection)
        table = "metadata_data_quality_metrics" if is_sqlite else "metadata.data_quality_metrics"
        
        query = f"SELECT metric_id, run_id, table_name, rule_name, total_records, failed_records, status, checked_at FROM {table} ORDER BY checked_at DESC LIMIT 20"
        cursor = conn.cursor()
        cursor.execute(query)
        rows = cursor.fetchall()
        
        metrics = []
        for r in rows:
            if isinstance(r, dict):
                metrics.append(dict(r))
            else:
                metrics.append({
                    "metric_id": r[0], "run_id": r[1], "table_name": r[2],
                    "rule_name": r[3], "total_records": r[4], "failed_records": r[5],
                    "status": r[6], "checked_at": r[7]
                })
        conn.close()
        return metrics

if __name__ == "__main__":
    catalog = MetadataCatalog()
    print("Job history:", catalog.get_job_history(2))
    print("Lineage mapping:", catalog.get_data_lineage())
