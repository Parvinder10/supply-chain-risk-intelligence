import os
import json
import sqlite3
from src.database.db_helper import get_db_connection, execute_query, config

RULES_PATH = os.environ.get("DATA_QUALITY_RULES_PATH", os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(__file__))), 
    "config", 
    "data_quality_rules.json"
))

class DataQualityEngine:
    def __init__(self, run_id="BATCH-DQ"):
        self.run_id = run_id
        with open(RULES_PATH, "r") as f:
            self.rules = json.load(f)["rules"]

    def log_metric(self, conn, table_name, rule_name, total_records, failed_records, status):
        is_sqlite = isinstance(conn, sqlite3.Connection)
        table = "metadata_data_quality_metrics" if is_sqlite else "metadata.data_quality_metrics"
        
        query = f"""
            INSERT INTO {table} (run_id, table_name, rule_name, total_records, failed_records, status)
            VALUES (%s, %s, %s, %s, %s, %s)
        """ if not is_sqlite else f"""
            INSERT INTO {table} (run_id, table_name, rule_name, total_records, failed_records, status)
            VALUES (?, ?, ?, ?, ?, ?);
        """
        execute_query(conn, query, (self.run_id, table_name, rule_name, total_records, failed_records, status))

    def validate_table(self, table_name, db_target="dwh"):
        """Validates a table against its rules. Maps table_name depending on SQLite/PostgreSQL."""
        conn = get_db_connection(db_target)
        try:
            is_sqlite = isinstance(conn, sqlite3.Connection)
            
            # Mapping table names based on DB type
            actual_table_name = table_name
            if is_sqlite:
                if table_name in ["suppliers", "warehouses", "purchase_orders", "shipments"]:
                    actual_table_name = f"silver_{table_name}"
            else:
                if table_name in ["suppliers", "warehouses", "purchase_orders", "shipments"]:
                    actual_table_name = f"silver.{table_name}"

            rules_list = self.rules.get(table_name, [])
            if not rules_list:
                print(f"No data quality rules found for table: {table_name}")
                return True

            cursor = conn.cursor()
            
            # Get total records
            try:
                cursor.execute(f"SELECT COUNT(*) FROM {actual_table_name}")
                total_records = cursor.fetchone()[0]
            except Exception as e:
                print(f"Error checking record count for {actual_table_name}: {e}")
                return False

            if total_records == 0:
                print(f"Table {actual_table_name} is empty. Data quality check skipped.")
                return True

            all_passed = True

            for rule in rules_list:
                field = rule["field"]
                rule_type = rule["rule_type"]
                failed_records = 0
                
                if rule_type == "not_null":
                    check_query = f"SELECT COUNT(*) FROM {actual_table_name} WHERE {field} IS NULL"
                    cursor.execute(check_query)
                    failed_records = cursor.fetchone()[0]
                    
                elif rule_type == "range":
                    min_val = rule.get("min")
                    max_val = rule.get("max")
                    
                    if min_val is not None and max_val is not None:
                        check_query = f"SELECT COUNT(*) FROM {actual_table_name} WHERE {field} < ? OR {field} > ?" if is_sqlite else f"SELECT COUNT(*) FROM {actual_table_name} WHERE {field} < %s OR {field} > %s"
                        cursor.execute(check_query, (min_val, max_val))
                    elif min_val is not None:
                        check_query = f"SELECT COUNT(*) FROM {actual_table_name} WHERE {field} < ?" if is_sqlite else f"SELECT COUNT(*) FROM {actual_table_name} WHERE {field} < %s"
                        cursor.execute(check_query, (min_val,))
                    elif max_val is not None:
                        check_query = f"SELECT COUNT(*) FROM {actual_table_name} WHERE {field} > ?" if is_sqlite else f"SELECT COUNT(*) FROM {actual_table_name} WHERE {field} > %s"
                        cursor.execute(check_query, (max_val,))
                    
                    failed_records = cursor.fetchone()[0]
                    
                elif rule_type == "allowed_values":
                    allowed = rule["values"]
                    # Format SQL list
                    placeholders = ",".join(["?" if is_sqlite else "%s"] * len(allowed))
                    check_query = f"SELECT COUNT(*) FROM {actual_table_name} WHERE {field} NOT IN ({placeholders})"
                    cursor.execute(check_query, tuple(allowed))
                    failed_records = cursor.fetchone()[0]
                    
                status = "PASS" if failed_records == 0 else "FAIL"
                if status == "FAIL":
                    all_passed = False
                    
                self.log_metric(conn, actual_table_name, f"{field}_{rule_type}", total_records, failed_records, status)
                print(f"Data Quality: {actual_table_name}.{field} ({rule_type}) -> {status}. Failed rows: {failed_records}/{total_records}")

            return all_passed
        finally:
            conn.close()

if __name__ == "__main__":
    dq = DataQualityEngine()
    for t in ["suppliers", "warehouses", "purchase_orders", "shipments"]:
        dq.validate_table(t)
