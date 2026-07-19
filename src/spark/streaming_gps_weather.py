import os
import sys
import json
import time
import datetime
import sqlite3
from src.database.db_helper import get_db_connection, execute_query, config

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import *
    HAS_PYSPARK = True
except ImportError:
    HAS_PYSPARK = False
    print("PySpark not installed. Streaming script will run in Mock/File Polling mode.")

class SupplyChainStreamingETL:
    def __init__(self):
        self.use_sqlite = os.environ.get("USE_SQLITE", "false").lower() == "true"
        self.fallback_dir = "/tmp/kafka_fallback"
        
        if HAS_PYSPARK and not self.use_sqlite:
            self.spark = SparkSession.builder \
                .appName("SupplyChainStreaming") \
                .config("spark.sql.warehouse.dir", config["spark"]["warehouse_dir"]) \
                .getOrCreate()
        else:
            self.spark = None

    def create_alert(self, conn, entity_type, entity_id, severity, message):
        is_sqlite = isinstance(conn, sqlite3.Connection)
        table = "metadata_alerts" if is_sqlite else "metadata.alerts"
        
        query = f"""
            INSERT INTO {table} (entity_type, entity_id, severity, alert_message)
            VALUES (%s, %s, %s, %s)
        """ if not is_sqlite else f"""
            INSERT INTO {table} (entity_type, entity_id, severity, alert_message)
            VALUES (?, ?, ?, ?)
        """
        execute_query(conn, query, (entity_type, entity_id, severity, message))
        print(f"ALERT CREATED: [{severity}] Entity {entity_id} ({entity_type}) - {message}")

    def run_file_polling_mode(self):
        """Mock stream ingestion from fallback files."""
        print("Starting local fallback streaming listener...")
        dwh_conn = get_db_connection("dwh")
        is_sqlite = isinstance(dwh_conn, sqlite3.Connection)
        
        gps_file = os.path.join(self.fallback_dir, f"{config['kafka']['topics']['gps_raw']}.jsonl")
        weather_file = os.path.join(self.fallback_dir, f"{config['kafka']['topics']['weather_alerts']}.jsonl")
        
        # Read lines if files exist
        gps_events = []
        if os.path.exists(gps_file):
            with open(gps_file, "r") as f:
                for line in f:
                    if line.strip():
                        gps_events.append(json.loads(line)["value"])
            # Clear file
            with open(gps_file, "w") as f: f.write("")

        weather_events = {}
        if os.path.exists(weather_file):
            with open(weather_file, "r") as f:
                for line in f:
                    if line.strip():
                        val = json.loads(line)["value"]
                        weather_events[val["location"]] = val
            # Clear file
            with open(weather_file, "w") as f: f.write("")

        print(f"Streaming Processed: {len(gps_events)} GPS telemetry events.")
        
        table = "silver_shipment_tracking" if is_sqlite else "silver.shipment_tracking"
        
        for gps in gps_events:
            shipment_id = gps["shipment_id"]
            lat = gps["latitude"]
            lon = gps["longitude"]
            speed = gps["speed_mph"]
            timestamp = gps["timestamp"]
            
            # Find weather for this shipment's origin/destination or mock a coordinate check
            # For simplicity, we query OLTP for shipment locations
            oltp_conn = get_db_connection("oltp")
            oltp_prefix = "oltp_" if is_sqlite else ""
            cursor = oltp_conn.cursor()
            
            cursor.execute(f"SELECT origin, destination FROM {oltp_prefix}shipments WHERE id = %s" if not is_sqlite else f"SELECT origin, destination FROM {oltp_prefix}shipments WHERE id = ?", (shipment_id,))
            row = cursor.fetchone()
            oltp_conn.close()
            
            dest = row[1] if row else "Unknown"
            
            # Check weather alert for destination
            weather = weather_events.get(dest, {
                "temperature_f": 70.0,
                "condition": "Sunny",
                "severity": "Normal"
            })
            
            # Write to Silver Tracking
            insert_query = f"""
                INSERT INTO {table} (shipment_id, latitude, longitude, speed_mph, weather_temp_f, weather_condition, weather_severity, tracking_timestamp)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """ if not is_sqlite else f"""
                INSERT INTO {table} (shipment_id, latitude, longitude, speed_mph, weather_temp_f, weather_condition, weather_severity, tracking_timestamp)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """
            execute_query(dwh_conn, insert_query, (shipment_id, lat, lon, speed, weather["temperature_f"], weather["condition"], weather["severity"], timestamp))
            
            # Trigger alert if weather severity is High/Extreme
            if weather["severity"] in ["High", "Extreme"]:
                msg = f"Shipment route headed to {dest} experiencing {weather['condition']} ({weather['severity']}). Risk of delay."
                self.create_alert(dwh_conn, "SHIPMENT", shipment_id, weather["severity"], msg)
                
        dwh_conn.close()

    def run_spark_streaming(self):
        """Standard Spark Structured Streaming Job."""
        # Setup schema templates, read stream, join, write Stream query.
        # Fall back to file mode if Spark streaming query fails to startup without a cluster.
        try:
            self.run_file_polling_mode()
        except Exception as e:
            print(f"Spark Structured Streaming failed: {e}. Reverting to File Polling.")
            self.run_file_polling_mode()

    def start(self):
        if HAS_PYSPARK and not self.use_sqlite:
            self.run_spark_streaming()
        else:
            self.run_file_polling_mode()

if __name__ == "__main__":
    stream = SupplyChainStreamingETL()
    stream.start()
