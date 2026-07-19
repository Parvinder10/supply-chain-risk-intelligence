import time
import json
import os
import sqlite3
import datetime
from kafka import KafkaConsumer, KafkaProducer
from src.database.db_helper import get_db_connection, execute_query

# Load config
from src.database.db_helper import config

BOOTSTRAP_SERVERS = config["kafka"]["bootstrap_servers"]
GPS_TOPIC = config["kafka"]["topics"]["gps_raw"]
WEATHER_TOPIC = config["kafka"]["topics"]["weather_alerts"]
DLQ_TOPIC = config["kafka"]["topics"]["dlq"]

class SupplyChainConsumer:
    def __init__(self):
        self.consumer = None
        self.producer = None
        self.use_fallback = False
        self.fallback_dir = "/tmp/kafka_fallback"
        
        # Fast socket connectivity check to avoid blocking on library constructor
        import socket
        kafka_host = BOOTSTRAP_SERVERS.split(":")[0]
        kafka_port = int(BOOTSTRAP_SERVERS.split(":")[1]) if ":" in BOOTSTRAP_SERVERS else 9092
        
        kafka_available = False
        try:
            with socket.create_connection((kafka_host, kafka_port), timeout=1.0):
                kafka_available = True
        except Exception:
            kafka_available = False
            
        if not kafka_available:
            print(f"Warning: Kafka broker not listening at {BOOTSTRAP_SERVERS}. Instantly falling back to file directory {self.fallback_dir}.")
            self.use_fallback = True
            os.makedirs(self.fallback_dir, exist_ok=True)
            return

        try:
            self.consumer = KafkaConsumer(
                GPS_TOPIC, WEATHER_TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                group_id='supply-chain-group',
                consumer_timeout_ms=3000
            )
            self.producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            print("Successfully connected Kafka consumer/producer.")
        except Exception as e:
            print(f"Warning: Kafka not available ({e}). Using local fallback reader from {self.fallback_dir}.")
            self.use_fallback = True
            os.makedirs(self.fallback_dir, exist_ok=True)

    def route_to_dlq(self, topic, raw_payload, error_msg):
        """Sends corrupted or invalid messages to DLQ."""
        dlq_event = {
            "original_topic": topic,
            "payload": raw_payload,
            "error": error_msg,
            "failed_at": str(datetime.datetime.now())
        }
        
        if self.use_fallback:
            dlq_path = os.path.join(self.fallback_dir, f"{DLQ_TOPIC}.jsonl")
            with open(dlq_path, "a") as f:
                f.write(json.dumps(dlq_event) + "\n")
            print(f"DLQ (Fallback): Logged schema error on {topic} -> {error_msg}")
        else:
            self.producer.send(DLQ_TOPIC, value=dlq_event)
            self.producer.flush()
            print(f"DLQ: Routed invalid message from {topic} to DLQ.")

    def validate_gps(self, data):
        required = ["shipment_id", "latitude", "longitude", "speed_mph", "timestamp"]
        for field in required:
            if field not in data:
                raise ValueError(f"Missing required field: {field}")
        # Range checks
        if not (-90 <= float(data["latitude"]) <= 90):
            raise ValueError(f"Invalid latitude range: {data['latitude']}")
        if not (-180 <= float(data["longitude"]) <= 180):
            raise ValueError(f"Invalid longitude range: {data['longitude']}")
        if float(data["speed_mph"]) < 0:
            raise ValueError(f"Negative speed: {data['speed_mph']}")

    def validate_weather(self, data):
        required = ["location", "temperature_f", "condition", "severity", "timestamp"]
        for field in required:
            if field not in data:
                raise ValueError(f"Missing required field: {field}")
        if data["severity"] not in ["Normal", "Medium", "High", "Extreme"]:
            raise ValueError(f"Unknown weather severity: {data['severity']}")

    def insert_gps_bronze(self, conn, shipment_id, data):
        is_sqlite = isinstance(conn, sqlite3.Connection)
        table = "bronze_gps_tracking" if is_sqlite else "bronze.gps_tracking"
        
        query = f"""
            INSERT INTO {table} (shipment_id, raw_data, ingestion_timestamp, source_system)
            VALUES (%s, %s, %s, 'kafka_streaming')
        """ if not is_sqlite else f"""
            INSERT INTO {table} (shipment_id, raw_data, ingestion_timestamp, source_system)
            VALUES (?, ?, ?, 'kafka_streaming')
        """
        
        # Retry mechanism (3 attempts)
        for attempt in range(3):
            try:
                execute_query(conn, query, (shipment_id, json.dumps(data), str(datetime.datetime.now())))
                return True
            except Exception as e:
                print(f"Database insertion retry {attempt+1}/3 failed for GPS: {e}")
                time.sleep(1)
        raise RuntimeError("Failed to insert GPS to DWH after 3 retries.")

    def insert_weather_bronze(self, conn, location, data):
        is_sqlite = isinstance(conn, sqlite3.Connection)
        table = "bronze_weather_alerts" if is_sqlite else "bronze.weather_alerts"
        
        query = f"""
            INSERT INTO {table} (location, raw_data, ingestion_timestamp, source_system)
            VALUES (%s, %s, %s, 'kafka_streaming')
        """ if not is_sqlite else f"""
            INSERT INTO {table} (location, raw_data, ingestion_timestamp, source_system)
            VALUES (?, ?, ?, 'kafka_streaming')
        """
        
        for attempt in range(3):
            try:
                execute_query(conn, query, (location, json.dumps(data), str(datetime.datetime.now())))
                return True
            except Exception as e:
                print(f"Database insertion retry {attempt+1}/3 failed for Weather: {e}")
                time.sleep(1)
        raise RuntimeError("Failed to insert Weather to DWH after 3 retries.")

    def process_message(self, conn, topic, key, value):
        try:
            if topic == GPS_TOPIC:
                self.validate_gps(value)
                shipment_id = value["shipment_id"]
                self.insert_gps_bronze(conn, shipment_id, value)
                print(f"Consumer: Processed and loaded GPS for shipment {shipment_id} to Bronze.")
            elif topic == WEATHER_TOPIC:
                self.validate_weather(value)
                location = value["location"]
                self.insert_weather_bronze(conn, location, value)
                print(f"Consumer: Processed and loaded Weather for {location} to Bronze.")
        except Exception as e:
            self.route_to_dlq(topic, value, str(e))

    def consume_streaming(self):
        conn = get_db_connection("dwh")
        
        if self.use_fallback:
            print("Reading from local fallback directories...")
            for topic in [GPS_TOPIC, WEATHER_TOPIC]:
                filepath = os.path.join(self.fallback_dir, f"{topic}.jsonl")
                if not os.path.exists(filepath):
                    continue
                
                with open(filepath, "r") as f:
                    lines = f.readlines()
                
                # Overwrite file to clear it after reading
                with open(filepath, "w") as f:
                    f.write("")
                
                for line in lines:
                    if not line.strip():
                        continue
                    event = json.loads(line)
                    self.process_message(conn, topic, event.get("key"), event.get("value"))
        else:
            print("Listening to Kafka topics...")
            for message in self.consumer:
                self.process_message(conn, message.topic, message.key, message.value)
                
        conn.close()

def main():
    consumer = SupplyChainConsumer()
    consumer.consume_streaming()

if __name__ == "__main__":
    main()
