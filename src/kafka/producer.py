import time
import json
import random
import datetime
import os
import sqlite3
from kafka import KafkaProducer
from src.database.db_helper import get_db_connection, execute_query

# Load config
from src.database.db_helper import config

BOOTSTRAP_SERVERS = config["kafka"]["bootstrap_servers"]
GPS_TOPIC = config["kafka"]["topics"]["gps_raw"]
WEATHER_TOPIC = config["kafka"]["topics"]["weather_alerts"]

# Coordinate mapping for locations
COORDINATES = {
    "Shanghai, CN": (31.2304, 121.4737),
    "Hamburg, DE": (53.5511, 9.9937),
    "Chicago, US": (41.8781, -87.6298),
    "Tokyo, JP": (35.6762, 139.6503),
    "Santiago, CL": (-33.4489, -70.6693),
    "Dallas, TX": (32.7767, -96.7970),
    "Chicago, IL": (41.8781, -87.6298),
    "Los Angeles, CA": (34.0522, -118.2437),
    "Atlanta, GA": (33.7490, -84.3880)
}

WEATHER_CONDITIONS = [
    ("Sunny", "Normal", 0.0),
    ("Partly Cloudy", "Normal", 0.0),
    ("Light Rain", "Medium", 0.1),
    ("Heavy Rain", "High", 0.3),
    ("Thunderstorm", "High", 0.5),
    ("Blizzard", "Extreme", 0.9),
    ("Hurricane", "Extreme", 1.0)
]

class SupplyChainProducer:
    def __init__(self):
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
            self.producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                retries=5,
                request_timeout_ms=5000
            )
            print("Successfully connected to Kafka.")
        except Exception as e:
            print(f"Warning: Failed to connect to Kafka ({e}). Falling back to writing local files.")
            self.use_fallback = True
            os.makedirs(self.fallback_dir, exist_ok=True)

    def send_message(self, topic, key, value):
        if self.use_fallback:
            # Fallback: append to a local JSONL file per topic
            filepath = os.path.join(self.fallback_dir, f"{topic}.jsonl")
            with open(filepath, "a") as f:
                f.write(json.dumps({"key": key, "value": value, "timestamp": str(datetime.datetime.now())}) + "\n")
        else:
            self.producer.send(topic, key=key, value=value)
            self.producer.flush()

    def get_active_shipments(self):
        conn = get_db_connection("oltp")
        is_sqlite = isinstance(conn, sqlite3.Connection)
        prefix = "oltp_" if is_sqlite else ""
        cursor = conn.cursor()
        
        # Select In Transit or Delayed shipments
        query = f"SELECT id, origin, destination FROM {prefix}shipments WHERE status IN ('In Transit', 'Delayed')"
        cursor.execute(query)
        rows = cursor.fetchall()
        
        shipments = []
        for r in rows:
            if isinstance(r, dict):
                shipments.append((r["id"], r["origin"], r["destination"]))
            else:
                shipments.append((r[0], r[1], r[2]))
        conn.close()
        return shipments

    def generate_events(self):
        shipments = self.get_active_shipments()
        if not shipments:
            print("No active shipments. Skipping event generation.")
            return

        print(f"Generating telemetry for {len(shipments)} active shipments.")
        for shipment_id, origin, destination in shipments:
            # 1. GPS event
            origin_coords = COORDINATES.get(origin, (37.7749, -122.4194)) # default SF
            dest_coords = COORDINATES.get(destination, (37.7749, -122.4194))
            
            # Interpolate a random position between origin and destination
            progress = random.uniform(0.1, 0.9)
            lat = origin_coords[0] + (dest_coords[0] - origin_coords[0]) * progress
            lon = origin_coords[1] + (dest_coords[1] - origin_coords[1]) * progress
            speed = random.uniform(40.0, 75.0)
            
            gps_event = {
                "shipment_id": shipment_id,
                "latitude": round(lat, 6),
                "longitude": round(lon, 6),
                "speed_mph": round(speed, 2),
                "timestamp": str(datetime.datetime.now())
            }
            self.send_message(GPS_TOPIC, shipment_id, gps_event)
            print(f"Sent GPS for {shipment_id}: Lat {gps_event['latitude']}, Lon {gps_event['longitude']}")

            # 2. Weather event for the destination or origin region
            location = destination if random.choice([True, False]) else origin
            cond, severity, risk_index = random.choice(WEATHER_CONDITIONS)
            temp = random.uniform(20.0, 95.0) if cond != "Blizzard" else random.uniform(10.0, 32.0)
            
            weather_event = {
                "location": location,
                "temperature_f": round(temp, 1),
                "condition": cond,
                "severity": severity,
                "risk_index": risk_index,
                "timestamp": str(datetime.datetime.now())
            }
            self.send_message(WEATHER_TOPIC, location, weather_event)
            print(f"Sent Weather for {location}: {cond} ({severity})")

def main():
    producer = SupplyChainProducer()
    # Runs a single batch of events. Can be called repeatedly by scheduler/cron or run in a loop
    producer.generate_events()

if __name__ == "__main__":
    main()
