import os
import json
import logging
import paho.mqtt.client as mqtt
from dotenv import load_dotenv
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# InfluxDB Configuration
URL = os.getenv("INFLUXDB_URL", "http://localhost:8086")
TOKEN = os.getenv("INFLUXDB_TOKEN")
ORG = os.getenv("INFLUXDB_ORG", "vpp")
BUCKET = os.getenv("INFLUXDB_BUCKET", "solar_data")

influx_client = InfluxDBClient(url=URL, token=TOKEN, org=ORG)
write_api = influx_client.write_api(write_options=SYNCHRONOUS)

def on_connect(client, userdata, flags, rc, properties=None):
    if rc == 0:
        logger.info("Connected to AWS IoT Core broker successfully.")
        # Subscribe to all site telemetry topics matching solar/+/+/telemetry
        client.subscribe("solar/+/+/telemetry", qos=1)
    else:
        logger.error(f"Failed to connect to AWS IoT Core, return code {rc}")

def on_message(client, userdata, msg):
    try:
        payload_str = msg.payload.decode("utf-8")
        data = json.loads(payload_str)
        logger.info(f"Received message on {msg.topic}")

        # Construct InfluxDB Point
        point = Point("telemetry") \
            .tag("site_id", data.get("site_id")) \
            .tag("data_source", data.get("data_source")) \
            .tag("stale", str(data.get("stale"))) \
            .field("solar_power_w", float(data.get("solar_power_w", 0.0))) \
            .field("battery_power_w", float(data.get("battery_power_w", 0.0))) \
            .field("battery_soc_pct", float(data.get("battery_soc_pct", 0.0))) \
            .field("grid_power_w", float(data.get("grid_power_w", 0.0))) \
            .field("load_power_w", float(data.get("load_power_w", 0.0))) \
            .field("energy_today_kwh", float(data.get("energy_today_kwh", 0.0))) \
            .field("energy_lifetime_kwh", float(data.get("energy_lifetime_kwh", 0.0))) \
            .time(data.get("utc_timestamp"), WritePrecision.RFC3339)

        write_api.write(bucket=BUCKET, org=ORG, record=point)
        logger.info("Successfully wrote telemetry record to InfluxDB.")

    except Exception as e:
        logger.error(f"Error processing incoming MQTT message: {e}")

def run_subscriber():
    client = mqtt.Client(client_id="mqtt_to_influx_subscriber", callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
    
    aws_endpoint = os.getenv("AWS_IOT_ENDPOINT")
    ca_path = os.getenv("AWS_CA_PATH")
    cert_path = os.getenv("AWS_CERT_PATH")
    key_path = os.getenv("AWS_KEY_PATH")
    
    # Configure TLS 1.2 with certificates for AWS IoT Core
    client.tls_set(ca_certs=ca_path, certfile=cert_path, keyfile=key_path)
    
    client.on_connect = on_connect
    client.on_message = on_message

    logger.info(f"Connecting to AWS endpoint {aws_endpoint}...")
    client.connect(aws_endpoint, 8883, keepalive=60)
    client.loop_forever()

if __name__ == "__main__":
    run_subscriber()
#```[cite: 8]
