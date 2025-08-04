from kafka import KafkaConsumer
import json
from datetime import datetime, timedelta
import pytz

alert_topics = ['alert_logs', 'health_logs']
bootstrap_servers = 'localhost:9092'

consumer = KafkaConsumer(
    *alert_topics,
    bootstrap_servers=bootstrap_servers,
    auto_offset_reset='earliest',
    group_id='alert_system',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

def format_timestamp(timestamp):
    try:
        if isinstance(timestamp, str):
            dt_utc = datetime.fromisoformat(timestamp)
        elif isinstance(timestamp, (int, float)):
            if len(str(int(timestamp))) > 10:
                timestamp = int(timestamp) / 1000
            dt_utc = datetime.fromtimestamp(timestamp)
        
        ist_timezone = pytz.timezone('Asia/Kolkata')
        dt_ist = dt_utc.astimezone(ist_timezone)
        
        return dt_ist.strftime('%Y-%m-%d %H:%M:%S')
    
    except Exception as e:
        return f"Invalid Timestamp ({e})"

def handle_alert(log_data):
    log_level = log_data.get("log_level", "")
    message_type = log_data.get("message_type", "").upper()
    message = log_data.get("message", "")
    service_name = log_data.get("service_name", "Unknown")
    node_id = log_data.get("node_id", "Unknown Node")
    timestamp = log_data.get("timestamp", datetime.now().isoformat())

    formatted_timestamp = format_timestamp(timestamp)

    if message_type == "REGISTRATION":
        print(f"{formatted_timestamp} 🔔 [REGISTRATION] Node: {node_id} - Status: {log_data.get('status', 'Unknown')} - Service: {service_name}")

    elif log_level in ["WARN", "ERROR", "FATAL", "ALERT"]:
        print(f"{formatted_timestamp} 🚨 [ALERT] Level: {log_level} - {message} - Node: {node_id} - Service: {service_name}")

try:
    print("Listening for critical alerts and registrations...")
    for message in consumer:
        log_data = message.value
        handle_alert(log_data)
except KeyboardInterrupt:
    print("\nAlert consumer shutting down.")
