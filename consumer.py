from kafka import KafkaConsumer
from elasticsearch import Elasticsearch
import json
import sys
from datetime import datetime
import pytz
from colorama import init, Fore, Style

# Initialize colorama for colored output
init()

class LogColors:
    INFO = Style.NORMAL + Fore.WHITE
    WARN = Style.BRIGHT + Fore.YELLOW
    ERROR = Style.BRIGHT + Fore.RED
    FATAL = Style.BRIGHT + Fore.RED
    ALERT = Style.BRIGHT + Fore.MAGENTA
    HEARTBEAT = Style.BRIGHT + Fore.GREEN
    REGISTRATION = Style.BRIGHT + Fore.CYAN
    RESET = Style.RESET_ALL

EMOJI_INFO = f"{LogColors.INFO}[INFO]{LogColors.RESET} "
EMOJI_WARN = f"{LogColors.WARN}[WARN]{LogColors.RESET} "
EMOJI_ERROR = f"{LogColors.ERROR}[ERROR]{LogColors.RESET} "
EMOJI_FATAL = f"{LogColors.FATAL}[FATAL]{LogColors.RESET} "
EMOJI_HEARTBEAT = f"{LogColors.HEARTBEAT}[HEARTBEAT]{LogColors.RESET} "
EMOJI_REGISTRATION = f"{LogColors.REGISTRATION}[REGISTRATION]{LogColors.RESET} "
EMOJI_ALERT = f"{LogColors.ALERT}[ALERT]{LogColors.RESET} "

# Kafka and Elasticsearch configuration
KAFKA_BROKER = '192.168.181.174:9092'
TOPICS = ['service_logs', 'alert_logs', 'health_logs']
ELASTICSEARCH_HOST = 'http://localhost:9200'
# Connect to Elasticsearch
es = Elasticsearch([ELASTICSEARCH_HOST])

# Timezone settings
IST = pytz.timezone('Asia/Kolkata')

def convert_utc_to_ist(utc_timestamp):
    """Convert UTC timestamp to IST, considering if it is naive or aware"""
    if isinstance(utc_timestamp, datetime):
        if utc_timestamp.tzinfo is None:
            # If naive, localize to UTC and convert to IST
            utc_time = pytz.utc.localize(utc_timestamp)
        else:
            # If aware, just convert to IST
            utc_time = utc_timestamp
        ist_time = utc_time.astimezone(IST)
        return ist_time.isoformat()
    return utc_timestamp  # If it's not a datetime object, return as is

def display_log(log_data):
    emoji = ""
    log_level = log_data.get("log_level", "UNKNOWN")
    message_type = log_data.get("message_type", "UNKNOWN")

    if message_type == "LOG":
        if log_level == "INFO":
            emoji = EMOJI_INFO
        elif log_level == "WARN":
            emoji = EMOJI_WARN
        elif log_level == "ERROR":
            emoji = EMOJI_ERROR
        elif log_level == "FATAL":
            emoji = EMOJI_FATAL
        elif log_level == "ALERT":
            emoji = EMOJI_ALERT
    elif message_type == "HEARTBEAT":
        emoji = EMOJI_HEARTBEAT
    elif message_type == "REGISTRATION":
        emoji = EMOJI_REGISTRATION

    # Ensure the timestamp is in IST format for consistent display
    timestamp = log_data.get('timestamp', datetime.utcnow().isoformat())
    # Convert timestamp to IST
    timestamp_ist = convert_utc_to_ist(datetime.fromisoformat(timestamp))

    print(f"{emoji}{timestamp_ist} - {log_data.get('node_id')} - {log_data.get('message')}")

def store_in_elasticsearch(log_data, topic):
    try:
        # Determine the index name based on the Kafka topic
        if topic == "service_logs":
            index_name = "service_logs"
        elif topic == "alert_logs":
            index_name = "alert_logs"
        elif topic == "health_logs":
            index_name = "health_logs"
        else:
            index_name = "other_logs"  # Fallback for unknown topics

        # Add a timestamp field for Elasticsearch (UTC format)
        if 'timestamp' not in log_data:
            log_data['timestamp'] = datetime.utcnow().isoformat()

        # Index the log into Elasticsearch
        response = es.index(index=index_name, document=log_data)
        if response.get('result') != 'created':
            print(f"{EMOJI_ERROR}Failed to index log in {index_name}: {response}")
    except Exception as e:
        print(f"{EMOJI_ERROR}Elasticsearch error: {e}")


def consume_logs():
    logs = []
    try:
        consumer = KafkaConsumer(
            *TOPICS,
            bootstrap_servers=KAFKA_BROKER,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',  # Start from the beginning of the log stream
            group_id="log_consumer_group"
        )
        print(f"Connected to Kafka broker at {KAFKA_BROKER}. Listening to topics: {', '.join(TOPICS)}")
        for message in consumer:
            log_data = message.value
            topic = message.topic  # Get the topic name for the current log
            logs.append(log_data)
            
            # Store the log in the corresponding Elasticsearch index
            store_in_elasticsearch(log_data, topic)
            
            # Sort logs by timestamp before displaying
            logs_sorted = sorted(logs, key=lambda x: x.get('timestamp', ''), reverse=False)
            
            # Display the sorted logs
            for log in logs_sorted:
                display_log(log)
            
    except KeyboardInterrupt:
        print("\nConsumer stopped.")
        sys.exit(0)
    except Exception as e:
        print(f"{EMOJI_ERROR}Error while consuming logs: {e}")
        sys.exit(1)


if __name__ == "__main__":
    # Ensure Elasticsearch is available before starting
    if not es.ping():
        print(f"{EMOJI_ERROR}Unable to connect to Elasticsearch at {ELASTICSEARCH_HOST}")
        sys.exit(1)

    print(f"Connected to Elasticsearch at {ELASTICSEARCH_HOST}")
    consume_logs()

