import json
import os
from kafka import KafkaConsumer

# Configuration
TOPIC_NAME = "local_products"
OUTPUT_DIR = "ingested_data"
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "db_dump.json")

# Ensure directory exists
if not os.path.exists(OUTPUT_DIR):
    os.makedirs(OUTPUT_DIR)

# 1. Configure Consumer
consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=['127.0.0.1:9092'],  # <--- USE IP
    api_version=(2, 0, 2),
    auto_offset_reset='earliest',
    group_id='fresh_group_002',  # <--- Change this to force a re-read
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)
print(f"🎧 Listening for data from your DB... Writing to {OUTPUT_FILE}")

with open(OUTPUT_FILE, "a") as f:
    for message in consumer:
        data = message.value

        # Write the row to the file
        json.dump(data, f)
        f.write("\n")

        print(f"Received Record: {data}")
