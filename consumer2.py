import json
import os
from kafka import KafkaConsumer

# --- CONFIGURATION ---
TOPIC_NAME = "local_products"
KAFKA_SERVER = '127.0.0.1:9092'  # Using IP to prevent connection errors

# Folder 1: Where EVERYTHING goes
ALL_DATA_DIR = "ingested_data"
ALL_DATA_FILE = os.path.join(ALL_DATA_DIR, "full_dump.json")

# Folder 2: Where only SPECIFIC rows go
FILTERED_DIR = "special_data"
FILTERED_FILE = os.path.join(FILTERED_DIR, "filtered_rows.json")

# Ensure directories exist
os.makedirs(ALL_DATA_DIR, exist_ok=True)
os.makedirs(FILTERED_DIR, exist_ok=True)

# 1. Configure Consumer
consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=[KAFKA_SERVER],
    api_version=(2, 0, 2),        # Fix for Python 3.13
    auto_offset_reset='earliest',  # Read from start
    group_id='routing_group_001',  # New group ID to re-read data
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print(f"🎧 Listening on {KAFKA_SERVER}...")
print(f"📂 All data -> {ALL_DATA_FILE}")
print(f"📂 Filtered data -> {FILTERED_FILE}")

# Open both files in 'append' mode
with open(ALL_DATA_FILE, "a") as f_all, open(FILTERED_FILE, "a") as f_filter:

    for message in consumer:
        row = message.value

        # --- 🔍 CUSTOM FILTER LOGIC -------------------------
        # Change this IF statement to match your specific needs
        # Example: Check if the column 'category' is 'Electronics'
        # Example: Check if 'price' > 500

        is_special = False

        # ⚠️ UPDATE THIS LINE:
        if row.get('current_status') == 'STOPPED_AT':
            is_special = True
        # ----------------------------------------------------

        # 1. Always save a copy to the main file (Audit Log)
        json.dump(row, f_all)
        f_all.write("\n")

        # 2. If it matches, ALSO save to the special folder
        if is_special:
            json.dump(row, f_filter)
            f_filter.write("\n")
            print(f"✨ MATCH FOUND! Routed to special folder: {row}")
        else:
            print(f"Received (Normal): {row}")
