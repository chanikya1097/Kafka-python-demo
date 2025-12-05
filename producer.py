import json
import time
import mysql.connector
from kafka import KafkaProducer

# --- ⚙️ CONFIGURATION: EDIT THIS SECTION ---
DB_CONFIG = {
    "host": "localhost",
    "user": "root",          # Your MySQL Username
    "password": "Chanikya15241*",  # Your MySQL Password
    "database": "lirr_db"  # <--- PUT YOUR DATABASE NAME HERE
}
TABLE_NAME = "raw_lirr_updates"  # <--- PUT YOUR TABLE NAME HERE
KAFKA_TOPIC = "local_products"
# -------------------------------------------

# 1. Configure Producer
producer = KafkaProducer(
    bootstrap_servers=['127.0.0.1:9092'],  # <--- USE IP
    api_version=(2, 0, 2),
    value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8')
)


def extract_and_produce():
    try:
        # Connect to YOUR database
        conn = mysql.connector.connect(**DB_CONFIG)
        cursor = conn.cursor(dictionary=True)

        print(f"🚀 Connecting to database '{DB_CONFIG['database']}'...")

        # Select data from YOUR table
        query = f"SELECT * FROM {TABLE_NAME}"
        cursor.execute(query)
        rows = cursor.fetchall()

        if not rows:
            print(f"⚠️ No data found in table '{TABLE_NAME}'.")
            return

        print(f"✅ Found {len(rows)} rows. Sending to Kafka...")

        for row in rows:
            # Send to Kafka
            producer.send(KAFKA_TOPIC, row)
            # Print first column value just to verify
            first_val = list(row.values())[0]
            print(f"Sent row with ID/Key: {first_val}")

            time.sleep(0.5)  # Small delay to see the flow

        producer.flush()
        print("✅ Extraction Complete.")

    except mysql.connector.Error as err:
        print(f"❌ Database Error: {err}")
    finally:
        if 'conn' in locals() and conn.is_connected():
            conn.close()


if __name__ == "__main__":
    extract_and_produce()
