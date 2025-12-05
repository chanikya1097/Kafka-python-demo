Here is a professional README.md file for your project. You can copy-paste this directly into a file named README.md in your project folder.

It covers everything we built, including the architecture, setup steps, and the critical fixes for Windows/Python 3.13.

Local ETL Pipeline: MySQL to Kafka to File System
A real-time data ingestion pipeline that extracts records from a local MySQL database, streams them through Apache Kafka, and loads them into local JSON files with content-based filtering.

🏗 Architecture
Code snippet

graph LR
    A[MySQL Database] -- Producer Extract --> B(Kafka Topic: local_products)
    B -- Consumer Stream --> C{Filter Logic}
    C -- Match --> D[special_data/filtered_rows.json]
    C -- No Match --> E[ingested_data/full_dump.json]
🚀 Features
Source: Polls data from a custom MySQL table.

Messaging: Uses Apache Kafka for reliable data buffering.

Sink: Writes data to local JSON files (Newline Delimited JSON).

Routing: Filters "High Value" or specific rows into a separate folder (special_data) while keeping a full backup in ingested_data.

Compatibility: Configured to work with Python 3.13+ and Windows.

🛠 Prerequisites
Apache Kafka & Zookeeper (Installed locally).

MySQL Server (Running locally with a database and table ready).

Python 3.8+ (Tested on Python 3.13).

⚙️ Installation & Setup
1. Install Python Libraries
Important: Because this project uses Python 3.12+, we use kafka-python-ng instead of the standard library to avoid connection crashes.

Bash

pip uninstall kafka-python
pip install kafka-python-ng mysql-connector-python
2. Configure Database Connection
Open producer.py and update the DB_CONFIG section:

Python

DB_CONFIG = {
    "host": "localhost",
    "user": "root",           # Your MySQL Username
    "password": "your_password", # Your MySQL Password
    "database": "your_db_name"   # Your Database Name
}
TABLE_NAME = "your_table_name"   # Your Table Name
3. Configure Filtering Logic
Open consumer.py and modify the condition to match your data:

Python

# Example: Filter rows where 'category' is 'Electronics'
if row.get('category') == 'Electronics': 
    is_special = True
▶️ How to Run
You need 4 separate terminal windows running simultaneously.

Terminal 1: Start Zookeeper
DOS

cd C:\kafka
bin\windows\zookeeper-server-start.bat config\zookeeper.properties
Terminal 2: Start Kafka Server
DOS

cd C:\kafka
bin\windows\kafka-server-start.bat config\server.properties
Terminal 3: Start the Consumer (The Sink)
This script listens for incoming data. It must be running before or during the producer run.

DOS

python consumer.py
Output: 🎧 Listening on 127.0.0.1:9092...

Terminal 4: Start the Producer (The Source)
This script connects to MySQL, fetches data, and pushes it to Kafka.

DOS

python producer.py
Output: Sent row with ID: 101...

📂 Project Structure
Plaintext

📁 Kafka-Project/
│
├── producer.py         # Connects to MySQL and sends data to Kafka
├── consumer.py         # Listens to Kafka, filters data, and saves to files
├── README.md           # Project documentation
│
├── 📂 ingested_data/   # Output: Contains all raw data (full_dump.json)
└── 📂 special_data/    # Output: Contains only filtered data (filtered_rows.json)
🔧 Troubleshooting Common Errors
1. NoBrokersAvailable or Connection Timeout

Cause: Python 3.13 cannot detect the Kafka version automatically, or IPv4/IPv6 conflict.

Fix: Ensure your code uses 127.0.0.1 (not localhost) and explicitly sets the API version:

Python

bootstrap_servers=['127.0.0.1:9092'],
api_version=(2, 0, 2)
2. FileSystemException / Locked Log Files

Cause: Windows locks files that Kafka tries to clean up.

Fix: Add log.cleaner.enable=false to your config/server.properties file.

3. Consumer receives no data

Cause: The consumer group has already read the messages.

Fix: Change the group_id in consumer.py to a new name (e.g., 'group_v2') to force a re-read of all data.