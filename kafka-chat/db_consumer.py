import json
import sqlite3
from confluent_kafka import Consumer

BOOTSTRAP_SERVERS = "localhost:9092,localhost:9093"

#db init
conn = sqlite3.connect("chat.db")
cursor = conn.cursor()

cursor.execute("""
CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    user TEXT,
    room TEXT,
    text TEXT,
    timestamp TEXT
)
""")

cursor.execute("""
CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY,
    user TEXT,
    room TEXT,
    type TEXT,
    timestamp TEXT
)
""")

conn.commit()

#KAFKA CONSUMER
conf = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": "db-consumer",
    "auto.offset.reset": "earliest"
}

consumer = Consumer(conf)

consumer.subscribe(["chat-messages", "chat-events"])

print("\n DB consumer started...\n")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue
        if msg.error():
            print(msg.error())
            continue

        data = json.loads(msg.value().decode("utf-8"))

        #EVENTS
        if "type" in data:
            cursor.execute("""
                INSERT OR IGNORE INTO events VALUES (?, ?, ?, ?, ?)
            """, (
                data.get("event_id"),
                data.get("user"),
                data.get("room"),
                data.get("type"),
                data.get("timestamp")
            ))

        #MESSAGES
        else:
            cursor.execute("""
                INSERT OR IGNORE INTO messages VALUES (?, ?, ?, ?, ?)
            """, (
                data.get("message_id"),
                data.get("user"),
                data.get("room"),
                data.get("text"),
                data.get("timestamp")
            ))

        conn.commit()

        print("✔ saved to DB")

except KeyboardInterrupt:
    pass

finally:
    consumer.close()
    conn.close()