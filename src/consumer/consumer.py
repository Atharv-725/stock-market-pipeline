import json
import time
import psycopg2
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from dotenv import load_dotenv
import os

load_dotenv()

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
DB_CONFIG = {
    "host":     os.getenv("POSTGRES_HOST", "localhost"),
    "port":     os.getenv("POSTGRES_PORT", 5432),
    "dbname":   os.getenv("POSTGRES_DB", "stocks"),
    "user":     os.getenv("POSTGRES_USER", "admin"),
    "password": os.getenv("POSTGRES_PASSWORD", "admin123")
}

def get_connection():
    return psycopg2.connect(**DB_CONFIG)

def save_to_db(data):
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO stock_prices (symbol, price, volume, timestamp)
        VALUES (%s, %s, %s, %s)
    """, (data["symbol"], data["price"], data["volume"], data["timestamp"]))
    conn.commit()
    cursor.close()
    conn.close()

def create_consumer():
    retries = 0
    while retries < 10:
        try:
            consumer = KafkaConsumer(
                "stock-prices",
                bootstrap_servers=KAFKA_BROKER,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="earliest",
                group_id="stock-group"
            )
            print("✅ Connected to Kafka!")
            return consumer
        except NoBrokersAvailable:
            retries += 1
            print(f"⏳ Kafka not ready, retrying {retries}/10...")
            time.sleep(10)
    raise Exception("❌ Could not connect to Kafka after 10 retries")

if __name__ == "__main__":
    print("🚀 Consumer started!")
    consumer = create_consumer()
    for message in consumer:
        data = message.value
        save_to_db(data)
        print(f"✅ Saved: {data}")