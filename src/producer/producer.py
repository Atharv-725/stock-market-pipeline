import json
import time
import yfinance as yf
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from dotenv import load_dotenv
import os

load_dotenv()

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
STOCKS = ["GOOGL", "MSFT", "AAPL", "AMZN", "META"]

def create_producer():
    retries = 0
    while retries < 10:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8")
            )
            print("✅ Connected to Kafka!")
            return producer
        except NoBrokersAvailable:
            retries += 1
            print(f"⏳ Kafka not ready, retrying {retries}/10...")
            time.sleep(10)
    raise Exception("❌ Could not connect to Kafka after 10 retries")

def fetch_and_send(producer):
    for symbol in STOCKS:
        try:
            ticker = yf.Ticker(symbol)
            data = ticker.fast_info
            message = {
                "symbol": symbol,
                "price": round(data.last_price, 2),
                "volume": data.three_month_average_volume,
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
            }
            producer.send("stock-prices", message)
            print(f"✅ Sent: {message}")
        except Exception as e:
            print(f"❌ Error fetching {symbol}: {e}")

if __name__ == "__main__":
    print("🚀 Producer started!")
    producer = create_producer()
    while True:
        fetch_and_send(producer)
        print("⏳ Waiting 30 seconds...\n")
        time.sleep(30)