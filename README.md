# 📈 Real-Time Stock Market Pipeline

A production-grade real-time streaming pipeline that fetches live stock prices, streams them through Apache Kafka, stores in PostgreSQL, and visualizes on a Streamlit dashboard — fully containerized with Docker.

## 🏗️ Architecture


## ⚙️ Tech Stack
- **Python** — Producer, Consumer, Dashboard
- **Apache Kafka** — Real-time message streaming
- **PostgreSQL** — Data storage
- **Streamlit + Plotly** — Live dashboard
- **Docker + docker-compose** — Containerization

## 📊 Stocks Tracked
GOOGL, MSFT, AAPL, AMZN, META

## 🚀 Quick Start
```bash
git clone https://github.com/Atharv-725/stock-market-pipeline.git
cd stock-market-pipeline
docker-compose up --build
```
Open http://localhost:8501

## 📈 Features
- Fetches live stock prices every 30 seconds
- Streams data through Kafka topics
- Stores all records in PostgreSQL
- Real-time dashboard with price trends and bar charts

## 👨‍💻 Author
**Atharv Dorle**