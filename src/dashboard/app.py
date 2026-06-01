import streamlit as st
import psycopg2
import pandas as pd
import plotly.express as px
from dotenv import load_dotenv
import os

load_dotenv()

DB_CONFIG = {
    "host":     os.getenv("POSTGRES_HOST", "localhost"),
    "port":     os.getenv("POSTGRES_PORT", 5432),
    "dbname":   os.getenv("POSTGRES_DB", "stocks"),
    "user":     os.getenv("POSTGRES_USER", "admin"),
    "password": os.getenv("POSTGRES_PASSWORD", "admin123")
}

def get_data():
    conn = psycopg2.connect(**DB_CONFIG)
    df = pd.read_sql("SELECT * FROM stock_prices ORDER BY timestamp DESC", conn)
    conn.close()
    return df

st.set_page_config(page_title="Stock Market Pipeline", layout="wide")
st.title("📈 Real-Time Stock Market Dashboard")
st.markdown("Live stock data powered by Kafka + PostgreSQL")

df = get_data()

# KPI Metrics
col1, col2, col3 = st.columns(3)
col1.metric("Total Records", len(df))
col2.metric("Stocks Tracked", df["symbol"].nunique())
col3.metric("Latest Price Update", str(df["timestamp"].max()))
st.divider()

# Line chart
col1, col2 = st.columns(2)
with col1:
    st.subheader("💰 Price Trends")
    fig = px.line(df, x="timestamp", y="price", color="symbol")
    st.plotly_chart(fig, use_container_width=True)

with col2:
    st.subheader("📊 Latest Prices")
    latest = df.groupby("symbol").first().reset_index()
    fig2 = px.bar(latest, x="symbol", y="price", color="symbol")
    st.plotly_chart(fig2, use_container_width=True)

st.divider()
st.subheader("📋 Raw Data")
st.dataframe(df.head(50), use_container_width=True)