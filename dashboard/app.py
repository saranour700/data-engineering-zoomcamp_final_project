import streamlit as st
import pandas as pd
import psycopg2
from datetime import datetime

st.set_page_config(page_title="Solar Dashboard", layout="wide")
st.title("☀️ Solar Energy Monitoring Dashboard")

@st.cache_data(ttl=30)
def load_site_summary():
    conn = psycopg2.connect(
        host="localhost", port=5433, database="de_solar",
        user="postgres", password="postgres"
    )
    query = "SELECT * FROM gold.gold_daily_site_summary ORDER BY date DESC LIMIT 30;"
    df = pd.read_sql(query, conn)
    conn.close()
    return df

@st.cache_data(ttl=30)
def load_inverter_performance():
    conn = psycopg2.connect(
        host="localhost", port=5433, database="de_solar",
        user="postgres", password="postgres"
    )
    query = "SELECT * FROM gold.gold_inverter_performance ORDER BY date DESC, site_id LIMIT 50;"
    df = pd.read_sql(query, conn)
    conn.close()
    return df

@st.cache_data(ttl=30)
def load_weather_impact():
    conn = psycopg2.connect(
        host="localhost", port=5433, database="de_solar",
        user="postgres", password="postgres"
    )
    query = "SELECT * FROM gold.gold_weather_impact ORDER BY date DESC LIMIT 30;"
    df = pd.read_sql(query, conn)
    conn.close()
    return df

st.sidebar.header("Navigation")
option = st.sidebar.selectbox("Choose a view", ["Daily Site Summary", "Inverter Performance", "Weather Impact"])

if option == "Daily Site Summary":
    df = load_site_summary()
    if not df.empty:
        st.subheader("Daily Site Summary")
        st.dataframe(df, use_container_width=True)
        st.bar_chart(df, x="date", y="total_ac_power_mw", color="site_id")
    else:
        st.info("No data yet. Run dbt gold models first.")

elif option == "Inverter Performance":
    df = load_inverter_performance()
    if not df.empty:
        st.subheader("Inverter Performance")
        st.dataframe(df, use_container_width=True)
        st.line_chart(df, x="date", y="avg_efficiency_pct", color="inverter_id")
    else:
        st.info("No inverter data yet.")

else:
    df = load_weather_impact()
    if not df.empty:
        st.subheader("Weather Impact on Power Generation")
        st.dataframe(df, use_container_width=True)
        st.line_chart(df, x="date", y=["avg_power_mw", "avg_temperature_c"])
    else:
        st.info("No weather correlation data yet.")
