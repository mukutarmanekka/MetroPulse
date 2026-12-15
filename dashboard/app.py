import os
from datetime import date

import pandas as pd
import plotly.express as px
import psycopg
import streamlit as st
from dotenv import load_dotenv

load_dotenv()

st.set_page_config(
    page_title="MetroPulse | Urban Mobility Analytics",
    layout="wide",
)

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5433")),
    "dbname": os.getenv("POSTGRES_DB", "metropulse"),
    "user": os.getenv("POSTGRES_USER", "metropulse"),
    "password": os.getenv("POSTGRES_PASSWORD", ""),
}


@st.cache_data(ttl=60)
def load_query(query: str) -> pd.DataFrame:
    with psycopg.connect(**DB_CONFIG) as connection:
        with connection.cursor() as cursor:
            cursor.execute(query)
            columns = [column.name for column in cursor.description]
            return pd.DataFrame(cursor.fetchall(), columns=columns)


st.title("MetroPulse")
st.caption("Urban mobility analytics Â· NYC TLC Yellow Taxi + hourly weather")

try:
    daily = load_query(
        "SELECT * FROM gold.daily_mobility_summary ORDER BY pickup_date"
    )
    hourly = load_query(
        "SELECT * FROM gold.hourly_demand_summary ORDER BY pickup_date, pickup_hour"
    )
    zones = load_query(
        "SELECT * FROM gold.zone_demand_summary ORDER BY pickup_trip_count DESC"
    )
    routes = load_query(
        "SELECT * FROM gold.route_performance_summary ORDER BY trip_count DESC LIMIT 20"
    )
    weather = load_query(
        "SELECT * FROM gold.weather_mobility_daily ORDER BY pickup_date"
    )
    quality = load_query("SELECT * FROM gold.data_quality_summary ORDER BY reporting_period")
    out_of_period = load_query(
        "SELECT * FROM gold.out_of_period_trip_summary ORDER BY actual_pickup_date"
    )
except Exception as exc:
    st.error(f"Could not load the MetroPulse warehouse: {exc}")
    st.info("Start PostgreSQL and apply the warehouse SQL scripts first.")
    st.stop()

if daily.empty:
    st.warning("The Gold mobility views are empty. Run the batch pipeline first.")
    st.stop()

min_date = pd.to_datetime(daily["pickup_date"]).min().date()
max_date = pd.to_datetime(daily["pickup_date"]).max().date()

with st.sidebar:
    st.header("Filters")
    selected = st.date_input(
        "Pickup date range",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date,
    )
    st.caption(f"Warehouse period: {min_date} to {max_date}")
    if st.button("Refresh data", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

if isinstance(selected, tuple) and len(selected) == 2:
    start_date, end_date = selected
else:
    start_date, end_date = min_date, max_date

daily["pickup_date"] = pd.to_datetime(daily["pickup_date"])
hourly["pickup_date"] = pd.to_datetime(hourly["pickup_date"])
weather["pickup_date"] = pd.to_datetime(weather["pickup_date"])

filtered_daily = daily[
    daily["pickup_date"].dt.date.between(start_date, end_date)
].copy()
filtered_hourly = hourly[
    hourly["pickup_date"].dt.date.between(start_date, end_date)
].copy()
filtered_weather = weather[
    weather["pickup_date"].dt.date.between(start_date, end_date)
].copy()

total_trips = int(filtered_daily["trip_count"].sum())
total_revenue = float(filtered_daily["total_revenue"].sum())
total_passengers = int(filtered_daily["passenger_count"].sum())
avg_duration = (
    float(filtered_daily["avg_trip_duration_minutes"].mean())
    if not filtered_daily.empty else 0.0
)

st.subheader("Mobility overview")
k1, k2, k3, k4 = st.columns(4)
k1.metric("Trips", f"{total_trips:,}")
k2.metric("Revenue", f"${total_revenue:,.0f}")
k3.metric("Passengers", f"{total_passengers:,}")
k4.metric("Avg. trip duration", f"{avg_duration:.1f} min")

left, right = st.columns(2)
with left:
    st.subheader("Daily trip demand")
    if not filtered_daily.empty:
        fig = px.line(
            filtered_daily,
            x="pickup_date",
            y="trip_count",
            markers=True,
            labels={"pickup_date": "Pickup date", "trip_count": "Trips"},
        )
        st.plotly_chart(fig, use_container_width=True)
with right:
    st.subheader("Hourly demand")
    if not filtered_hourly.empty:
        by_hour = (
            filtered_hourly.groupby("pickup_hour", as_index=False)["trip_count"]
            .sum()
            .sort_values("pickup_hour")
        )
        fig = px.bar(
            by_hour,
            x="pickup_hour",
            y="trip_count",
            labels={"pickup_hour": "Hour of day", "trip_count": "Trips"},
        )
        st.plotly_chart(fig, use_container_width=True)

left, right = st.columns(2)
with left:
    st.subheader("Top pickup zones")
    if not zones.empty:
        fig = px.bar(
            zones.head(10).sort_values("pickup_trip_count"),
            x="pickup_trip_count",
            y="zone",
            color="borough",
            orientation="h",
            labels={"pickup_trip_count": "Pickup trips", "zone": "Taxi zone"},
        )
        st.plotly_chart(fig, use_container_width=True)
with right:
    st.subheader("Weather and mobility")
    if not filtered_weather.empty:
        fig = px.scatter(
            filtered_weather,
            x="avg_temperature_c",
            y="trip_count",
            hover_name="pickup_date",
            hover_data={"total_precipitation_mm": ":.1f"},
            labels={
                "avg_temperature_c": "Average temperature (Â°C)",
                "trip_count": "Trips",
                "total_precipitation_mm": "Precipitation (mm)",
            },
        )
        fig.update_traces(marker={"size": 12})
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No matching weather observations for this date range.")

st.subheader("Top routes")
if not routes.empty:
    st.dataframe(
        routes[
            [
                "pickup_borough", "pickup_zone", "dropoff_borough",
                "dropoff_zone", "trip_count", "avg_trip_distance",
                "avg_trip_duration_minutes", "avg_fare_amount",
            ]
        ],
        use_container_width=True,
        hide_index=True,
    )

st.subheader("Data quality")
if not quality.empty:
    st.dataframe(quality, use_container_width=True, hide_index=True)
if not out_of_period.empty:
    with st.expander("Out-of-period trips retained for audit"):
        st.dataframe(out_of_period, use_container_width=True, hide_index=True)

st.caption("MetroPulse Â· Bronze â†’ Silver â†’ PostgreSQL Warehouse â†’ Gold analytics")
