"""Live dashboard for the simulated sensor network."""

import os

import altair as alt
import pandas as pd
import psycopg
import streamlit as st

st.set_page_config(page_title="Air quality live", layout="wide")
st.title("Neighborhood air quality")
st.caption("Synthetic sensor readings, not real measurements. Refreshes every 5 seconds.")


@st.fragment(run_every=5)
def live_dashboard():
    database_url = os.environ.get("DATABASE_URL") or st.secrets["DATABASE_URL"]
    with psycopg.connect(database_url) as connection:
        with connection.cursor() as cursor:
            cursor.execute("""
                SELECT count(*), avg(pm25_ug_m3),
                       count(*) FILTER (WHERE pm25_ug_m3 > 35.4), max(observed_at)
                FROM readings
            """)
            count, average, high_count, latest = cursor.fetchone()
            cursor.execute("""
                SELECT observed_at, sensor_id, neighborhood, site_type,
                       pm25_ug_m3, temperature_c, humidity_pct
                FROM readings
                WHERE observed_at >= now() - interval '1 hour'
                ORDER BY observed_at DESC LIMIT 5000
            """)
            readings = pd.DataFrame(cursor.fetchall(), columns=[
                "observed_at", "sensor_id", "neighborhood", "site_type",
                "pm25_ug_m3", "temperature_c", "humidity_pct",
            ])
            cursor.execute("""
                SELECT minute, neighborhood, sample_count,
                       pm25_sum / sample_count AS mean_pm25, high_reading_count
                FROM minute_air_quality
                WHERE minute >= now() - interval '1 hour'
                ORDER BY minute DESC, neighborhood
            """)
            minutes = pd.DataFrame(cursor.fetchall(), columns=[
                "minute", "neighborhood", "sample_count", "mean_pm25", "high_reading_count",
            ])

    columns = st.columns(4)
    columns[0].metric("Readings stored", f"{count:,}")
    columns[1].metric("Mean PM2.5 (µg/m³)", f"{average:.1f}" if average is not None else "—")
    columns[2].metric("Readings above 35.4 µg/m³", f"{high_count:,}")
    columns[3].metric("Latest reading (UTC)", latest.strftime("%H:%M:%S") if latest else "—")
    if readings.empty:
        st.info("Waiting for sensor readings.")
        return

    st.subheader("PM2.5 readings over the last hour")
    st.altair_chart(
        alt.Chart(readings).mark_line(point=True).encode(
            x=alt.X("observed_at:T", title="Time"),
            y=alt.Y("pm25_ug_m3:Q", title="PM2.5 (µg/m³)"),
            color=alt.Color("neighborhood:N", title="Neighborhood"),
            tooltip=["observed_at:T", "neighborhood:N", "pm25_ug_m3:Q"],
        ), use_container_width=True,
    )
    left, right = st.columns(2)
    with left:
        st.subheader("Mean PM2.5 by neighborhood")
        st.altair_chart(
            alt.Chart(readings).mark_bar().encode(
                x=alt.X("neighborhood:N", sort="-y", title="Neighborhood"),
                y=alt.Y("mean(pm25_ug_m3):Q", title="Mean PM2.5 (µg/m³)"),
                color=alt.Color("neighborhood:N", legend=None),
            ), use_container_width=True,
        )
    with right:
        st.subheader("Temperature and humidity")
        st.altair_chart(
            alt.Chart(readings).mark_circle(size=60, opacity=0.6).encode(
                x=alt.X("temperature_c:Q", title="Temperature (°C)"),
                y=alt.Y("humidity_pct:Q", title="Relative humidity (%)"),
                color=alt.Color("site_type:N", title="Site type"),
                tooltip=["sensor_id:N", "temperature_c:Q", "humidity_pct:Q"],
            ), use_container_width=True,
        )
    st.subheader("Consumer-computed minute averages")
    st.caption("UTC minute and neighborhood; high readings exceed 35.4 µg/m³.")
    if minutes.empty:
        st.info("Waiting for minute aggregates.")
    else:
        st.dataframe(minutes, use_container_width=True, hide_index=True)
    st.subheader("Latest readings")
    st.dataframe(readings.head(20), use_container_width=True, hide_index=True)


live_dashboard()
