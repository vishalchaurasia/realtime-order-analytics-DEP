"""Local order stream dashboard. All totals come from committed database rows."""
import os
from contextlib import closing
from pathlib import Path

import psycopg2
import streamlit as st
from kafka import KafkaConsumer
from kafka.errors import KafkaError

st.set_page_config(page_title="Order pipeline", layout="wide")
st.title("Order pipeline")
st.caption("Simulated orders from the running producer | All stored history | Refresh every 15 seconds")


@st.fragment(run_every=15)
def overview():
    broker, database, activity = st.columns(3)
    try:
        with closing(KafkaConsumer(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            api_version_auto_timeout_ms=3000, request_timeout_ms=12000,
            group_id=None, enable_auto_commit=False,
        )) as client:
            ready = "raw_orders" in client.topics()
        broker.metric("Kafka metadata", "Topic found" if ready else "Topic missing")
    except (KafkaError, OSError):
        broker.error("Kafka metadata unavailable")

    try:
        with closing(psycopg2.connect(
            host=os.environ["POSTGRES_HOST"], dbname=os.environ["POSTGRES_DB"],
            user=os.environ["POSTGRES_USER"], connect_timeout=3,
            password=Path(os.environ["POSTGRES_PASSWORD_FILE"]).read_text().strip(),
            options="-c statement_timeout=5000 -c default_transaction_read_only=on",
        )) as connection, connection.cursor() as cursor:
            cursor.execute("""
                SELECT count(*), count(DISTINCT order_id),
                       sum(amount) FILTER (WHERE status <> 'cancelled'),
                       max(ingested_at), max(ingested_at) >= now() - interval '90 seconds',
                       count(*) FILTER (WHERE status = 'cancelled')
                FROM raw.orders
            """)
            rows, orders, gross, latest, recent, cancelled = cursor.fetchone()
            cursor.execute("SELECT status, count(*) FROM raw.orders GROUP BY status ORDER BY status")
            statuses = cursor.fetchall()
    except (psycopg2.Error, OSError):
        database.error("Orders query unavailable")
        st.warning("Waiting for PostgreSQL and raw.orders. Totals unavailable.")
        return

    database.metric("PostgreSQL", "Readable")
    activity.metric("Ingestion", "Recent" if recent else "Stale" if latest else "Waiting")
    st.caption(f"Latest Spark batch (UTC)  {latest or 'No batch yet'} | Freshness threshold 90 seconds")
    a, b, c, d = st.columns(4)
    a.metric("Processed records", f"{rows:,}")
    b.metric("Distinct orders", f"{orders:,}")
    c.metric("Non-cancelled value (INR)", f"{gross:,.2f}" if gross is not None else "Unavailable")
    d.metric("Cancelled records", f"{cancelled:,}")
    if statuses:
        st.subheader("Records by status")
        st.bar_chart({"Status": [s for s, _ in statuses], "Records": [n for _, n in statuses]},
                     x="Status", y="Records")


st.info("Build 1 | Replays can inflate row totals and value. Ingestion freshness does not prove worker health.")
overview()
