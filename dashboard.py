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
st.caption("Simulated orders from the running producer | Build 2 history | Refresh every 15 seconds")


@st.fragment(run_every=15)
def overview():
    broker, database, activity = st.columns(3)
    try:
        with closing(KafkaConsumer(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            api_version_auto_timeout_ms=3000, request_timeout_ms=12000,
            group_id=None, enable_auto_commit=False,
        )) as client:
            ready = "orders_v2" in client.topics()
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
                SELECT count(*) FILTER (WHERE outcome='accepted'),
                       count(*) FILTER (WHERE outcome='duplicate'),
                       count(*) FILTER (WHERE outcome IN ('invalid','conflict','late_conflict')),
                       count(*) FILTER (WHERE outcome IN ('late','late_conflict')),
                       (SELECT count(*) FROM v2.orders),
                       (SELECT sum(amount_paise) FROM v2.orders WHERE status <> 'cancelled'),
                       (SELECT count(*) FROM v2.batches),
                       (SELECT max(committed_at) FROM v2.batches),
                       (SELECT max(committed_at) >= now()-interval '90 seconds' FROM v2.batches)
                FROM v2.deliveries
            """)
            accepted, duplicates, rejected, late, orders, gross, batches, latest, recent = cursor.fetchone()
            cursor.execute("SELECT status,count(*) FROM v2.orders GROUP BY status ORDER BY status")
            statuses = cursor.fetchall()
    except (psycopg2.Error, OSError):
        database.error("Orders query unavailable")
        st.warning("Waiting for PostgreSQL and v2 tables. Totals unavailable.")
        return

    database.metric("PostgreSQL", "Readable")
    activity.metric("Ingestion", "Recent" if recent else "Stale" if latest else "Waiting")
    st.caption(f"Last database commit (UTC)  {latest or 'No batch yet'} | Freshness threshold 90 seconds")
    a, b, c, d = st.columns(4)
    a.metric("Accepted events", f"{accepted:,}")
    b.metric("Unique orders", f"{orders:,}")
    c.metric("Non-cancelled order value (INR)", f"{gross / 100:,.2f}" if gross is not None else "Unavailable")
    d.metric("Committed batches", f"{batches:,}")
    a, b, c = st.columns(3)
    a.metric("Duplicate deliveries", f"{duplicates:,}")
    b.metric("Rejected events", f"{rejected:,}")
    c.metric("Late events", f"{late:,}")
    st.caption("Rejected includes invalid and conflicting events. Late conflicts appear in both rejection and late counts.")
    if statuses:
        st.subheader("Orders by status")
        st.bar_chart({"Status": [s for s, _ in statuses], "Orders": [n for _, n in statuses]},
                     x="Status", y="Orders")


st.info("Build 2 | Value uses the latest accepted state per order. Ingestion freshness does not prove worker health.")
overview()
