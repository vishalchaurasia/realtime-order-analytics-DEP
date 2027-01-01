import json
import time
import os
from datetime import datetime, timedelta
from pathlib import Path

import psycopg2
from psycopg2.extras import Json, execute_values

from events import validate


def connect(database=None):
    return psycopg2.connect(host=os.environ["POSTGRES_HOST"],
                            dbname=database or os.environ["POSTGRES_DB"],
                            user=os.environ["POSTGRES_USER"],
                            password=Path(os.environ["POSTGRES_PASSWORD_FILE"]).read_text().strip())


def initialize(db):
    with db, db.cursor() as c:
        c.execute(Path(__file__).with_name("v2.sql").read_text())


def unique_fields(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate field")
    return result


def classify(c, raw, received):
    try:
        e = json.loads(bytes(raw).decode(), object_pairs_hook=unique_fields)
        ts = validate(e)
    except (ValueError, OverflowError, RecursionError):
        return "invalid"
    age = received - ts
    if age < timedelta(minutes=-2):
        return "invalid"
    late = age > timedelta(minutes=10)
    oid, eid, step = e["order_id"], e["event_id"], e["sequence"]
    c.execute("SELECT payload FROM v2.events WHERE event_id=%s", (eid,))
    prior = c.fetchone()
    if prior:
        if prior[0] != e:
            return "late_conflict" if late else "conflict"
        return "late" if late else "duplicate"

    c.execute("SELECT step,payload FROM v2.events WHERE order_id=%s", (oid,))
    for old, payload in c:
        if (old == step or (5 in (step, old) and 3 <= min(old, step) <= 4)
                or any(payload[k] != e[k] for k in ("customer_id", "sku", "amount_paise"))):
            return "late_conflict" if late else "conflict"
    if late:
        return "late"
    c.execute("INSERT INTO v2.events VALUES (%s,%s,%s,%s)", (eid, oid, step, Json(e)))
    c.execute("""
        INSERT INTO v2.orders VALUES (%s,%s,%s,%s,%s)
        ON CONFLICT(order_id) DO UPDATE SET step=excluded.step, status=excluded.status,
            event_id=excluded.event_id WHERE excluded.step > v2.orders.step
    """, (oid, step, e["status"], e["amount_paise"], eid))
    return "accepted"


def persist(db, generation, batch, rows, started=None):
    # Single topic, serialized writer. Exceptions roll back all tables and the ledger.
    with db, db.cursor() as c:
        c.execute("SELECT pg_advisory_xact_lock(202702)")
        identity = ("orders_v2", generation, batch)
        c.execute("SELECT 1 FROM v2.batches WHERE (query_name,generation,batch_id)=(%s,%s,%s)", identity)
        if c.fetchone():
            return False
        c.execute("""CREATE TEMP TABLE stage(p int, off bigint, received timestamptz,
                     raw bytea, repeated boolean, PRIMARY KEY(p,off)) ON COMMIT DROP""")
        execute_values(c, "INSERT INTO stage VALUES %s", rows)
        c.execute("""SELECT s.* FROM stage s LEFT JOIN v2.deliveries d
                     ON (s.p,s.off)=(d.partition_id,d.kafka_offset)
                     WHERE d.kafka_offset IS NULL ORDER BY s.p,s.off""")
        accepted_times = []
        for p, off, received, raw, repeated in c.fetchall():
            outcome = classify(c, raw, received)
            if started is not None and outcome == "accepted":
                accepted_times.append(datetime.fromisoformat(json.loads(bytes(raw))["event_ts"]))
            c.execute("INSERT INTO v2.deliveries VALUES (%s,%s,%s,%s,%s,%s)",
                      (p, off, received, raw, repeated, outcome))
        c.execute("INSERT INTO v2.batches(query_name,generation,batch_id) VALUES (%s,%s,%s)", identity)
        if started is not None:
            c.execute("""UPDATE v2.batches SET records=%s,duration_ms=%s,
                      event_to_commit_ms=extract(epoch from committed_at-%s::timestamptz)*1000,
                      latency_ms=extract(epoch from committed_at-%s::timestamptz)*1000
                      WHERE (query_name,generation,batch_id)=(%s,%s,%s)""",
                      (len(rows), round(1000*(time.monotonic()-started)), max(accepted_times, default=None),
                       max(r[2] for r in rows), *identity))
            c.execute("UPDATE v2.workers SET activity=clock_timestamp() WHERE role='consumer'")
        return True
