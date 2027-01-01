"""Run only in a disposable consumer container. No normal checkpoint writes."""
import json
import time
from lab import record
import os
import sys
from pathlib import Path
from datetime import datetime, timezone, timedelta
from uuid import UUID, uuid4
from unittest.mock import Mock, patch

import psycopg2
from kafka import KafkaAdminClient, KafkaProducer, KafkaConsumer, TopicPartition
from kafka.admin import NewTopic
from kafka.errors import KafkaTimeoutError
from pyspark.errors import StreamingQueryException

from events import lifecycle, validate, publish
from integrity import connect, persist
from control import bootstrap
from stream_v2 import session, stream


def snapshot(db):
    with db, db.cursor() as c:
        c.execute("""SELECT (SELECT count(*) FROM v2.events), count(*), sum(amount_paise),
                  max(step), (SELECT count(*) FROM v2.batches) FROM v2.orders""")
        return c.fetchone()


def main():
    def encode(e):
        return json.dumps(e).encode()

    manifest = Path("/tmp/fixture.json")
    resume = sys.argv[1:] == ["resume"]
    if resume:
        name, stamp = json.loads(manifest.read_text())
        assert name.startswith("fixture_") and UUID(name[8:]).hex == name[8:]
        now = datetime.fromisoformat(stamp)
    else:
        name = "fixture_" + uuid4().hex
        print("Isolated resources", name, flush=True)
        admin = connect()
        admin.autocommit = True
        with admin.cursor() as c:
            c.execute("CREATE DATABASE " + name)
        admin.close()
        now = datetime.now(timezone.utc)
        manifest.write_text(json.dumps([name, now.isoformat()]))
    db = connect(name)
    bootstrap(db)
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    placed, confirmed, shipped, delivered = lifecycle(UUID(int=1), UUID(int=2), "sku", 12500, now)
    if not resume:
        assert validate(placed) == now
        for invalid in [None, {}, dict(placed, version=1), dict(placed, amount_paise=True),
                        dict(placed, event_id="bad"), dict(placed, status="cancelled")]:
            try:
                validate(invalid)
            except ValueError:
                continue
            raise AssertionError(invalid)
        fake = Mock()
        fake.send.return_value.get.side_effect = KafkaTimeoutError()
        with patch("events.time.sleep"):
            try:
                publish(fake, placed)
            except KafkaTimeoutError:
                assert fake.send.call_count == 3
            else:
                raise AssertionError("unconfirmed send")
        generation = str(uuid4())
        try:
            persist(db, generation, 0, [(0, 0, now, encode(placed), False), (0, 1, now, b"bad", None)])
        except psycopg2.errors.NotNullViolation:
            assert snapshot(db) == (0, 0, None, None, 0)
        else:
            raise AssertionError("rollback missing")
        print("PASS contracts, delivery failure, transaction rollback", flush=True)
        client = KafkaAdminClient(bootstrap_servers=servers)
        client.create_topics([NewTopic(name, 1, 1, topic_configs={"message.timestamp.type": "LogAppendTime"})])
        client.close()
        blocker=connect(name)
        with blocker.cursor() as lock:
            lock.execute("lock v2.deliveries in access exclusive mode")
            with db,db.cursor() as c:
                c.execute("set lock_timeout='300ms'")
            try:
                persist(db,generation,0,[(0,0,now,encode(placed),False)])
            except psycopg2.errors.LockNotAvailable:
                pass
            else:
                raise AssertionError("expected sink timeout")
        blocker.rollback()
        blocker.close()
        with db,db.cursor() as c:
            c.execute("reset lock_timeout")
        assert snapshot(db)==(0,0,None,None,0)
        record(fixture=name,after_blocked_write_events=0)
    producer = KafkaProducer(bootstrap_servers=servers, acks="all")
    checkpoint = "/tmp/" + name
    spark = session()

    def send(*events):
        for e in events:
            producer.send(name, value=encode(e)).get(timeout=15)

    def consume(hook=None):
        stream(spark, db, name, checkpoint, once=True, after_commit=hook)

    observer=KafkaConsumer(bootstrap_servers=servers,group_id=None,enable_auto_commit=False)
    tp=TopicPartition(name,0)
    def backlog():
        with db,db.cursor() as c:
            c.execute("select coalesce(max(kafka_offset)+1,0) from v2.deliveries")
            return observer.end_offsets([tp])[tp]-c.fetchone()[0]

    if not resume:
        send(placed, placed, shipped, dict(placed, amount_paise=9), {},
             dict(delivered, event_ts=(now-timedelta(minutes=20)).isoformat()))
        producer.send(name,value=b"{malformed").get(timeout=15)
        consume()
        assert snapshot(db) == (2, 1, 12500, 3, 1), snapshot(db)
        empty=backlog()
        send(placed, confirmed)
        queued=backlog()
        assert (empty,queued)==(0,2)
        record(before_pause=empty,buffered=queued)

        def crash():
            Path("/tmp/crash_time").write_text(str(time.monotonic()))
            raise RuntimeError("FIXTURE_POST_COMMIT")

        try:
            consume(crash)
        except StreamingQueryException as exc:
            assert "FIXTURE_POST_COMMIT" in str(exc)
        else:
            raise AssertionError("failure missing")
        assert snapshot(db) == (3, 1, 12500, 3, 2)
        record(before_replay=list(snapshot(db)),drained=backlog())
        print("PASS injected failure after commit", snapshot(db), flush=True)
        spark.stop()
        producer.close()
        db.close()
        return
    before = snapshot(db)
    assert before == (3, 1, 12500, 3, 2), before
    consume()
    assert before == snapshot(db)
    duration=time.monotonic()-float(Path("/tmp/crash_time").read_text())
    assert backlog()==0
    record(after_replay=list(snapshot(db)),recovery_seconds=round(duration,3))
    print("PASS after commit, after restart", before, snapshot(db), flush=True)
    assert not persist(db, json.loads(open(checkpoint + "/metadata").read())["id"], 1, [])
    with db, db.cursor() as c:
        c.execute("SELECT outcome,count(*) FROM v2.deliveries GROUP BY outcome")
        counts = dict(c.fetchall())
        print(counts, flush=True)
        assert counts == dict(accepted=3, duplicate=2, conflict=1, invalid=2, late=1)
        c.execute("SELECT count(*) FROM v2.deliveries WHERE spark_repeat")
        assert c.fetchone()[0] == 2
        c.execute("SELECT count(*) FROM v2.quarantine")
        assert c.fetchone()[0] == 4
        c.execute("SELECT count(*) FROM v2.deliveries WHERE outcome IN ('accepted','duplicate')")
        assert c.fetchone()[0] == 5
    send(delivered)
    consume()
    assert snapshot(db) == (4, 1, 12500, 4, 3)
    print("PASS checkpoint continuation and reconciliation", snapshot(db), flush=True)
    with db, db.cursor() as c:
        c.execute("SELECT key,n FROM v2.totals")
        totals = dict(c.fetchall())
        assert totals["value"] == 12500 and totals["orders"] == 1 and totals["accepted"] == 4
        c.execute("select event_id::text from v2.events")
        assert {v[0] for v in c}=={e["event_id"] for e in (placed,confirmed,shipped,delivered)}
        c.execute("select status from v2.orders")
        assert c.fetchone()==("delivered",)
        record(final=totals,financial_delta_paise=totals["value"]-12500,latest="delivered")
        print("PASS transactional rollups", totals, flush=True)
    producer.close()
    db.close()
    spark.stop()


if __name__ == "__main__":
    main()
