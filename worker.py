"""Cooperative worker supervisor. Only this process owns the session lock."""
import json
import os
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from control import bootstrap, connection, expire, ROLES, TARGET


def supervise(role):
    db = connection()
    with db, db.cursor() as c:
        c.execute("SELECT pg_try_advisory_lock(%s)", (202703 + ROLES.index(role),))
        if not c.fetchone()[0]:
            raise SystemExit("Worker already owned")
    bootstrap(db)
    instance = str(uuid4())
    with db, db.cursor() as c:
        c.execute("UPDATE v2.workers SET instance=%s,state='starting',beat=now() WHERE role=%s",
                  (instance, role))
    spark = client = query = sink = None
    pending_events = iter(())
    active = False
    next_run = 0
    blocked = False
    restarting = None
    error = None
    previous = (time.monotonic(),time.process_time())
    while True:
        clock, cpu = time.monotonic(), time.process_time()
        usage = (cpu-previous[1])*100/max(0.001,clock-previous[0])
        previous = clock,cpu
        rss = int(Path("/proc/self/statm").read_text().split()[1])*os.sysconf("SC_PAGE_SIZE")/2**20
        current = Path("/sys/fs/cgroup/memory.current")
        memory = int(current.read_text())/2**20 if current.exists() else None
        busy = query is not None and query.isActive
        with db, db.cursor() as c:
            expire(c)
            c.execute("SELECT desired,rate FROM v2.workers WHERE role=%s FOR UPDATE", (role,))
            desired, rate = c.fetchone()
            c.execute("SELECT id,action,rate FROM v2.commands WHERE role=%s AND result='pending'", (role,))
            cmd = c.fetchone()
            if cmd:
                ident, action, value = cmd
                if action == "rate":
                    rate = value
                else:
                    desired = TARGET[action]
                    blocked = False
                    error = None
            restart = cmd and action == "restart" and restarting != ident
            stopping = desired != "running" or restart
            if blocked:
                state = "failed"
            elif stopping and active:
                state = "stopping"
            elif restart or (desired == "running" and not active):
                state = "starting"
            else:
                state = desired
            c.execute("""UPDATE v2.workers SET rss_mib=%s,cpu_pct=%s,container_mib=%s,desired=%s,rate=%s,state=%s,beat=now(),error=%s
                         WHERE role=%s""", (rss, usage, memory, desired, rate, state, error, role))
            if cmd and (action == "rate" or (state == desired and not restart)):
                c.execute("UPDATE v2.commands SET result='acknowledged',finished=now() WHERE id=%s", (ident,))
        try:
            if busy:
                time.sleep(0.8)
                continue
            if query is not None:
                failure = query.exception()
                query = None
                if failure:
                    raise failure
            if stopping or blocked:
                if client:
                    client.close(timeout=10)
                    client = None
                if sink and desired != "paused":
                    sink.close()
                    sink = None
                active = False
                if restart:
                    restarting = ident
                    next_run = 0
                time.sleep(0.5)
                continue
            if role == "producer":
                from order_producer import PRODUCTS, create_producer
                from events import lifecycle, publish
                from uuid import UUID, uuid5
                if not client:
                    client = create_producer()
                event = next(pending_events, None)
                if event is None:
                    order = uuid4()
                    product = PRODUCTS[order.int % len(PRODUCTS)]
                    customer = uuid5(UUID(int=0), str(order.int % 50))
                    pending_events = lifecycle(order, customer, product["product_id"],
                                               product["price"] * 100, datetime.now(timezone.utc),
                                               order.int % 7 == 0)
                    event = next(pending_events)
                event["event_ts"] = datetime.now(timezone.utc).isoformat()
                publish(client, event)
                with db, db.cursor() as c:
                    c.execute("INSERT INTO v2.acks DEFAULT VALUES")
                    c.execute("""DELETE FROM v2.acks WHERE ctid IN
                                 (SELECT ctid FROM v2.acks WHERE at<now()-interval '1 hour' LIMIT 10)""")
                    c.execute("UPDATE v2.workers SET activity=now() WHERE role='producer'")
                active = True
                time.sleep(1 / rate)
            elif not active or time.monotonic() >= next_run:
                from stream_v2 import session, stream
                checkpoint = os.environ["CHECKPOINT_PATH"]
                metadata = Path(checkpoint) / "metadata"
                with db, db.cursor() as c:
                    c.execute("SELECT generation::text,batch_id FROM v2.batches ORDER BY committed_at DESC LIMIT 1")
                    prior = c.fetchone()
                if prior and (not metadata.exists() or json.loads(metadata.read_text())["id"] != prior[0]):
                    raise RuntimeError("Checkpoint identity mismatch")
                if prior and not (metadata.parent / "offsets" / str(prior[1])).is_file():
                    raise RuntimeError("Missing checkpoint offset log")
                spark = spark or session()
                sink = sink or connection()
                query = stream(spark, sink, "orders_v2", checkpoint, once=True, supervised=True)
                active = True
                next_run = time.monotonic() + 10
            else:
                time.sleep(0.7)
        except Exception as exc:
            traceback.print_exc()
            error = type(exc).__name__
            blocked, active = True, False
            if sink:
                sink.close()
                sink = None
            with db, db.cursor() as c:
                c.execute("UPDATE v2.workers SET state='failed',error=%s WHERE role=%s", (error, role))
                if cmd:
                    c.execute("""UPDATE v2.commands SET result='failed',finished=now()
                                 WHERE id=%s AND result='pending'""", (ident,))


if __name__ == "__main__":
    supervise(sys.argv[1])
