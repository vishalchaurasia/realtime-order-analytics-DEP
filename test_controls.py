"""Acceptance against local running workers. Finish with both running at 1/s."""
import os
import time
from kafka import KafkaConsumer, TopicPartition
from streamlit.testing.v1 import AppTest
from control import connection, request, OBSERVED, ROLES

db = connection()
db.autocommit = True


def rows(sql, params=()):
    with db.cursor() as c:
        c.execute(sql, params)
        return c.fetchall()


def wait(check):
    for _ in range(110):
        if check():
            return
        time.sleep(1)
    raise AssertionError(rows("SELECT role,state,error FROM v2.workers"))


def states():
    return dict(rows(f"SELECT role,{OBSERVED} FROM v2.workers"))


def command(role, action, rate=None):
    ids = request(db, role, action, rate)
    assert ids == request(db, role, action, rate)
    wait(lambda: rows("SELECT bool_and(result='acknowledged') FROM v2.commands WHERE id=ANY(%s)", (ids,))[0][0])
    print(action, role, rate, ids, states(), flush=True)


def identity():
    return rows("SELECT role,instance FROM v2.workers ORDER BY role"), rows(
        "SELECT generation FROM v2.batches ORDER BY committed_at DESC LIMIT 1")


def lag():
    return kafka.end_offsets([tp])[tp] - rows(
        "SELECT max(kafka_offset)+1 FROM v2.deliveries WHERE partition_id=0")[0][0]


kafka = KafkaConsumer(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                      group_id=None, enable_auto_commit=False)
tp = TopicPartition("orders_v2", 0)
wait(lambda: set(states().values()) == {"running"})
wait(lambda: rows("SELECT EXISTS(SELECT FROM v2.batches WHERE committed_at > now()-interval '60 seconds')")[0][0])
baseline = identity()
app = AppTest.from_file("dashboard.py", default_timeout=40).run()
for page in app.radio[0].options + ["Pipeline Controls"]:
    app.radio[0].set_value(page).run()
    assert not app.exception and not app.warning, page
    print("PASS",page,flush=True)
app.button(key="consumerpause").click().run()
wait(lambda: states()["consumer"] == "paused")
start = lag()
app.slider[0].set_value(3).run()
next(b for b in app.button if b.label=="Apply rate").click().run()
wait(lambda: rows("SELECT rate FROM v2.workers WHERE role='producer'")[0][0] == 3)
time.sleep(6)
command("producer","pause")
peak = lag()
assert peak >= start+10, (start,peak)
command("consumer","resume")
wait(lambda: lag()==0)
print("PASS lag",start,peak,lag(),flush=True)
command("producer","rate",1)
command("producer","resume")
command("all","stop")
assert set(states().values()) == {"stopped"}
next(b for b in app.button if b.label=="Start all").click().run()
wait(lambda: set(states().values()) == {"running"})
command("all","restart")
assert set(states().values()) == {"running"}
latest = rows("SELECT max(batch_id) FROM v2.batches")
wait(lambda: rows("SELECT max(batch_id) FROM v2.batches") > latest)
assert baseline == identity()
assert rows("""SELECT (SELECT count(*) FROM v2.events)=(SELECT n FROM v2.totals WHERE key='accepted'),
               (SELECT count(distinct order_id) FROM v2.events)=(SELECT count(*) FROM v2.orders),
               (SELECT sum(amount_paise) FROM v2.orders WHERE status!='cancelled')=
               (SELECT n FROM v2.totals WHERE key='value'),
               (SELECT sum((payload->>'amount_paise')::bigint) FROM
                 (SELECT DISTINCT ON(order_id) payload FROM v2.events ORDER BY order_id,step DESC) s
                 WHERE payload->>'status'!='cancelled')=(SELECT n FROM v2.totals WHERE key='value')""") == [(True,)*4]
assert rows(f"SELECT {OBSERVED} FROM (SELECT now()-interval '31s' beat,'running' state) s")==[("unknown",)]
try:
    request(db,"producer","rate",100)
except ValueError:
    pass
else:
    raise AssertionError("invalid command allowed")
print("PASS checkpoint, supervisor identity, financial reconciliation, stale detection and validation")
kafka.close()
db.close()
