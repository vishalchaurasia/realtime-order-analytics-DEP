"""Deterministic isolated schemas. Run in a one-off analytics container."""
from uuid import UUID, uuid4
import json
from refresh import Refresh,MARTS

r=Refresh("fixture_"+uuid4().hex[:10]+"_")
try:
    Refresh(r.prefix)
except RuntimeError as exc:
    assert "Another refresh" in str(exc)
else:
    raise AssertionError("runner overlap")
assert r.due()
s=r.source
c=r.db.cursor()
c.execute(f"""create schema {s};
 create table {s}.orders(like v2.orders including indexes);
 create table {s}.events(like v2.events including indexes)""")


def event(order,step,stamp):
    oid=str(UUID(int=order))
    eid=str(UUID(int=order*100+step))
    status=["placed","confirmed","shipped","delivered","cancelled"][step-1]
    payload=dict(version=2,order_id=oid,event_id=eid,sequence=step,event_ts=stamp+"+00:00",
                 sku="S"+str(order),customer_id=str(UUID(int=order+10)),
                 amount_paise=order*10000,status=status)
    c.execute(f"insert into {s}.events values(%s,%s,%s,%s)",(eid,oid,step,json.dumps(payload)))
    c.execute(f"""insert into {s}.orders as o values(%s,%s,%s,%s,%s)
          on conflict(order_id) do update set step=excluded.step,status=excluded.status,
          event_id=excluded.event_id where excluded.step>o.step""",(oid,step,status,order*10000,eid))


def snapshot(published=False):
    data={}
    names=MARTS if published else MARTS+["fct_order_events","fct_orders","dim_customers","dim_products","dim_date"]
    for name in names:
        schema=r.report if published else r.work
        c.execute(f"select to_jsonb(t) from {schema}.{name} t order by to_jsonb(t)")
        data[name]=c.fetchall()
    return data


event(1,2,"2026-02-01T00:01:00")
event(2,1,"2026-01-31T16:00:00")
assert r.execute()
assert not r.due()
c.execute("update settings set minutes=5")
c.execute("update runs set finished=now()-interval '6 minutes'")
assert r.due()
print("PASS lock and scheduled refresh decision",flush=True)
c.execute("select count(*) from mart_daily")
assert c.fetchone()==(2,)
event(1,1,"2026-01-31T23:59:00")
event(1,4,"2026-02-01T00:02:00")
event(2,5,"2026-01-31T16:01:00")
assert r.execute()
c.execute("select report_date::text,orders,active_value,delivered_value,cancellations from mart_daily")
assert c.fetchall()==[("2026-01-31",2,10000,10000,1)]
expected=snapshot()
assert r.execute() and snapshot()==expected
assert r.execute(full=True) and snapshot()==expected
print("PASS late placement, corrected cohort, cancellation, idempotence and full equivalence",flush=True)
published=snapshot(True)
event(1,3,"2026-02-01T00:03:00")
assert not r.execute() and published==snapshot(True)
c.execute("select status,error from runs order by id desc limit 1")
status,error=c.fetchone()
assert status=="failed" and "lifecycle" in error
print("PASS rejected chronology retained previous publication",flush=True)
