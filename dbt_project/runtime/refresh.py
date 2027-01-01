"""Single owner for the capture, dbt build, reconciliation and atomic publication."""
import json
import os
import subprocess
import time
from pathlib import Path
from control import connection

MARTS = ["mart_daily","mart_customers","mart_products","mart_lifecycle","mart_cancellations"]


class Refresh:
    def __init__(self, fixture=""):
        self.db = connection()
        self.db.autocommit = True
        self.prefix = fixture
        self.source = fixture+"source" if fixture else "v2"
        self.capture = fixture+"capture_v2"
        self.work = fixture+"work_v2"
        self.report = fixture+"report_v2"
        with self.db.cursor() as c:
            c.execute("select pg_try_advisory_lock(%s)", (202711 if fixture else 202710,))
            if not c.fetchone()[0]:
                raise RuntimeError("Another refresh owner is active")
            c.execute(f"""create schema if not exists {self.report};
                create schema if not exists {self.capture};
                set search_path to {self.report},public;
                create table if not exists runs(
                    id bigserial primary key, started timestamptz default clock_timestamp(),
                    cutoff timestamptz, finished timestamptz, status text default 'running',
                    error text, checks jsonb);
                create table if not exists settings(
                    singleton boolean primary key check(singleton), minutes int default 15
                    check(minutes between 5 and 120), requested boolean default true,
                    heartbeat timestamptz);
                insert into settings(singleton) values(true) on conflict do nothing;
                update runs set status='failed',finished=now(),error='Runner interrupted' where status='running'""")

    def freeze(self, run):
        s, a = self.source, self.capture
        with self.db, self.db.cursor() as c:
            c.execute("set transaction isolation level repeatable read")
            c.execute("update runs set cutoff=statement_timestamp() where id=%s", (run,))
            c.execute(f"""create table if not exists {a}.events(
                event_id uuid primary key, order_id uuid, step int, payload jsonb, capture_id bigint);
                create table if not exists {a}.orders(
                order_id uuid primary key, step int,status text,amount_paise bigint,event_id uuid);
                insert into {a}.events select e.event_id,e.order_id,e.step,e.payload,%s
                from {s}.events e where not exists
                (select from {a}.events a where a.event_id=e.event_id);
                delete from {a}.orders;
                insert into {a}.orders select order_id,step,status,amount_paise,event_id from {s}.orders""",(run,))

    def reconcile(self,c):
        a,w = self.capture,self.work
        c.execute(f"""create temp view expected as select o.order_id,
            (e.payload->>'customer_id')::uuid customer_id,e.payload->>'sku' sku,
            (min((h.payload->>'event_ts')::timestamptz) at time zone 'UTC')::date report_date,
            case when bool_or(h.step=1) then o.amount_paise else 0 end placed_value,
            case when o.status='cancelled' then 0 else o.amount_paise end active_value,
            case when o.status='delivered' then o.amount_paise else 0 end delivered_value,
            (o.status='cancelled')::int cancellations
            from {a}.orders o join {a}.events e on e.event_id=o.event_id
            join {a}.events h on h.order_id=o.order_id group by o.order_id,e.payload""")
        for mart,key in zip(MARTS,["","customer_id,","sku,"]):
            c.execute(f"""with src as (select report_date,{key}count(*) orders,
                 sum(placed_value) p,sum(active_value) a,sum(delivered_value) d,sum(cancellations) x
                 from expected group by {key}report_date),
                 actual as (select report_date,{key}orders,placed_value,active_value,delivered_value,cancellations
                 from {w}.{mart})
                 (select * from src except all select * from actual)
                 union all (select * from actual except all select * from src) limit 1""")
            if c.fetchone():
                raise ValueError("Mismatch in "+mart)
        c.execute(f"""select count(*),sum(active_value),sum(delivered_value),sum(cancellations),
                   (select count(*) from {a}.events),(select count(*) from {w}.fct_order_events),
                   (select count(*) from {w}.fct_orders) from expected""")
        orders,active,delivered,cancelled,events,actual,total=c.fetchone()
        if events!=actual or orders!=total:
            raise ValueError("Fact count mismatch")
        c.execute("drop view pg_temp.expected")
        return dict(orders=orders,events=events,active_paise=int(active or 0),
                    delivered_paise=int(delivered or 0),cancelled=int(cancelled or 0))

    def execute(self, full=False):
        with self.db,self.db.cursor() as c:
            c.execute("update settings set requested=false,heartbeat=now()")
            c.execute("insert into runs default values returning id")
            run=c.fetchone()[0]
        try:
            self.freeze(run)
            env=dict(os.environ,DBT_ENV_SECRET_PASSWORD=Path("/keys/db").read_text().strip(),
                     CAPTURE_SCHEMA=self.capture,WORK_SCHEMA=self.work)
            result=subprocess.run(["dbt","build","--threads","1"]+(["--full-refresh"] if full else []),
                                  env=env,capture_output=True,text=True,timeout=300)
            summary=[line for line in result.stdout.splitlines() if "PASS=" in line]
            print(summary[-1:] or "dbt did not complete",flush=True)
            if result.returncode:
                errors=[line[:200] for line in result.stdout.splitlines()
                        if any(t in line for t in ("Error","Failure","FAIL ","ERROR ","LINE ","does not exist"))]
                print(errors[-8:],flush=True)
                raise ValueError("dbt build failed: "+" ".join(errors[-3:])[:500])
            with self.db,self.db.cursor() as c:
                checks=self.reconcile(c)
                for mart in MARTS:
                    c.execute(f"""create table if not exists {mart} as select * from {self.work}.{mart} with no data;
                              delete from {mart}; insert into {mart} select * from {self.work}.{mart};
                              create index if not exists {mart}_date on {mart}(report_date)""")
                c.execute("update runs set status='success',finished=clock_timestamp(),checks=%s where id=%s",
                          (json.dumps(checks),run))
                print("Published",checks,flush=True)
            return True
        except Exception as exc:
            error=str(exc)[:550] if isinstance(exc,ValueError) else type(exc).__name__
            print("Refresh failed",error,getattr(exc,"pgcode",None),flush=True)
            with self.db.cursor() as c:
                c.execute("update runs set status='failed',finished=now(),error=%s where id=%s",(error,run))
            return False

    def due(self):
        with self.db.cursor() as c:
            c.execute("""update settings set heartbeat=now() returning requested or
                coalesce((select finished from runs order by id desc limit 1),'-infinity')
                + make_interval(mins=>minutes)<=now()""")
            return c.fetchone()[0]

    def serve(self):
        while True:
            if self.due():
                with self.db.cursor() as c:
                    c.execute("select to_regclass('v2.orders'),to_regclass('v2.events')")
                    ready=all(c.fetchone())
                if ready:
                    with self.db.cursor() as c:
                        c.execute("select pg_try_advisory_lock(202712)")
                        if c.fetchone()[0]:
                            try:
                                self.execute()
                            finally:
                                c.execute("select pg_advisory_unlock(202712)")
            time.sleep(5)


if __name__=="__main__":
    Refresh().serve()
