"""Local operations console. All worker actions go through the command ledger."""
import os
from contextlib import closing
from datetime import datetime, timezone

import psycopg2
import streamlit as st
from kafka import KafkaConsumer, TopicPartition
from kafka.errors import KafkaError

from control import connection, expire, OBSERVED, request, ROLES

st.set_page_config(page_title="Orders / Control center", layout="wide")
st.markdown("""<style>
.block-container{padding-top:3.5rem;max-width:1480px}
[data-testid=stMetric]{background:#141e32;border:1px solid #263651;border-radius:14px;
 padding:14px 16px;min-height:100px}
[data-testid=stMetricValue]{font-size:clamp(1.15rem,2vw,1.75rem);font-weight:650}
[data-testid=stMetricLabel]{color:#afc3de}
h1,h2,h3{letter-spacing:-.035em}
.node{background:#101c30;border:1px solid #293951;padding:16px;border-radius:12px;
 color:#b7c9e1;line-height:1.9;margin-bottom:14px}
.node b{color:#edf4ff}.node span{font-weight:600}
</style>""", unsafe_allow_html=True)
st.sidebar.markdown("### :material/hub: Order stream")
st.sidebar.caption("LOCAL  /  CONTROL CENTER")
pages = ["Overview", "Pipeline Controls", "Live Monitoring", "Data Quality", "Business Analytics"]
page = st.sidebar.radio("Workspace", pages, label_visibility="collapsed")
st.sidebar.divider()
st.sidebar.caption("Simulated orders  /  v2 data\n\nAll times UTC  /  Local access")
st.title(page)


@st.cache_data(ttl=6, show_spinner=False)
def offsets():
    with closing(KafkaConsumer(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                              group_id=None, enable_auto_commit=False,
                              api_version_auto_timeout_ms=3000, request_timeout_ms=12000)) as k:
        parts = k.partitions_for_topic("orders_v2") or set()
        keys = [TopicPartition("orders_v2", p) for p in sorted(parts)]
        return {p.partition: n for p, n in k.end_offsets(keys).items()} if keys else {}


def cards(items):
    for column, (name, value) in zip(st.columns(len(items)), items):
        column.metric(name, value)


def table(c, sql, params=()):
    c.execute(sql, params)
    cols = [d.name for d in c.description]
    rows = [dict(zip(cols, r)) for r in c.fetchall()]
    if rows:
        st.dataframe(rows, hide_index=True, use_container_width=True)
    else:
        st.caption("No matching records")
    return rows


def send(role, action, rate=None):
    try:
        with closing(connection()) as db:
            ids = request(db, role, action, rate)
        st.toast("Command " + ", ".join(map(str, ids)) + " submitted")
    except (ValueError, psycopg2.Error):
        st.warning("Request unavailable. Check connection and pending commands.")


def controls(c, workers):
    st.caption("Logical workers only. Kafka, PostgreSQL, dashboard and supervisors stay online.")
    for col, action in zip(st.columns(3), ["start", "stop", "restart"]):
        col.button(action.title()+" all", on_click=send, args=("all", action), use_container_width=True)
    for role, col in zip(("producer", "consumer"), st.columns(2)):
        with col.container(border=True):
            state, rate = workers[role]
            st.markdown(f"#### {role.title()}  /  {state}")
            for side, actions in zip(st.columns(2), [("start","pause","restart"),("stop","resume")]):
                for action in actions:
                    side.button(action.title(), key=role+action, on_click=send,
                                args=(role, action), use_container_width=True)
            if role == "producer":
                value = st.slider("Target events per second", 1, 5, rate, key="target")
                st.button("Apply rate", on_click=send, args=(role, "rate", value))
                st.caption(f"Applied target: {rate}/s. Actual rate depends on acknowledgements.")
            else:
                st.caption("Pause waits for the current Spark run. Kafka buffers new events until retention expires.")
    st.subheader("Command history")
    table(c, "SELECT id,role,action,rate,result,issued,finished FROM v2.commands ORDER BY id DESC LIMIT 30")


def render(c):
    expire(c)
    c.execute(f"SELECT role,{OBSERVED},rate FROM v2.workers")
    workers = {role: (state, rate) for role,state,rate in c.fetchall()}
    if page == pages[1]:
        controls(c, workers)
        return
    c.execute("SELECT key,n FROM v2.totals")
    t = dict(c.fetchall())
    business = [("Accepted events", f"{t.get('accepted',0):,}"), ("Unique orders", f"{t['orders']:,}"),
                ("Non-cancelled value (INR)", f"{t['value']/100:,.2f}")]
    if page == pages[3]:
        cards([business[0], ("Duplicates", t.get("duplicate",0)), ("Invalid", t.get("invalid",0)),
               ("Conflicts", t.get("conflict",0)+t.get("late_conflict",0)),
               ("Late", t.get("late",0)+t.get("late_conflict",0))])
        rejected = sum(t.get(k,0) for k in ("invalid","conflict","late_conflict"))
        st.subheader(f"Quarantine  /  {rejected:,} rejected")
        st.caption("Late conflicts count in both categories. Invalid = contract or future skew. Conflict = identity, sequence or order attributes. Late = over 10 minutes before broker append.")
        reason = st.selectbox("Outcome", ["All","invalid","conflict","late","late_conflict"])
        table(c, """SELECT received,partition_id,kafka_offset,outcome AS reason,
                 encode(substring(payload from 1 for 400),'escape') AS preview
                 FROM v2.quarantine WHERE %s='All' OR outcome=%s ORDER BY received DESC LIMIT 50""", (reason,reason))
        return
    if page == pages[4]:
        cards(business)
        st.caption("All-time totals from v2. Breakdowns cover up to 1,000 current orders sorted by order ID. City is unavailable in the v2 contract. No dbt models.")
        for col, field in zip(st.columns(3), ["status","sku","customer_id"]):
            with col:
                st.subheader(field.replace("_"," ").title())
                table(c, f"""WITH sample AS (SELECT o.status,e.payload FROM v2.orders o
                        JOIN v2.events e USING(event_id) ORDER BY o.order_id LIMIT 1000)
                        SELECT {('status' if field=='status' else "payload->>'"+field+"'")} AS label,
                        count(*) AS orders FROM sample GROUP BY 1 ORDER BY 2 DESC LIMIT 15""")
        return
    try:
        ends = offsets()
    except (KafkaError, OSError):
        ends = {}
    lag = []
    for p, end in ends.items():
        c.execute("SELECT max(kafka_offset)+1 FROM v2.deliveries WHERE partition_id=%s", (p,))
        done = c.fetchone()[0]
        lag.append(dict(partition=p, kafka_end=end, committed_next=done,
                        backlog=end-done if done is not None and end>=done else None))
    c.execute("""SELECT max(committed_at),sum(records) FILTER(WHERE committed_at>now()-interval '60 seconds')
                 FROM (SELECT * FROM v2.batches ORDER BY committed_at DESC LIMIT 100) b""")
    latest, processed = c.fetchone()
    speed = f"{(processed or 0)/60:.2f}/s" if latest else "Unavailable"
    if page == pages[0]:
        nodes = [("Producer",workers["producer"][0]),("Kafka","Topic found" if ends else "Unknown"),
                 ("Spark",workers["consumer"][0]),("PostgreSQL","Readable"),("Streamlit","Serving")]
        for col,(label,state) in zip(st.columns(5),nodes):
            color = "#50dcc4" if state in ("running","Readable","Topic found","Serving") else "#ffbb74"
            col.markdown(f'<div class="node"><b>{label}</b> &rarr;<br><span style="color:{color}">{state}</span></div>',unsafe_allow_html=True)
        cards(business)
        cards([("Processing / 60s",speed),("Committed batches",t["batches"]),
               ("Latest commit UTC",latest.strftime("%H:%M:%S") if latest else "Waiting")])
        age = (datetime.now(timezone.utc)-latest).total_seconds() if latest else None
        st.caption(f"Batch freshness: {int(age)} seconds since commit" if latest else "No committed batch yet")
        st.caption("Worker states use heartbeats. Kafka and PostgreSQL indicate connectivity. Freshness measures data activity.")
        if age is not None and age > 90:
            st.warning("No new batch in 90 seconds. Check producer activity and worker states.")
        st.subheader("Recent batch volume")
        c.execute("SELECT committed_at,records FROM v2.batches ORDER BY committed_at DESC LIMIT 30")
        data = [(ts,n) for ts,n in c.fetchall() if n is not None]
        if data:
            st.bar_chart({"Time":[str(ts.time())[:8] for ts,n in reversed(data)],
                          "Deliveries":[n for ts,n in reversed(data)]}, x="Time",y="Deliveries",color="#42D4C0",height=195)
        return
    c.execute("SELECT count(*) FROM v2.acks WHERE at>now()-interval '60 seconds'")
    cards([("Producer ACK / 60s",f"{c.fetchone()[0]/60:.2f}/s"),("Spark deliveries / 60s",speed)])
    st.subheader("Source offsets")
    if lag:
        st.dataframe(lag,hide_index=True,use_container_width=True)
    else:
        st.warning("Kafka offsets unavailable")
    st.caption("Backlog = Kafka next offset less the next PostgreSQL-committed source offset. Samples can differ by several seconds. No consumer-group estimates.")
    table(c, f"SELECT role,{OBSERVED} AS observed,beat,activity,error FROM v2.workers")
    st.subheader("Batch history")
    table(c, """SELECT batch_id,committed_at,records,duration_ms,latency_ms AS broker_ms,event_to_commit_ms
             FROM v2.batches ORDER BY committed_at DESC LIMIT 30""")
    st.caption("Rates use the last 60 seconds. Duration covers Spark collection and sink writes before commit. Broker ms and event-to-commit ms measure newest append and newest accepted event timestamp to database marker respectively. Clock skew can affect both. Earlier batches lack timings. Heartbeats older than 30s show unknown.")


@st.fragment(run_every=5 if page==pages[1] else 15)
def refresh():
    try:
        with closing(connection()) as db, db.cursor() as c:
            db.autocommit = True
            c.execute("SET statement_timeout='4s'")
            render(c)
    except psycopg2.Error:
        st.warning("Database or control schema unavailable. Waiting for workers.")


refresh()
