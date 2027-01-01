"""Read-only lab evidence and allowlisted launch instructions."""
import streamlit as st

SUITES = {
    "Recovery": "Inject duplicate, malformed, invalid, conflicting, late and out-of-order events. Block a database write, buffer Kafka events and fail Spark after commit. Restart on the same checkpoint.",
    "Benchmark": "One partition, 1/3/5 events per second. Four seconds of warm-up and twelve measured seconds per rate, followed by drain.",
    "Analytics": "Compare incremental and full dbt builds on identical data. Fail chronology validation and check that publication survives."
}


def lab(c, table, offsets):
    st.caption("ISOLATED FIXTURES  /  LOCAL DEVELOPMENT  /  MEASURED HISTORY")
    choice=st.selectbox("Experiment", list(SUITES))
    st.write(SUITES[choice])
    st.caption("Run from PowerShell so Windows can check RAM and disk. No Docker access from this dashboard. Each run retains a small isolated dataset.")
    if st.checkbox("I understand the selected workload and isolated failure injection",key="confirm"+choice):
        st.code(f"powershell -NoProfile -ExecutionPolicy Bypass -File .\\lab.ps1 -Experiment {choice} -ConfirmLab",language="powershell")
    c.execute("""select id,kind,case when status='running' and heartbeat<now()-interval '20 seconds'
                 then 'heartbeat missing' else status end,started,finished,expected,actual,config
                 from v2.lab order by id desc limit 30""")
    runs=c.fetchall()
    if runs:
        st.subheader("Experiment history")
        st.dataframe([dict(id=r[0],suite=r[1],status=r[2],started=r[3],finished=r[4]) for r in runs],
                     hide_index=True,use_container_width=True)
        options={f"#{r[0]}  {r[1]}  /  {r[2]}":r for r in runs}
        data=options[st.selectbox("Inspect run",list(options))]
        st.caption("Expected: "+data[5])
        actual=data[6] or {}
        if "samples" in actual:
            st.dataframe(actual["samples"],hide_index=True,use_container_width=True)
            st.caption("Rates in events/s. Latency in ms from send to return from SQL commit. Backlog uses ACK and commit observations. CPU is container core percentage. Short runs do not establish capacity.")
        if "after_replay" in actual:
            st.dataframe([dict(phase=label,events=v[0],orders=v[1],paise=v[2],step=v[3],batches=v[4])
                          for label,v in [("Before replay",actual["before_replay"]),("After replay",actual["after_replay"])]],
                         hide_index=True,use_container_width=True)
            st.metric("Recovery time",f"{actual['recovery_seconds']:.3f} s")
        if "full" in actual:
            st.dataframe([dict(mode=k,**actual[k]) for k in ("incremental","full")],hide_index=True)
        with st.expander("Run configuration and measurements"):
            st.json(dict(config=data[7],actual=actual))
    else:
        st.info("No experiments recorded.")
    st.subheader("Live resources")
    table(c,"""select role,round(rss_mib::numeric,1) python_rss_mib,
             round(cpu_pct::numeric,1) python_cpu_pct,round(container_mib::numeric,1) container_mib,
             beat as sampled_at from v2.workers order by role""")
    c.execute("""select pg_size_pretty(pg_database_size(current_database())),
               pg_size_pretty(pg_total_relation_size('v2.deliveries')),
               exists(select from v2.workers where container_mib>900 or cpu_pct>90)""")
    size,deliveries,warning=c.fetchone()
    st.caption(f"Current application database: {size}. Delivery table including indexes: {deliveries}. Python supervisor CPU uses one core as 100%. Container memory includes JVM and cache. Warning above 900 MiB or 90% Python CPU.")
    if warning:
        st.warning("Worker resource threshold exceeded. Defer new experiments.")
    from kafka.errors import KafkaError
    try:
        ends=offsets()
    except (KafkaError,OSError):
        ends={}
    if not ends:
        st.caption("Kafka backlog unavailable")
    for p,end in ends.items():
        c.execute("select max(kafka_offset)+1 from v2.deliveries where partition_id=%s",(p,))
        done=c.fetchone()[0]
        st.metric(f"Live backlog / partition {p}",end-done if done is not None and end>=done else "Unavailable")
    c.execute("select batch_id,duration_ms from v2.batches order by committed_at desc limit 30")
    points=[r for r in c.fetchall()[::-1] if r[1] is not None]
    if points:
        st.caption("Recent Spark batch duration (ms)")
        st.line_chart({"Batch":[x for x,y in points],"Duration":[y for x,y in points]},x="Batch",y="Duration",height=170)
