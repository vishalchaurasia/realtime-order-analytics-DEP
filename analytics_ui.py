"""Business pages read only atomically published dbt marts."""
from contextlib import closing
import streamlit as st
import psycopg2
from control import connection


def change(minutes=None):
    try:
        with closing(connection()) as db, db, db.cursor() as c:
            if minutes is None:
                c.execute("""update report_v2.settings set requested=true
                    where not exists(select from report_v2.runs where status='running')""")
            elif 5 <= minutes <= 120:
                c.execute("update report_v2.settings set minutes=%s",(minutes,))
    except psycopg2.Error:
        st.error("Refresh settings unavailable")


def money(value):
    return f"{value/100:,.2f}" if value is not None else "Unavailable"


def ratio(n,d):
    return f"{100*n/d:.1f}%" if d else "Unavailable"


def freshness(status,age,minutes,alive):
    if age is None:
        return "Unavailable"
    if status=="failed" or not alive or age>60*minutes+300:
        return "Stale"
    return "Current"


def analytics(c,cards,table):
    st.caption("SIMULATED ORDERS  /  VALIDATED DBT MARTS  /  INR  /  UTC")
    c.execute("""select minutes,requested,heartbeat>now()-interval '330 seconds'
                 from report_v2.settings""")
    minutes,queued,alive=c.fetchone()
    c.execute("""select status,error from report_v2.runs order by id desc limit 1""")
    status,error=c.fetchone() or ("waiting",None)
    c.execute("""select cutoff,finished,extract(epoch from now()-cutoff)
                 from report_v2.runs where status='success' order by id desc limit 1""")
    cutoff,last,age=c.fetchone() or (None,None,None)
    badge=freshness(status,age,minutes,alive)
    st.markdown(f"**Publication: {badge}**   /   dbt: {'queued' if queued else status}")
    a,b,d=st.columns([1,1,1],vertical_alignment="bottom")
    a.button("Refresh marts",on_click=change,disabled=queued or status=="running",use_container_width=True)
    value=b.number_input("Interval in minutes",5,120,minutes,key="interval")
    d.button("Save interval",on_click=change,args=(value,),use_container_width=True)
    st.caption(f"Schedule: every {minutes} min after completion. Last success: {last or 'none'}. Source cutoff: {cutoff or 'none'}.")
    if error:
        st.error(error)
    with st.expander("Refresh history"):
        table(c,"""select id,status,started,finished,round(extract(epoch from finished-started),2) seconds,error
                   from report_v2.runs order by id desc limit 10""")
    if not last:
        st.info("Waiting for a successful validated publication.")
        return
    if badge=="Stale":
        st.error("Showing the last successful publication. Check runner health and refresh history.")
    c.execute("select min(report_date),max(report_date) from report_v2.mart_daily")
    low,high=c.fetchone()
    if low is None:
        st.info("No orders at this cutoff.")
        return
    dates=st.date_input("Order cohort dates (inclusive)",(low,high),min_value=low,max_value=high,
                        key=f"dates_{low}_{high}")
    if len(dates)!=2:
        return
    c.execute("""select sum(orders),sum(placed_orders),sum(placed_value),sum(active_value),
            sum(delivered_value),sum(cancellations),
            (select count(distinct customer_id) from report_v2.mart_customers
             where report_date between %s and %s)
            from report_v2.mart_daily where report_date between %s and %s""",tuple(dates)*2)
    orders,placed,gross,active,delivered,cancelled,customers=c.fetchone()
    if not orders:
        st.info("No orders in the selected cohort.")
        return
    cards([("Business orders",f"{orders:,}"),("Unique customers",f"{customers:,}"),
           ("Cancellation rate",ratio(cancelled,orders)),("Average placed order",money(gross/placed if placed else None))])
    cards([("Placed value",money(gross)),("Non-cancelled value",money(active)),("Delivered value",money(delivered))])
    st.caption("Average = placed value / orders with placement. Cancellation rate uses all orders. Values are not accounting revenue. Missing placements use first observed UTC event date.")
    st.subheader("Daily performance")
    c.execute("""select report_date,placed_value/100,active_value/100,delivered_value/100,orders
                 from report_v2.mart_daily where report_date between %s and %s
                 order by report_date desc limit 366""",dates)
    data=c.fetchall()[::-1]
    st.bar_chart({"Date":[str(r[0]) for r in data],**{label:[float(r[i]) for r in data]
                  for i,label in enumerate(["Placed","Non-cancelled","Delivered"],1)}},
                  x="Date",y=["Placed","Non-cancelled","Delivered"],stack=False,height=245)
    st.caption("Chart shows the latest 366 reporting dates. Tables show up to 20 rows.")
    with st.expander("Daily orders and cancellations"):
        table(c,"""select report_date,orders,cancellations,round(100*cancellation_rate,2) as cancellation_pct
                from report_v2.mart_cancellations where report_date between %s and %s
                order by report_date desc limit 20""",dates)
    st.subheader("Order lifecycle")
    c.execute("""select sum(placed),sum(confirmed),sum(shipped),sum(delivered),
                 sum(seconds_total)/nullif(sum(measured),0)
                 from report_v2.mart_lifecycle where report_date between %s and %s""",dates)
    base,confirmed,shipped,done,seconds=c.fetchone()
    cards([("Confirmed",ratio(confirmed,base)),("Shipped",ratio(shipped,base)),
           ("Delivered",ratio(done,base)),("Avg fulfilment", f"{seconds:,.1f} s" if seconds is not None else "Unavailable")])
    st.caption("Conversion uses observed placements. Fulfilment averages elapsed time from placement to delivery for complete pairs.")
    table(c,"""select status,sum(orders) as orders from report_v2.mart_lifecycle
            where report_date between %s and %s group by status order by 2 desc""",dates)
    for key,mart in [("sku","products"),("customer_id","customers")]:
        st.subheader(mart.title())
        table(c,f"""select {key}::text,sum(orders) orders,sum(cancellations) cancelled,
                 round(sum(active_value)/100,2) non_cancelled_inr,round(sum(delivered_value)/100,2) delivered_inr
                 from report_v2.mart_{mart} where report_date between %s and %s
                 group by 1 order by 5 desc,1 limit 20""",dates)
    st.caption("City is unknown in v2 and excluded from reporting.")
