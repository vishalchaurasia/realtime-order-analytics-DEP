import time
from streamlit.testing.v1 import AppTest
from analytics_ui import freshness
from control import connection

assert freshness("failed",5,15,True)=="Stale"
assert freshness("success",1300,15,True)=="Stale"
assert freshness("success",10,15,False)=="Stale"
assert freshness("waiting",None,15,True)=="Unavailable"
db=connection()
db.autocommit=True
c=db.cursor()
app=AppTest.from_file("dashboard.py",default_timeout=50).run()
app.radio[0].set_value("Business Analytics").run()
assert not app.exception and not app.warning and app.date_input, app.exception
print([(m.label,m.value) for m in app.metric])
c.execute("select max(id) from report_v2.runs")
prior=c.fetchone()[0]
next(b for b in app.button if b.label=="Refresh marts").click().run()
for _ in range(90):
    c.execute("select status,checks from report_v2.runs where id>%s order by id limit 1",(prior,))
    row=c.fetchone()
    if row and row[0]!="running":
        break
    time.sleep(1)
assert row and row[0]=="success",row
app.run()
assert not app.exception and not app.warning and not app.error
values={m.label:m.value for m in app.metric}
assert int(values["Business orders"].replace(",",""))==row[1]["orders"]
assert values["Delivered value"]==f"{row[1]['delivered_paise']/100:,.2f}"
print("PASS status, stale/absent handling and manual refresh",row[1])
