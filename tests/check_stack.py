"""Run via stdin inside the dashboard container, with a fresh running project."""
from time import sleep
from control import connection
from streamlit.testing.v1 import AppTest

db=connection()
db.autocommit=True
c=db.cursor()
for _ in range(120):
    c.execute("select to_regclass('v2.events'),to_regclass('report_v2.runs')")
    if all(c.fetchone()):
        c.execute("""select exists(select from v2.events),
                     exists(select from report_v2.runs where status='success')""")
        if all(c.fetchone()):
            break
    sleep(2)
else:
    raise AssertionError("Streaming or dbt did not become ready")

app=AppTest.from_file('dashboard.py',default_timeout=40).run()
for page in app.radio[0].options:
    app.radio[0].set_value(page).run()
    assert not app.exception and not app.warning,page
    print("PASS",page)
assert page=="Engineering Lab"
for suite in ("Recovery","Benchmark","Analytics"):
    app.selectbox[0].set_value(suite).run()
    app.checkbox[0].check().run()
    assert not app.exception and suite in app.code[0].value
print("PASS pipeline, dbt publication and lab confirmation")
