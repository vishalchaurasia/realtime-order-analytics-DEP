"""Run inside consumer. Only the disposable fixture DB receives faults."""
import os
import subprocess
import sys
import time
from uuid import uuid4
from control import bootstrap, connection, expire, request, OBSERVED

fixture = "control_test_" + uuid4().hex
admin = connection()
admin.autocommit = True
with admin.cursor() as c:
    c.execute("CREATE DATABASE " + fixture)
admin.close()
os.environ["POSTGRES_DB"] = fixture
os.environ["CHECKPOINT_PATH"] = "/tmp/" + fixture
db = connection()
bootstrap(db)
with db, db.cursor() as c:
    c.execute("SELECT current_database()")
    assert c.fetchone()[0] == fixture
    c.execute("UPDATE v2.workers SET beat=now()-interval '31 seconds',state='running'")
    c.execute(f"SELECT {OBSERVED} FROM v2.workers")
    assert all(row[0]=="unknown" for row in c)
    c.execute("INSERT INTO v2.commands(role,action,issued) VALUES('producer','stop',now()-interval '121 seconds')")
    expire(c)
    c.execute("SELECT result FROM v2.commands")
    assert c.fetchone()[0] == "timed out"
    c.execute("INSERT INTO v2.batches(query_name,generation,batch_id) VALUES('orders_v2',%s,1)",(str(uuid4()),))
ident = request(db,"consumer","start")[0]
proc = subprocess.Popen([sys.executable,"worker.py","consumer"], stderr=subprocess.PIPE)
try:
    for _ in range(30):
        with db, db.cursor() as c:
            c.execute("""SELECT result,state,error FROM v2.commands JOIN v2.workers USING(role)
                         WHERE id=%s""",(ident,))
            row = c.fetchone()
        if row == ("failed","failed","RuntimeError"):
            break
        time.sleep(0.5)
    else:
        raise AssertionError(row)
    assert not os.path.exists(os.environ["CHECKPOINT_PATH"])
    other = subprocess.run([sys.executable,"worker.py","consumer"],capture_output=True,timeout=8)
    assert other.returncode and b"already owned" in other.stderr
    print("PASS isolated timeout, stale heartbeat, missing checkpoint refusal, failed command and duplicate process lock")
finally:
    proc.terminate()
    proc.wait(timeout=10)
    db.close()
