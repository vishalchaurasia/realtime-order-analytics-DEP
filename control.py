from pathlib import Path
import os
import psycopg2

ROLES = ("consumer", "producer")
TARGET = dict(start="running", resume="running", pause="paused", stop="stopped", restart="running")
OBSERVED = "CASE WHEN beat > now()-interval '30 seconds' THEN state ELSE 'unknown' END"


def connection():
    return psycopg2.connect(host=os.environ["POSTGRES_HOST"], dbname=os.environ["POSTGRES_DB"],
                            user=os.environ["POSTGRES_USER"], connect_timeout=4,
                            password=Path(os.environ["POSTGRES_PASSWORD_FILE"]).read_text().strip())


def bootstrap(db):
    with db, db.cursor() as c:
        c.execute("SELECT pg_advisory_xact_lock(202702)")
        for name in ("v2.sql", "control.sql"):
            c.execute(Path(name).read_text())


def expire(c):
    c.execute("""UPDATE v2.commands SET result='timed out',finished=now()
                 WHERE result='pending' AND issued < now()-interval '120 seconds'""")


def request(db, role, action, rate=None):
    if role not in (*ROLES, "all") or action not in (*TARGET, "rate"):
        raise ValueError("Unsupported command")
    if action == "rate" and (role != "producer" or type(rate) != int or not 1 <= rate <= 5):
        raise ValueError("Expected 1-5 events/s")
    if action != "rate" and rate is not None:
        raise ValueError("Unexpected rate")
    ids = []
    with db, db.cursor() as c:
        expire(c)
        for worker in ROLES if role == "all" else (role,):
            c.execute("SELECT role FROM v2.workers WHERE role=%s FOR UPDATE", (worker,))
            c.execute("""SELECT id,action,rate,result,issued>now()-interval '4 seconds'
                         FROM v2.commands WHERE role=%s ORDER BY id DESC LIMIT 1""", (worker,))
            prev = c.fetchone()
            if prev and (prev[3] == "pending" or (prev[4] and prev[1:3] == (action, rate))):
                if prev[1:3] != (action, rate):
                    raise ValueError("Wait for the pending command")
                ids.append(prev[0])
                continue
            c.execute("INSERT INTO v2.commands(role,action,rate) VALUES(%s,%s,%s) RETURNING id",
                      (worker, action, rate))
            ids.append(c.fetchone()[0])
    return ids
