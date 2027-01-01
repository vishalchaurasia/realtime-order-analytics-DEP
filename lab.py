"""Bounded, opt-in experiments. No command strings from the database."""
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path
from control import connection

SPARK = ["spark-submit","--master","local[1]","--driver-memory","512m","--conf","spark.ui.enabled=false"]
PLANS = {
    "Recovery": (240, "4 unique events, 1 delivered order, no replay delta, 2 duplicates, 4 quarantined",
                 [SPARK+["verify_v2.py"], SPARK+["verify_v2.py","resume"]]),
    "Benchmark": (300, "1/3/5 target, 4s warm-up and 12s measurement each, zero final lag and financial delta",
                  [SPARK+["benchmark.py"]]),
    "Analytics": (240, "Incremental equals full, failed validation preserves all published marts",
                  [["python","-u","check_analytics.py"]])
}


def resources():
    vm = int(next(line.split()[1] for line in Path("/proc/meminfo").read_text().splitlines()
                  if line.startswith("MemAvailable:"))) / 1024
    disk = shutil.disk_usage("/tmp").free / 2**30
    if vm < 320 or disk < 2:
        raise RuntimeError("VM safety floor")
    return round(vm), round(disk,2)


def record(**data):
    path=Path("/tmp/results.json")
    result=json.loads(path.read_text()) if path.exists() else {}
    result.update(data)
    path.write_text(json.dumps(result,default=str))
    print("MEASURED",data,flush=True)


def run(name):
    timeout, expected, commands = PLANS[name]
    db=connection()
    db.autocommit=True
    c=db.cursor()
    c.execute("select pg_try_advisory_lock(202712)")
    if not c.fetchone()[0]:
        raise SystemExit("Experiment or scheduled refresh already active")
    start=time.monotonic()
    c.execute("update v2.lab set status='interrupted',finished=now() where status='running'")
    c.execute("""insert into v2.lab(kind,expected,config,status) values(%s,%s,%s,'running') returning id""",
              (name,expected,json.dumps(dict(timeout_s=timeout,vm_min_mib=320,disk_min_gib=2,
                 host_free_mib=os.getenv("HOST_FREE_MIB"),host_free_gib=os.getenv("HOST_FREE_GIB")))))
    ident=c.fetchone()[0]
    status="failed"
    info={}
    try:
        info["vm_start_mib"],info["disk_start_gib"]=resources()
        if info["vm_start_mib"]<900:
            raise RuntimeError("Insufficient VM headroom")
        for args in commands:
            proc=subprocess.Popen(args,start_new_session=True)
            try:
                while proc.poll() is None:
                    resources()
                    c.execute("update v2.lab set heartbeat=now() where id=%s",(ident,))
                    if time.monotonic()-start>timeout:
                        raise TimeoutError("Lab deadline")
                    time.sleep(1)
                if proc.returncode:
                    raise RuntimeError("Fixture exit "+str(proc.returncode))
            finally:
                if proc.poll() is None:
                    os.killpg(proc.pid,signal.SIGTERM)
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        os.killpg(proc.pid,signal.SIGKILL)
                        proc.wait()
        if not Path("/tmp/results.json").exists():
            raise RuntimeError("Missing measurements")
        status="passed"
    except Exception as exc:
        status="timeout" if isinstance(exc,TimeoutError) else "failed"
        info["error"]=str(exc) if isinstance(exc,(RuntimeError,TimeoutError)) else type(exc).__name__
        raise
    finally:
        if Path("/tmp/results.json").exists():
            info.update(json.loads(Path("/tmp/results.json").read_text()))
        peak=Path("/sys/fs/cgroup/memory.peak")
        if peak.exists():
            info["peak_container_mib"]=round(int(peak.read_text())/2**20,1)
        c.execute("update v2.lab set status=%s,finished=now(),actual=%s where id=%s",
                  (status,json.dumps(info),ident))
        print("Lab",ident,status,info,flush=True)
        db.close()


if __name__=="__main__":
    if len(sys.argv)!=3 or sys.argv[2]!="--confirmed" or sys.argv[1] not in PLANS:
        raise SystemExit("Use lab.ps1 with explicit confirmation")
    run(sys.argv[1])
