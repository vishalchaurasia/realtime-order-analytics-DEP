"""One partition, one short streaming query, three fixed rate windows."""
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID, uuid4
import json
import math
import os
import time

from kafka import KafkaProducer, KafkaAdminClient, KafkaConsumer, TopicPartition
from kafka.admin import NewTopic
from control import bootstrap
from integrity import connect
from events import lifecycle
from lab import record
from stream_v2 import session, stream


def cpu():
    return int(Path("/sys/fs/cgroup/cpu.stat").read_text().split()[1])/1e6


def memory():
    return int(Path("/sys/fs/cgroup/memory.current").read_text())/2**20


def run():
    name="bench_"+uuid4().hex
    admin=connect()
    admin.autocommit=True
    with admin.cursor() as cur:
        cur.execute("create database "+name)
    admin.close()
    db=connect(name)
    bootstrap(db)
    monitor=connect(name)
    monitor.autocommit=True
    c=monitor.cursor()
    servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    broker=KafkaAdminClient(bootstrap_servers=servers)
    broker.create_topics([NewTopic(name,1,1,topic_configs={"message.timestamp.type":"LogAppendTime"})])
    broker.close()
    writer=KafkaProducer(bootstrap_servers=servers,acks="all")
    reader=KafkaConsumer(bootstrap_servers=servers,enable_auto_commit=False,group_id=None)
    part=TopicPartition(name,0)
    committed={}
    sent={}
    ack={}
    samples=[]
    spark=session()
    os.environ["BATCH_INTERVAL"]="3 seconds"

    def after():
        stamp=time.monotonic()
        with db,db.cursor() as cursor:
            cursor.execute("select max(kafka_offset) from v2.deliveries")
            last=cursor.fetchone()[0]
        for n in range(len(committed),last+1):
            committed[n]=stamp

    query=stream(spark,db,name,"/tmp/"+name,after_commit=after,supervised=True)

    def emit(rate,seconds):
        start=time.monotonic()
        for i in range(rate*seconds):
            now=datetime.now(timezone.utc)
            event=next(lifecycle(UUID(int=len(sent)+1),UUID(int=10),"test",12500,now))
            stamp=time.monotonic()
            meta=writer.send(name,json.dumps(event).encode()).get(timeout=10)
            ack[meta.offset]=time.monotonic()
            sent[meta.offset]=stamp
            if not query.isActive:
                raise RuntimeError(str(query.exception())[:200])
            time.sleep(max(0,start+(i+1)/rate-time.monotonic()))
        return time.monotonic()-start

    def lag():
        end=reader.end_offsets([part])[part]
        c.execute("select coalesce(max(kafka_offset)+1,0) from v2.deliveries")
        return end-c.fetchone()[0]

    def drain():
        deadline=time.monotonic()+55
        while len(committed)<len(sent):
            if time.monotonic()>deadline or not query.isActive:
                raise RuntimeError("Drain failed")
            time.sleep(.05)
        assert lag()==0

    def storage():
        c.execute("select sum(pg_total_relation_size(oid)) from pg_class where relnamespace='v2'::regnamespace and relkind='r'")
        return int(c.fetchone()[0])

    for rate in (1,3,5):
        warm=emit(rate,4)
        drain()
        base=len(sent)
        space=storage()
        c.execute("select max(batch_id) from v2.batches")
        previous=c.fetchone()[0]
        t=time.monotonic()
        used=cpu()
        gen=emit(rate,12)
        window_end=time.monotonic()
        drain()
        end=time.monotonic()
        cpu_used=100*(cpu()-used)/(end-t)
        growth=storage()-space
        count=len(sent)-base
        keys=range(base,len(sent))
        latencies=sorted((committed[n]-sent[n])*1000 for n in keys)
        def percentile(q):
            return round(latencies[math.ceil(count*q)-1],1)
        # Reconstruct queue depth at every acknowledged offset and commit boundary.
        depth=peak=0
        for _,delta in sorted([(ack[n],1) for n in keys]+[(committed[n],-1) for n in keys]):
            depth+=delta
            peak=max(depth,peak)
        c.execute("select duration_ms from v2.batches where batch_id>%s order by batch_id",(previous,))
        durations=[v for v, in c]
        c.execute("select outcome,count(*) from v2.deliveries where kafka_offset>=%s group by outcome",(base,))
        totals=dict(c.fetchall())
        c.execute("select count(*),sum(amount_paise) from v2.orders")
        orders,value=c.fetchone()
        diff=int(value)-len(sent)*12500
        assert orders==len(sent) and diff==0 and totals=={"accepted":count} and depth==0
        samples.append(dict(target=rate,warmup_s=round(warm,3),warmup_n=rate*4,window_s=round(gen,3),
            wall_s=round(end-t,3),acked=count,ack_s=round(count/gen,3),
            persisted_in_window_s=round(sum(committed[n]<=window_end for n in keys)/gen,3),
            sustained_s=round(count/(end-t),3),active_s=round(count*1000/sum(durations),3),
            accepted=totals["accepted"],duplicates=totals.get("duplicate",0),
            rejected=count-totals["accepted"]-totals.get("duplicate",0),
            partition=0,max_backlog=peak,final_backlog=lag(),batch_ms=durations,
            p50_ms=percentile(.50),p95_ms=percentile(.95),p99_ms=percentile(.99),
            cpu_pct=round(cpu_used,1),container_mib=round(memory(),1),
            postgres_bytes=growth,financial_delta_paise=diff))
        record(fixture=name,samples=samples)
    query.stop()
    spark.stop()
    writer.close()
    reader.close()
    monitor.close()
    db.close()


if __name__=="__main__":
    run()
