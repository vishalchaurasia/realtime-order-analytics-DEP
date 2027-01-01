import json
import time
import os
from contextlib import closing
from datetime import timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from integrity import connect, initialize, persist


def session():
    spark = (SparkSession.builder.appName("orders_v2")
             .config("spark.sql.shuffle.partitions", "1")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.streaming.noDataMicroBatches.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def stream(spark, db, topic, checkpoint, once=False, after_commit=None, supervised=False):
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
              .option("subscribe", topic).option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 200).load()
              .select("partition", "offset", "timestamp", "value"))
    # Never watermark the audit branch. Distinct payloads with the same ID must survive.
    first = (source
             .withWatermark("timestamp", "10 minutes")
             .dropDuplicatesWithinWatermark(["value"]))
    tagged = source.withColumn("first", F.lit(False)).unionByName(first.withColumn("first", F.lit(True)))

    def write(frame, batch):
        started = time.monotonic()
        records = frame.collect()
        if not records:
            return
        winners = {(r.partition, r.offset) for r in records if r.first}
        rows = [(r.partition, r.offset, r.timestamp.replace(tzinfo=timezone.utc),
                 bytes(r.value or b""), (r.partition, r.offset) not in winners)
                for r in records if not r.first]
        generation = json.loads((Path(checkpoint) / "metadata").read_text())["id"]
        if persist(db, generation, batch, rows, started if supervised else None) and after_commit:
            after_commit()

    writer = (tagged.writeStream.queryName("orders_v2").foreachBatch(write)
              .option("checkpointLocation", checkpoint))
    writer = writer.trigger(availableNow=True) if once else writer.trigger(
        processingTime=os.getenv("BATCH_INTERVAL", "15 seconds"))
    query = writer.start()
    if supervised:
        return query
    query.awaitTermination()


if __name__ == "__main__":
    with closing(connect()) as db:
        initialize(db)
        stream(session(), db, "orders_v2", os.environ["CHECKPOINT_PATH"])
