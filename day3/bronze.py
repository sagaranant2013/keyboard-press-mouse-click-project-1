"""Inside Docker only. Read Kafka into append-only Bronze Delta with a persistent checkpoint."""
import json
import os
from pathlib import Path
import sys

from pyspark.sql import SparkSession, functions as F


def paths(mode):
    # Never mix synthetic replay data or its offsets with real captures.
    name = "activity_bronze_test" if mode == "replay" else "activity_bronze"
    topic = "activity-events-day3-test" if mode == "replay" else "activity-events"
    return topic, "/lab/delta/" + name, "/lab/checkpoints/" + name


def create_session():
    return (SparkSession.builder.appName("InputActivityBronze")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.databricks.delta.snapshotPartitions", "2")
            .config("spark.ui.enabled", "false")
            .getOrCreate())


def stream(spark, topic, table, checkpoint, live):
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", "kafka:19092")
              .option("subscribe", topic)
              .option("startingOffsets", "earliest")
              .option("failOnDataLoss", "true")
              .load())
    # Keep exact Kafka bytes and readable UTF-8 text. Do not filter, parse away or deduplicate.
    bronze = source.select(
        "topic", "partition", "offset", F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").alias("key_bytes"), F.col("value").alias("value_bytes"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_json"),
        F.current_timestamp().alias("ingested_at_utc"))
    writer = (bronze.writeStream.format("delta").outputMode("append")
              .option("checkpointLocation", checkpoint))
    if live:
        writer = writer.trigger(processingTime="5 seconds")
    else:
        writer = writer.trigger(availableNow=True)
    query = writer.start(table)
    print(f"STARTED topic={topic} query_id={query.id} run_id={query.runId}", flush=True)
    if live:
        print("LIVE Ready for capture. Use run.py finish from another terminal when saved.", flush=True)
        last = None
        while not query.awaitTermination(2):
            progress = query.lastProgress
            if progress and progress["numInputRows"] and progress["batchId"] != last:
                last = progress["batchId"]
                print(f"COMMITTED batch={last} input_rows={progress['numInputRows']}", flush=True)
            if Path("/tmp/finish-bronze").exists():
                # Finish only after the bridge is quiet so this can catch up.
                query.processAllAvailable()
                query.stop()
                break
    else:
        query.awaitTermination()
    return str(query.id), sum(p["numInputRows"] for p in query.recentProgress)


def audit(spark, table, checks):
    if not (Path(table) / "_delta_log").exists():
        raise RuntimeError("No Delta log yet. Publish a bucket to Kafka and run once.")
    frame = spark.read.format("delta").load(table)
    # Parse event_id only for diagnostics. Silver will validate the full schema.
    view = (frame.withColumn("event_id", F.get_json_object("raw_json", "$.event_id"))
            .withColumn("digest", F.sha2("value_bytes", 256)))
    stats = view.agg(F.count("*").alias("rows"),
                     F.countDistinct("topic", "partition", "offset").alias("positions"),
                     F.countDistinct("event_id").alias("event_ids")).first()
    print(f"BRONZE rows={stats.rows} unique_positions={stats.positions} distinct_ids={stats.event_ids}")
    if not stats.rows or stats.positions != stats.rows:
        raise RuntimeError("Empty table or repeated Kafka positions. Preserve the checkpoint and investigate.")
    (view.groupBy("topic", "partition").agg(F.min("offset").alias("first_offset"),
        F.max("offset").alias("last_offset"), F.count("*").alias("records"))
        .orderBy("topic", "partition").show(truncate=False))
    if checks:
        # Hash the exact bytes sent by the bridge. The Kafka key must match the payload ID.
        matches = view.where((F.col("kafka_key") == F.col("event_id")) &
                             F.col("digest").isin(checks["hashes"]))
        if "offsets" in checks:
            pair = matches.where((F.col("partition") == 0) &
                                 F.col("offset").isin(checks["offsets"]))
            if pair.count() != 2 or pair.select("event_id").distinct().count() != 1:
                raise RuntimeError("Could not confirm both synthetic records.")
            print("PASS replay: two distinct offsets, one synthetic event_id")
        else:
            found = matches.select("digest").distinct().count()
            if found != len(checks["hashes"]):
                raise RuntimeError(f"Only {found} expected buckets matched. Check the bridge, then run once.")
            print(f"PASS verified {found} SQLite bucket(s) in Bronze with matching Kafka keys")
    return stats.rows


def run(spark, mode, checks):
    topic, table, checkpoint = paths(mode)
    metadata = Path(checkpoint) / "metadata"
    has_table = (Path(table) / "_delta_log").exists()
    print(f"TABLE {table} | CHECKPOINT {checkpoint}", flush=True)
    if mode in ("inspect", "verify"):
        audit(spark, table, checks)
        return
    if has_table and not metadata.exists():
        raise RuntimeError("Existing table has no matching checkpoint. Restore the pair before writing.")
    if not has_table and any(p.name.isdigit() for p in (Path(checkpoint) / "commits").glob("*")):
        raise RuntimeError("Committed checkpoint without a table. Restore the pair before writing.")
    if mode == "restart":
        if not has_table or not metadata.exists():
            raise RuntimeError("Run once successfully before testing restart.")
        old_id = json.loads(metadata.read_text())["id"]
        before = spark.read.format("delta").load(table).count()
    query_id, recent = stream(spark, topic, table, checkpoint, mode == "live")
    after = audit(spark, table, checks)
    if mode == "restart":
        if old_id != query_id or before != after or recent:
            raise RuntimeError("Expected an idle restart. Stop producers, run once and repeat restart.")
        print(f"PASS restart: same query_id, zero new input, rows unchanged at {after}")
    elif mode in ("once", "live"):
        print(f"PASS {mode}: Bronze has {after} rows with unique Kafka positions")


if __name__ == "__main__":
    session = create_session()
    session.sparkContext.setLogLevel("WARN")
    try:
        run(session, sys.argv[1], json.loads(os.environ.get("LAB_CHECKS", "{}")))
    finally:
        session.stop()
