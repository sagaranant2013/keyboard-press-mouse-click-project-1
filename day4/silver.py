"""Run with spark-submit. One writer owns this checkpoint and both outputs."""
from collections import Counter
import json
from pathlib import Path
import sys
import tempfile

from pyspark.sql import SparkSession, Window, functions as F
from contract import FIELDS, SCHEMA, decode, fixture

POS = ["topic", "partition", "offset"]
META = POS + ["kafka_timestamp", "ingested_at_utc"]
KEEP = list(FIELDS) + ["payload_hash", "event_time_utc"] + META
REJECT = POS + ["reason"]


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def locations(root):
    return (root + "/delta/activity_bronze", root + "/delta/activity_silver",
            root + "/delta/activity_quarantine", root + "/checkpoints/activity_silver")


def read(spark, path):
    return spark.read.format("delta").load(path)


def parse(batch):
    validate = F.udf(decode, SCHEMA)
    typed = batch.select(*META, validate("raw_json", "kafka_key").alias("v"))
    return typed.select(*META, "v.*").withColumn("event_time_utc", F.timestamp_millis("bucket_ms"))


def merge(frame, path, keys):
    if frame.isEmpty():
        return
    frame.createOrReplaceTempView("incoming")
    predicate = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
    frame.sparkSession.sql(f"""
        MERGE INTO delta.`{path}` AS t USING incoming AS s
        ON {predicate}
        WHEN NOT MATCHED THEN INSERT *
    """)


def classify(typed, silver):
    known = silver.select("event_id", F.col("payload_hash").alias("saved_hash"))
    order = Window.partitionBy("event_id").orderBy("ingested_at_utc", *POS)
    valid = typed.where("reason IS NULL").join(known, "event_id", "left")
    ranked = (valid.withColumn("rn", F.row_number().over(order))
              .withColumn("winner", F.coalesce("saved_hash", F.first("payload_hash").over(order))))
    conflict = F.col("payload_hash") != F.col("winner")
    inserts = ranked.where("saved_hash IS NULL AND rn = 1").select(*KEEP)
    invalid = typed.where("reason IS NOT NULL").select(*REJECT)
    changed = ranked.where(conflict).select(*POS, F.lit("ID_CONFLICT").alias("reason"))
    return inserts, invalid.unionByName(changed)


def process(batch, batch_id, silver, quarantine):
    spark = batch.sparkSession
    typed = parse(batch).persist()
    try:
        size = typed.count()
        if not size:
            return 0
        missing = " OR ".join(f"`{name}` IS NULL" for name in POS)
        require(typed.where(missing).isEmpty() and typed.select(*POS).distinct().count() == size,
                "Missing or repeated Kafka position. Inspect Bronze before continuing.")
        additions, rejects = classify(typed, read(spark, silver))
        # Two transactions. Retry the same input safely after a partial failure.
        merge(rejects, quarantine, POS)
        merge(additions, silver, ["event_id"])
        print(f"BATCH id={batch_id} source_rows={size}", flush=True)
        return size
    finally:
        typed.unpersist()


def stream(spark, paths, restart=False):
    bronze, silver, quarantine, checkpoint = paths
    metadata = Path(checkpoint, "metadata")
    outputs = [Path(p, "_delta_log").is_dir() for p in (silver, quarantine)]
    committed = any(p.name.isdigit() for p in Path(checkpoint, "commits").glob("*"))
    require(not committed or all(outputs), "Committed checkpoint missing output. Restore together.")
    if not metadata.exists():
        require(not committed, "Missing checkpoint metadata. Restore from backup.")
        for exists, path in zip(outputs, (silver, quarantine)):
            require(not exists or read(spark, path).isEmpty(), "Nonempty target without checkpoint.")
    old_id = None
    if restart:
        require(committed and metadata.exists(), "Run once successfully before restart.")
        old_id = json.loads(metadata.read_text())["id"]
    empty = parse(read(spark, bronze).limit(0))
    for path, cols in [(silver, KEEP), (quarantine, REJECT)]:
        empty.select(*cols).write.format("delta").mode("ignore").save(path)
    sizes = []

    def handle(frame, number):
        sizes.append(process(frame, number, silver, quarantine))

    source = spark.readStream.format("delta").load(bronze)
    query = (source.writeStream.foreachBatch(handle)
             .option("checkpointLocation", checkpoint).trigger(availableNow=True).start())
    query.awaitTermination()
    print(f"STREAM query_id={query.id} input_rows={sum(sizes)}", flush=True)
    if restart:
        require(str(query.id) == old_id and sum(sizes) == 0,
                "New rows or changed query ID. Inspect, then restart again with Bronze idle.")
    return sum(sizes)


def audit(spark, paths, show=False):
    # Independent, bounded local-lab check. Only summaries leave this driver.
    bronze, silver, quarantine, _ = paths

    def rows(path, cols):
        result = read(spark, path).select(*cols).limit(10001).collect()
        require(len(result) <= 10000, "Lab audit limit exceeded. Use distributed checks.")
        return result

    def position(row):
        return tuple(row[k] for k in POS)

    accepted = {}
    for row in rows(silver, KEEP + [F.unix_millis("event_time_utc").alias("utc_ms")]):
        require(row.event_id not in accepted, "Duplicate Silver ID.")
        require(row.utc_ms == row.bucket_ms, "Event time differs from bucket_ms.")
        accepted[row.event_id] = (position(row), tuple(row[k] for k in KEEP[:7]))
    actual = {}
    for row in rows(quarantine, REJECT):
        require(position(row) not in actual, "Duplicate quarantine position.")
        actual[position(row)] = row.reason
    expected, winners, seen = {}, set(), set()
    duplicates = 0
    for row in rows(bronze, POS + ["raw_json", "kafka_key"]):
        pos = position(row)
        require(pos not in seen, "Repeated Kafka position in Bronze.")
        seen.add(pos)
        values = decode(row.raw_json, row.kafka_key)
        event, reason = values[0], values[-1]
        if reason:
            expected[pos] = reason
            continue
        require(event in accepted, "Valid ID missing from Silver. Run once.")
        origin, saved = accepted[event]
        if origin == pos:
            require(saved == values[:-1], "Silver values differ from Bronze.")
            winners.add(event)
        elif saved[-1] == values[-2]:
            duplicates += 1
        else:
            expected[pos] = "ID_CONFLICT"
    require(seen and winners == set(accepted), "Empty Bronze or Silver has an unmatched row.")
    require(expected == actual, "Quarantine positions or reasons differ from Bronze.")
    stats = len(seen), len(winners), duplicates, len(actual)
    require(stats[0] == sum(stats[1:]), "Balance failed.")
    reasons = dict(sorted(Counter(actual.values()).items()))
    print("BALANCE bronze=%d silver=%d duplicates=%d quarantine=%d" % stats)
    print("REASONS", reasons)
    if show:
        read(spark, silver).printSchema()
        read(spark, silver).groupBy("schema_version", "bucket_seconds", "scope").count().show()
    return stats, reasons


def demo(spark, root):
    paths = locations(root)
    event = fixture()
    good = json.dumps(event)
    other = json.dumps({**event, "counts": {"key_KeyA": 9}})
    bad = json.dumps({**event, "counts": {"key_KeyA": 0}})

    def append(start, payloads):
        data = [("demo", 0, i, event["event_id"], raw) for i, raw in enumerate(payloads, start)]
        frame = spark.createDataFrame(data, "topic STRING, partition INT, offset BIGINT, "
                                      "kafka_key STRING, raw_json STRING")
        (frame.withColumn("kafka_timestamp", F.current_timestamp())
         .withColumn("ingested_at_utc", F.current_timestamp())
         .write.format("delta").mode("append").save(paths[0]))
        require(stream(spark, paths) == len(data), "Unexpected demo input size.")

    append(0, [good, good, "{", other])
    append(4, [json.dumps(event, sort_keys=True), other, bad])
    stats, reasons = audit(spark, paths)
    require(stats == (7, 1, 2, 4), "Unexpected demo balance.")
    require(reasons == {"BAD_COUNT": 1, "ID_CONFLICT": 2, "MALFORMED_JSON": 1},
            "Unexpected demo reasons.")
    require(read(spark, paths[1]).first().offset == 0, "Original did not win.")
    print("PASS demo")


def run(spark, mode, root="/lab"):
    if mode == "demo":
        with tempfile.TemporaryDirectory(prefix="day4-") as folder:
            demo(spark, folder)
        return
    paths = locations(root)
    require(Path(paths[0], "_delta_log").is_dir(), "Day 3 Bronze missing. Check the volume.")
    if mode in ("once", "restart"):
        stream(spark, paths, restart=mode == "restart")
    require(all(Path(p, "_delta_log").is_dir() for p in paths[1:3]), "Run once first.")
    audit(spark, paths, show=(mode == "inspect"))
    print("PASS", mode)


if __name__ == "__main__":
    session = (SparkSession.builder.appName("ActivitySilver")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.databricks.delta.snapshotPartitions", "2")
               .config("spark.ui.enabled", "false").getOrCreate())
    session.sparkContext.setLogLevel("WARN")
    try:
        run(session, sys.argv[1])
    finally:
        session.stop()
