"""Day 2 of Input Activity Lab. Run beside collector.py and input_activity.sqlite3.

Install: python -m pip install confluent-kafka
Once:    python kafka_bridge.py
Live:    python kafka_bridge.py --follow
Use just one bridge at a time. Local development only.
"""
import argparse
import hashlib
import json
import sqlite3
import sys
import time
from contextlib import closing
from pathlib import Path
from uuid import uuid4

try:
    from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
except ImportError:
    sys.exit("Install the client first: python -m pip install confluent-kafka")
try:
    from collector import validate
except ImportError:
    sys.exit("Save kafka_bridge.py beside the Day 1 collector.py that defines validate().")

SOURCE = Path(__file__).resolve().with_name("input_activity.sqlite3")
TOPIC = "activity-events"
SERVER = "127.0.0.1:9092"


def next_rows(db, after):
    return db.execute(
        "SELECT sequence, event_id, bucket_ms, payload FROM activity_buckets "
        "WHERE sequence > ? ORDER BY sequence LIMIT 50", (after,)
    ).fetchall()


def checked_message(row):
    seq, key, start, raw = row
    try:
        event = json.loads(raw)
        # Reuse Day 1's allowlist. Never forward extra fields or unvalidated values.
        valid = validate(json.dumps({k: event[k] for k in ("event_id", "bucket_ms", "counts")}))
        if event != valid or key != valid["event_id"] or start != valid["bucket_ms"]:
            raise ValueError
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise ValueError(f"Unexpected Day 1 bucket at sequence {seq}. Nothing sent for this row.") from exc
    return key.encode(), json.dumps(valid, sort_keys=True, separators=(",", ":")).encode()


def round_trip(producer, reader, key, value):
    # This lab sends one bucket at a time to make verification easy to follow.
    delivery = []
    producer.produce(TOPIC, key=key, value=value,
                     on_delivery=lambda err, msg: delivery.append((err, msg)))
    if producer.flush(25) or not delivery:
        raise RuntimeError("Producer timed out. Check Docker Desktop and the broker.")
    error, sent = delivery[0]
    if error is not None:
        raise RuntimeError(f"Kafka rejected the message: {error}")
    partition, offset = sent.partition(), sent.offset()
    reader.assign([TopicPartition(TOPIC, partition, offset)])
    received = reader.poll(20)
    if received is None:
        raise RuntimeError("Read-back timed out. A retry may send this event_id again.")
    if received.error():
        raise KafkaException(received.error())
    if (received.partition(), received.offset(), received.key(), received.value()) != (
            partition, offset, key, value):
        raise RuntimeError("Read-back mismatch. The local checkpoint was not advanced.")
    return partition, offset


def run(db_file, state, follow=False, server=SERVER):
    if not db_file.is_file():
        raise FileNotFoundError("Place this script beside your Day 1 input_activity.sqlite3 file.")
    with closing(sqlite3.connect(db_file.as_uri() + "?mode=ro", uri=True, timeout=5)) as db:
        last = int(state.read_text(encoding="ascii")) if state.exists() else 0
        newest = db.execute("SELECT COALESCE(MAX(sequence),0) FROM activity_buckets").fetchone()[0]
        if last < 0 or last > newest:
            raise ValueError("Checkpoint does not match this database. Check the source file.")
        print(f"SQLite latest sequence = {newest} | Last verified = {last}", flush=True)
        if not newest and not follow:
            print("No buckets yet. Start collector.py, use the input pad, stop and save, then retry.")
            return 0
        producer = Producer({"bootstrap.servers": server, "enable.idempotence": True,
                             "acks": "all", "message.timeout.ms": 20000,
                             "allow.auto.create.topics": False})
        meta = producer.list_topics(timeout=12).topics.get(TOPIC)
        if meta is None or meta.error is not None:
            raise RuntimeError(f"Create topic {TOPIC} first, then retry.")
        reader = Consumer({"bootstrap.servers": server, "group.id": "lab-check-" + uuid4().hex,
                           "enable.auto.commit": False, "auto.offset.reset": "error",
                           "allow.auto.create.topics": False})
        total = 0
        try:
            state.parent.mkdir(parents=True, exist_ok=True)
            if follow:
                print("Following new saved buckets. Press Ctrl+C to stop.", flush=True)
            while True:
                rows = next_rows(db, last)
                if not rows:
                    if not follow:
                        print(f"New buckets verified = {total}. Last verified sequence = {last}.")
                        return total
                    time.sleep(1)
                    continue
                for row in rows:
                    key, value = checked_message(row)
                    part, pos = round_trip(producer, reader, key, value)
                    # Crash before checkpoint replacement may cause redelivery.
                    # Deduplicate by event_id in downstream processing.
                    pending = state.with_suffix(".tmp")
                    pending.write_text(str(row[0]), encoding="ascii")
                    pending.replace(state)
                    last = row[0]
                    total += 1
                    print(f"PASS sequence={last} partition={part} offset={pos}", flush=True)
        finally:
            reader.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--follow", action="store_true", help="Keep polling for new buckets.")
    opts = parser.parse_args()
    tag = hashlib.sha256(str(SOURCE).encode()).hexdigest()[:16]
    # Keep local progress outside the public Git repository. No payloads are saved here.
    checkpoint = Path.home() / ".activity-lab" / f"{TOPIC}-{tag}.seq"
    try:
        run(SOURCE, checkpoint, opts.follow)
    except KeyboardInterrupt:
        print("Stopped. Run again to resume from the last verified bucket.")
    except (OSError, ValueError, sqlite3.Error, KafkaException, RuntimeError) as exc:
        sys.exit(f"Stopped: {exc}")
