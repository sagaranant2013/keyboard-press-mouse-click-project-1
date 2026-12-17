"""Windows-side launcher. Run from the existing repository with its Day 2 Python."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
from contextlib import closing

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
IMAGE = "apache/spark:3.5.7-scala2.12-java17-python3-ubuntu"
PACKAGES = ("org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7,"
            "io.delta:delta-spark_2.12:3.3.2")
NETWORK = os.environ.get("ACTIVITY_NETWORK", "activity-lab_default")
VOLUME = "activity-lab-spark-data:/lab"
NAME = "activity-lab-bronze"
DEMO = "activity-events-day3-test"


def docker(*args, **options):
    # Pass an argument list so spaces in a Windows folder do not split the path.
    subprocess.run(["docker", *args], check=True, **options)


def setup():
    docker("network", "inspect", NETWORK, "--format", "{{.Name}}")
    docker("pull", IMAGE)
    # Only this short setup step runs as root, isolated from the network and host files.
    docker("run", "--rm", "--network", "none", "--user", "0:0", "-v", VOLUME,
           "--entrypoint", "/bin/sh", IMAGE, "-ec",
           "mkdir -p /lab/ivy /lab/delta /lab/checkpoints && "
           "chown spark /lab/ivy /lab/delta /lab/checkpoints")
    # Check the Docker listener and permissions as the normal Spark user.
    docker("run", "--rm", "--network", NETWORK, "-v", VOLUME,
           "--entrypoint", "python3", IMAGE, "-c",
           "import os,socket; socket.create_connection(('kafka',19092),10).close(); "
           "assert all(os.access('/lab/'+p,os.W_OK) for p in ('ivy','delta','checkpoints')); "
           "print('PASS Spark container can reach kafka:19092 and write to its volume')")


def canonical(data):
    # Match the JSON bytes produced by Day 2 checked_message().
    return json.dumps(data, sort_keys=True, separators=(",", ":")).encode("utf-8")


def expected_hashes(after):
    # No SQLite files are mounted into the container. Only send digests for this test.
    database = ROOT / "input_activity.sqlite3"
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute("SELECT payload FROM activity_buckets WHERE sequence > ? "
                          "ORDER BY sequence LIMIT 101", (after,)).fetchall()
    if not 1 <= len(rows) <= 100:
        raise ValueError("Expected 1 to 100 buckets. Check the marker and save one new capture.")
    return [hashlib.sha256(canonical(json.loads(row[0]))).hexdigest() for row in rows]


def replay():
    # Send two copies of one known synthetic bucket to an isolated topic.
    from confluent_kafka import KafkaError, KafkaException, Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    config = {"bootstrap.servers": "127.0.0.1:9092"}
    admin = AdminClient(config)
    topic = NewTopic(DEMO, num_partitions=1, replication_factor=1)
    try:
        admin.create_topics([topic], request_timeout=15)[DEMO].result(20)
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    data = {"event_id": "d0a10001-0000-4000-8000-000000000001",
            "schema_version": 1, "bucket_ms": 1767261600000, "bucket_seconds": 10,
            "scope": "focused_pad", "counts": {"key_KeyA": 3, "key_Space": 2,
                                              "key_Backspace": 1, "click_primary": 2}}
    producer = Producer({**config, "enable.idempotence": True, "message.timeout.ms": 30000})
    delivered = []
    for _ in range(2):
        producer.produce(DEMO, partition=0, key=data["event_id"].encode(), value=canonical(data),
                         on_delivery=lambda err, msg: delivered.append((err, msg.offset())))
    if producer.flush(40) or len(delivered) != 2 or any(err for err, _ in delivered):
        raise RuntimeError("Synthetic delivery failed. Check the broker and retry replay.")
    offsets = [offset for _, offset in delivered]
    if len(set(offsets)) != 2:
        raise RuntimeError("Expected two different offsets.")
    print("Test partition 0, offsets", offsets, flush=True)
    return {"offsets": offsets, "hashes": [hashlib.sha256(canonical(data)).hexdigest()]}


def submit(mode, checks):
    # One named container prevents concurrent writers using the same checkpoint.
    opts = ["run", "--rm", "--init", "--name", NAME, "--network", NETWORK,
            "-v", VOLUME, "-v", f"{HERE}:/app:ro", "-e", "PYTHONUNBUFFERED=1",
            "-e", "LAB_CHECKS", "--entrypoint", "/opt/spark/bin/spark-submit", IMAGE]
    # Use the image's Spark, Java and Python. Cache downloaded jars in the named volume.
    docker(*opts, "--master", "local[2]", "--driver-memory", "1g",
           "--conf", "spark.jars.ivy=/lab/ivy",
           "--repositories", "https://repo.maven.apache.org/maven2",
           "--packages", PACKAGES, "/app/bronze.py", mode,
           env={**os.environ, "LAB_CHECKS": json.dumps(checks)})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["setup", "once", "restart", "live", "finish",
                                         "verify", "inspect", "replay"])
    parser.add_argument("--after", type=int)
    args = parser.parse_args()
    if args.mode == "verify":
        if args.after is None or args.after < 0:
            parser.error("verify requires --after followed by the saved sequence")
    elif args.after is not None:
        parser.error("--after is only for verify")
    if args.mode == "setup":
        setup()
    elif args.mode == "finish":
        docker("exec", NAME, "touch", "/tmp/finish-bronze")
    else:
        checks = {}
        if args.mode == "verify":
            checks["hashes"] = expected_hashes(args.after)
        if args.mode == "replay":
            checks = replay()
        submit(args.mode, checks)


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.returncode)
    except (OSError, ValueError, RuntimeError, sqlite3.Error) as error:
        raise SystemExit(f"Stopped: {error}")
