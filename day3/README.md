# Day 3 · Kafka to Bronze Delta

A Windows Python launcher starts local PySpark in Docker on the same network as the Day 2 Kafka broker. A named volume holds the Delta transaction log, data, Spark progress and downloaded dependencies. The container can be removed between runs. The setup does not mount the SQLite database or the entire repository.

```mermaid
flowchart TD
  pad["Focused browser pad"] -->|"10-second buckets"| db["SQLite · activity_buckets"]
  db -->|"sequence"| bridge["Python bridge"]
  bridge -->|"event_id as key"| topic["Kafka · activity-events"]
  topic --> spark["Spark Structured Streaming"]
  spark --> bronze["Bronze Delta · one row per Kafka record"]
  spark --> cp["Spark checkpoint · offsets and commits"]
  bronze --> silver["Silver · validate and deduplicate"]
  silver --> reject["Quarantine with reason"]
  silver --> gold["Gold · five-minute event-time totals"]
  gold --> pg["PostgreSQL serving tables"]
  pg --> bi["Power BI Desktop"]
```

## Run from the repository root in PowerShell

Prerequisites include Docker Desktop with Linux containers, a running Day 2 Kafka broker reachable on the Compose network as `kafka:19092`, an existing `activity-events` topic with data and a Python environment containing the Day 2 client. Set `$env:ACTIVITY_NETWORK` in the launcher terminal if your network differs from `activity-lab_default`. The setup downloads the Spark image. The first Spark submission resolves the Kafka and Delta packages from Maven repositories.

```powershell
$py = '.\.venv\Scripts\python.exe'
& $py .\day3\test_day3.py
& $py .\day3\run.py setup
& $py .\day3\run.py once
& $py .\day3\run.py restart
```

Run each command separately and stop on failure. Keep the source idle for the restart test. The first read starts at the earliest retained offsets. A restart with the same checkpoint should keep the query ID and row count unchanged when no new records have arrived.

### Live test

1. In the first terminal run `& $py .\day3\run.py live`. Leave it open.
2. In a second terminal at the repository root run the following commands. Save the numeric mark and leave the bridge running.

```powershell
$py = '.\.venv\Scripts\python.exe'
$before = & $py .\collector.py --mark
$before
& $py .\kafka_bridge.py --follow
```

3. In a third terminal at the repository root run `.\.venv\Scripts\python.exe .\collector.py`. Open [the local pad](http://127.0.0.1:8765). Start capture, click twice on the pad, tap A three times, Space twice and Backspace once, then stop and save. Wait for all bridge acknowledgements and Spark progress.
4. In the second terminal stop the bridge with Ctrl+C. Keep the pad idle. Run each command separately and wait for the previous command to finish.

```powershell
& $py .\collector.py --verify controlled --after $before
& $py .\kafka_bridge.py
& $py .\day3\run.py finish
```

5. Wait for the first terminal to return to the prompt. In the second terminal run the following. If the launcher uses a custom network, set it here too.

```powershell
& $py .\day3\run.py verify --after $before
& $py .\day3\run.py restart
& $py .\day3\run.py replay
```

The verify action checks the canonical payload hashes of 1–100 saved SQLite buckets after the marker and checks Kafka key equality. It checks presence, so extra source deliveries can still exist. The restart check tests physical progress. The replay check sends two copies of a synthetic bucket to an isolated topic and verifies both offsets. Use `inspect` to read the production Bronze summary without starting ingestion.

| Runtime resource | Location |
| --- | --- |
| Spark container | `activity-lab-bronze` while running |
| Named volume | `activity-lab-spark-data` mounted at `/lab` |
| Main topic | `activity-events` |
| Main Delta table | `/lab/delta/activity_bronze` |
| Main Spark progress | `/lab/checkpoints/activity_bronze` |
| Replay topic | `activity-events-day3-test` |
| Replay Delta table and progress | Same parent directories, leaf `activity_bronze_test` |
| Ivy package cache | `/lab/ivy` |

Preserve each table together with its checkpoint. Use one writer at a time. A different Kafka offset can carry the same event ID. Silver will enforce logical uniqueness. The audit scans the full table and suits this small lab. Keep real payloads, runtime state and personal paths out of Git.

[Kafka source](https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html) · [Spark triggers](https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html#triggers) · [Delta compatibility](https://docs.delta.io/releases/) · [Delta streaming](https://docs.delta.io/delta-streaming/)
