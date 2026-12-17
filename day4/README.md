# Day 4 | Bronze to Silver

Run from the repository root in Windows PowerShell after completing Day 3. Docker Desktop must have the Day 3 Spark image and named volume with cached Delta 3.3.2 jars and a populated Bronze Delta table. No broker connection is needed. Use a single Day 4 writer and leave Bronze idle during reconciliation.

```powershell
$py = '.\.venv\Scripts\python.exe'
& $py -B .\day4\test_contract.py
& $py -B .\day4\run.py check
& $py -B .\day4\run.py demo
& $py -B .\day4\run.py once
& $py -B .\day4\run.py inspect
& $py -B .\day4\run.py restart
```

- **check** checks the volume, cached dependencies, scripts and Bronze log.
- **demo** uses temporary synthetic Delta tables and two streaming runs. Expect 7 rows, 1 Silver winner, 2 equivalent repeats and 4 quarantine records.
- **once** consumes available Bronze data with a separate checkpoint and updates both outputs.
- **inspect** audits the current snapshots and displays the Silver schema and contract summary.
- **restart** resumes the stream and requires the original query ID and zero new input. New input may be processed before the idle check fails.

## Contract and recovery

Silver retains the first valid payload for each canonical UUID v4, using the earliest ingestion time then Kafka position to resolve new IDs within a batch. Properties are normalized before hashing. Equivalent repeats do not add rows. A different valid payload becomes ID_CONFLICT. Invalid records keep the first validation reason. The quarantine key is the Kafka topic, partition and offset within the same topic lifetime.

The activity-lab-spark-data volume holds the source /lab/delta/activity_bronze, targets /lab/delta/activity_silver and /lab/delta/activity_quarantine, and progress under /lab/checkpoints/activity_silver. Preserve all of them. Writes to the two tables are separate insert-only merges. Retry with the same checkpoint after an interruption. The audit compares up to 10,000 rows per table on the local Spark driver. Replace this bounded check with distributed reconciliation for larger datasets.

Keep real captures, databases, logs, credentials and checkpoints out of Git.
