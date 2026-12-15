# Personal Input Activity Lakehouse

Day 1 captures aggregate keyboard and pointer counts from a focused browser test pad and saves them to SQLite. Each row contains activity from one UTC-aligned 10-second bucket. A capture may produce several rows. Day 2 will read the saved payloads in SQLite sequence order and publish them to Kafka.

## 1. Create the project folder

Use Windows PowerShell. The commands below assume the ZIP is in Downloads. If you downloaded it elsewhere, change `$Zip` to the actual path.

```powershell
$Project = Join-Path $env:USERPROFILE 'personal-input-activity-lakehouse'
$Zip = Join-Path $env:USERPROFILE 'Downloads\day1-starter.zip'
New-Item -ItemType Directory -Path $Project -Force | Out-Null
Expand-Archive -LiteralPath $Zip -DestinationPath $Project
Set-Location $Project
Get-ChildItem -Force
py -3 --version
git --version
```

Open the folder in VS Code via **File → Open Folder**. If `py -3` is unavailable, try `python --version` and use `python` in place of `py -3` throughout. Install Python 3 if neither command works. Install Git for Windows if `git --version` fails, then reopen PowerShell. The collector uses Python's standard library, including `sqlite3`.

| File | Role |
|---|---|
| `collector.py` | Serves the input pad, validates browser bucket data, saves SQLite rows, and verifies test totals. |
| `.gitignore` | Excludes runtime databases, capture exports under `exports/` or `captures/`, and local configuration. |
| `tests/fixtures/activity_bucket.json` | Synthetic bucket with fixed counts and event ID. |
| `README.md` | Setup, verification, and Git commands. |

## 2. Start the collector

In the first PowerShell window, from the project folder, run the following and leave it running.

```powershell
py -3 -m py_compile collector.py
py -3 collector.py
```

The terminal prints `Open http://127.0.0.1:8765` and the full SQLite path. Open [the input pad](http://127.0.0.1:8765) in one Edge or Chrome tab. Disconnect the external mouse for the touchpad test. Keep the capture stopped until you mark the starting sequence.

## 3. Capture and verify the known counts

Open a second PowerShell window for SQLite verification. A marker is the last saved SQLite sequence before your test. It is `0` on a fresh database.

```powershell
Set-Location (Join-Path $env:USERPROFILE 'personal-input-activity-lakehouse')
$ControlledMark = py -3 collector.py --mark
$ControlledMark
```

1. Select **Start capture**. The pad receives focus automatically.
2. Press and release **A** three times, **Space** twice, and **Backspace** once.
3. Make two ordinary primary clicks inside the pad, preferably spaced apart.
4. Leave the pointer over the pad and try a vertical two-finger swipe, then a horizontal swipe. Scroll counts may vary by device. They do not affect the fixed count check.
5. Select **Stop and save**. Keep the tab open and wait for **Saved to SQLite.**
6. In the second PowerShell window, inspect the latest JSON payloads and verify the totals for the marked capture.

```powershell
py -3 collector.py --show
py -3 collector.py --verify controlled --after $ControlledMark
```

| Metric | Expected |
|---|---:|
| `key_KeyA` | 3 |
| `key_Space` | 2 |
| `key_Backspace` | 1 |
| `click_primary` | 2 |

Expect `PASS`. Verification sums all rows after the marker, including rows earlier than the 10 shown by `--show`. Wheel metrics appear under `All observed metrics` when the browser delivers those events. A single scroll gesture can generate several wheel events. A horizontal metric can stay absent if the touchpad or its settings do not emit horizontal wheel events.

## 4. Verify key repeat and focus

In the second PowerShell window, take a fresh marker. Use exactly one capture between each marker and its verification.

```powershell
$ScopeMark = py -3 collector.py --mark
```

1. Select **Start capture**. Hold **A** down for about two seconds, then release it.
2. Click the page heading outside the pad so its focus outline disappears. Press **A** twice, then **Space** and **Backspace** once each outside the pad.
3. Select **Stop and save** and wait for **Saved to SQLite.**

```powershell
py -3 collector.py --verify scope --after $ScopeMark
```

Expect `PASS` with A = 1, Space = 0, Backspace = 0, and primary clicks = 0. The held key contributes one press. The interactions outside the pad contribute zero counts.

## 5. Inspect the synthetic bucket for Day 2

```powershell
py -3 -m json.tool tests/fixtures/activity_bucket.json
Get-Item input_activity.sqlite3 | Select-Object -ExpandProperty FullName
```

The fixture's event ID is `d0a10001-0000-4000-8000-000000000001`. Its `bucket_ms` is `1767261600000`, which is `2026-01-01 10:00:00 UTC`. It matches the saved payload fields and can be published directly as a JSON value in a test. Keep this fixture file separate from the live SQLite capture. Use a dedicated fixture run when demonstrating the fixed historical timestamp in later streaming stages.

Record the database path, your observed verification totals, and one real `event_id` from `--show` in your local notes for Day 2. `activity_buckets` has a local `sequence`, a unique `event_id`, the `bucket_ms` timestamp, and the complete JSON `payload`. You can stop the server with **Ctrl+C** after the browser confirms the last save.

## 6. Commit the Day 1 checkpoint

From the project folder, initialize Git and confirm the runtime database paths are ignored. Stage the four listed files and inspect the staged content before committing.

```powershell
git init -b main
git check-ignore -- input_activity.sqlite3 input_activity.sqlite3-wal input_activity.sqlite3-shm
git add -- .gitignore collector.py README.md tests/fixtures/activity_bucket.json
git diff --cached --name-only
git diff --cached --check
git diff --cached
```

The name list should contain exactly the four starter files. Press `q` to exit the diff viewer, then run the following.

```powershell
git commit -m "Add Day 1 input activity collector and synthetic fixture"
git status --short
git log -1 --oneline
```

If Git prompts for your identity, set `git config user.name "Your Name"` and `git config user.email "Your GitHub email or noreply address"` in this repository, then retry the commit. Public publishing is scheduled for Day 7.

## Troubleshooting

- **The browser cannot connect.** Confirm the first window is still running the collector. Use the exact address printed by the script. If port 8765 is already in use, check whether you have an earlier copy of the collector running.
- **The status says it is waiting to save.** Keep the tab open. If the server stopped, restart it in the first window so the browser can retry its pending writes.
- **The verifier reports `FAIL`.** Check the visible totals and the marker. Use one tab, wait for each save to finish, and retake the marker before repeating the test. The verifier exits with code `1` on a mismatch.
