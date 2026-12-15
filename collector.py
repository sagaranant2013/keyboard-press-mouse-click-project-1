import argparse
import json
import sqlite3
import string
import sys
from collections import Counter
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from uuid import UUID

HOST = "127.0.0.1:8765"
ORIGIN = "http://" + HOST
DB = Path(__file__).resolve().with_name("input_activity.sqlite3")
KEY_CODES = (
    ["Key" + letter for letter in string.ascii_uppercase]
    + ["Digit" + digit for digit in string.digits]
    + [
        "Space", "Backspace", "Delete", "Enter", "Tab", "Escape",
        "ArrowLeft", "ArrowRight", "ArrowUp", "ArrowDown",
        "ShiftLeft", "ShiftRight", "ControlLeft", "ControlRight",
        "AltLeft", "AltRight", "Home", "End", "PageUp", "PageDown",
    ]
)
ALLOWED = {"key_" + code for code in KEY_CODES} | {
    "click_primary", "click_middle", "click_secondary",
    "wheel_events", "wheel_left", "wheel_right", "wheel_up", "wheel_down",
    "scroll_bursts", "ctrl_wheel",
}
EXPECTED_COUNTS = {
    "controlled": {
        "key_KeyA": 3, "key_Space": 2, "key_Backspace": 1, "click_primary": 2,
    },
    "scope": {
        "key_KeyA": 1, "key_Space": 0, "key_Backspace": 0, "click_primary": 0,
    },
}

PAGE = r'''
<!doctype html>
<html lang="en">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Input Activity Lab</title>
<style>
  body { font: 1rem system-ui; max-width: 42rem; margin: 3rem auto; padding: 0 1rem; }
  #pad { padding: 2rem; min-height: 6rem; border: 2px solid #687387; border-radius: .6rem; }
  #pad:focus { outline: 3px solid #215dbd; outline-offset: 4px; }
  button { margin: .5rem 0 1rem; padding: .55rem .85rem; }
</style>
<h1>Input Activity Lab</h1>
<p>Start capture, then press keys, click, or scroll over the pad. The collector saves counts in 10-second buckets.</p>
<button id="toggle">Start capture</button>
<div id="pad" tabindex="0">Input pad<br>Primary clicks this capture: <span id="primary-clicks">0</span></div>
<p id="status" role="status">Capture stopped.</p>
<script>
const pad = document.querySelector("#pad");
const toggle = document.querySelector("#toggle");
const status = document.querySelector("#status");
const primaryClickDisplay = document.querySelector("#primary-clicks");
const allowed = new Set(__ALLOWED__);
const buckets = new Map();
const pending = [];
const auxiliaryButtons = {1: "click_middle", 2: "click_secondary"};
let recording = false;
let sending = false;
let captureHasActivity = false;
let primaryClicks = 0;
let lastScroll = -Infinity;

function bucketStart() {
  return Math.floor(Date.now() / 10000) * 10000;
}

function count(...names) {
  captureHasActivity = true;
  const start = bucketStart();
  if (!buckets.has(start)) buckets.set(start, {});
  const counts = buckets.get(start);
  for (const name of names) counts[name] = (counts[name] || 0) + 1;
}

function inScope(event) {
  return recording && document.activeElement === pad && event.isTrusted;
}

pad.addEventListener("keydown", event => {
  const name = "key_" + event.code;
  if (!inScope(event) || event.isComposing || !allowed.has(name)) return;
  if (!event.ctrlKey && !event.metaKey && !event.altKey) event.preventDefault();
  if (!event.repeat) count(name);
});

pad.addEventListener("click", event => {
  if (inScope(event) && event.button === 0 && event.detail > 0) {
    count("click_primary");
    primaryClicks += 1;
    primaryClickDisplay.textContent = String(primaryClicks);
  }
});

pad.addEventListener("pointerdown", event => {
  if (inScope(event) && event.pointerType === "mouse" && auxiliaryButtons[event.button]) {
    count(auxiliaryButtons[event.button]);
  }
});

pad.addEventListener("contextmenu", event => {
  if (inScope(event)) event.preventDefault();
});

pad.addEventListener("blur", () => { lastScroll = -Infinity; });

pad.addEventListener("wheel", event => {
  if (!inScope(event)) return;
  event.preventDefault();
  if (event.ctrlKey) {
    count("ctrl_wheel");
    return;
  }
  if (!event.deltaX && !event.deltaY) return;
  const metrics = ["wheel_events"];
  if (event.deltaX) metrics.push(event.deltaX > 0 ? "wheel_right" : "wheel_left");
  if (event.deltaY) metrics.push(event.deltaY > 0 ? "wheel_down" : "wheel_up");
  const now = performance.now();
  if (now - lastScroll >= 250) metrics.push("scroll_bursts");
  lastScroll = now;
  count(...metrics);
}, {passive: false});

async function flush(includeOpenBucket = false) {
  const current = bucketStart();
  for (const [start, counts] of buckets) {
    if (!includeOpenBucket && start >= current) continue;
    pending.push({event_id: crypto.randomUUID(), bucket_ms: start, counts});
    buckets.delete(start);
  }
  if (sending || (!pending.length && !toggle.disabled)) return;
  sending = true;
  try {
    while (pending.length) {
      const response = await fetch("/buckets", {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify(pending[0])
      });
      if (!response.ok) throw new Error("Save failed");
      pending.shift();
    }
    if (recording) {
      status.textContent = "Recording on the focused pad.";
    } else {
      status.textContent = captureHasActivity ? "Saved to SQLite." : "No activity to save.";
      toggle.disabled = false;
    }
  } catch {
    status.textContent = "Waiting to save. Keep this tab open while the server reconnects.";
  } finally {
    sending = false;
  }
}

toggle.addEventListener("click", () => {
  recording = !recording;
  toggle.textContent = recording ? "Stop and save" : "Start capture";
  lastScroll = -Infinity;
  if (recording) {
    captureHasActivity = false;
    primaryClicks = 0;
    primaryClickDisplay.textContent = "0";
    status.textContent = "Recording on the focused pad.";
    pad.focus();
  } else {
    toggle.disabled = true;
    status.textContent = "Saving to SQLite.";
    void flush(true);
  }
});
setInterval(() => { void flush(); }, 1000);
</script>
</html>
'''.replace("__ALLOWED__", json.dumps(sorted(ALLOWED))).encode("utf-8")


def validate(raw):
    data = json.loads(raw)
    if not isinstance(data, dict) or set(data) != {"event_id", "bucket_ms", "counts"}:
        raise ValueError("Expected an activity bucket")
    event_id = data["event_id"]
    start = data["bucket_ms"]
    counts = data["counts"]
    if not isinstance(event_id, str) or UUID(event_id).version != 4:
        raise ValueError("Invalid event ID")
    if type(start) is not int or not 0 <= start < 2**53 or start % 10_000:
        raise ValueError("Invalid bucket timestamp")
    if not isinstance(counts, dict) or not counts or set(counts) - ALLOWED:
        raise ValueError("Unexpected metrics")
    if any(type(value) is not int or not 0 < value <= 100_000 for value in counts.values()):
        raise ValueError("Invalid metric count")
    return {
        "event_id": str(UUID(event_id)),
        "schema_version": 1,
        "bucket_ms": start,
        "bucket_seconds": 10,
        "scope": "focused_pad",
        "counts": counts,
    }


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/" or self.headers.get("Host") != HOST:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(PAGE)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Security-Policy", "default-src 'self'; "
                         "script-src 'unsafe-inline'; style-src 'unsafe-inline'; "
                         "frame-ancestors 'none'; base-uri 'none'")
        self.end_headers()
        self.wfile.write(PAGE)

    def do_POST(self):
        if (self.path != "/buckets" or self.headers.get("Host") != HOST
                or self.headers.get("Origin") != ORIGIN):
            self.send_error(403)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 8192:
                raise ValueError("Invalid request size")
            event = validate(self.rfile.read(length))
        except (ValueError, TypeError, UnicodeError):
            self.send_error(400, "Invalid activity bucket")
            return
        try:
            with closing(sqlite3.connect(DB)) as db, db:
                db.execute(
                    "INSERT INTO activity_buckets (event_id, bucket_ms, payload) "
                    "VALUES (?, ?, ?) ON CONFLICT(event_id) DO NOTHING",
                    (event["event_id"], event["bucket_ms"], json.dumps(event)),
                )
        except sqlite3.Error:
            self.send_error(503, "SQLite write failed")
            return
        self.send_response(204)
        self.end_headers()


def inspect_database(args):
    with closing(sqlite3.connect(DB.as_uri() + "?mode=ro", uri=True)) as db:
        if args.mark:
            (latest_sequence,) = db.execute(
                "SELECT COALESCE(MAX(sequence), 0) FROM activity_buckets"
            ).fetchone()
            print(latest_sequence)
            return 0
        if args.show:
            for (payload,) in db.execute(
                "SELECT payload FROM activity_buckets ORDER BY sequence DESC LIMIT 10"
            ):
                print(payload)
            return 0

        counts = Counter()
        bucket_count = 0
        for (payload,) in db.execute(
            "SELECT payload FROM activity_buckets WHERE sequence > ? ORDER BY sequence",
            (args.after,),
        ):
            counts.update(json.loads(payload)["counts"])
            bucket_count += 1

    expected = EXPECTED_COUNTS[args.verify]
    actual = {name: counts[name] for name in expected}
    unexpected = {
        name: count for name, count in counts.items()
        if name.startswith(("key_", "click_")) and name not in expected
    }
    passed = bucket_count > 0 and actual == expected and not unexpected
    print(f"SQLite: {DB}")
    print(f"Buckets after sequence {args.after}: {bucket_count}")
    print(f"Expected: {json.dumps(expected)}")
    print(f"Observed: {json.dumps(actual)}")
    print(f"All observed metrics: {json.dumps(dict(counts), sort_keys=True)}")
    print("PASS" if passed else "FAIL")
    return 0 if passed else 1


def main():
    parser = argparse.ArgumentParser(description="Capture and inspect local input-pad activity.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--show", action="store_true", help="Print the 10 latest bucket payloads.")
    mode.add_argument("--mark", action="store_true", help="Print the latest SQLite sequence.")
    mode.add_argument("--verify", choices=EXPECTED_COUNTS, help="Check a marked capture.")
    parser.add_argument("--after", type=int, help="Sequence printed by --mark before the capture.")
    args = parser.parse_args()
    if args.verify and (args.after is None or args.after < 0):
        parser.error("--verify requires a nonnegative --after sequence")
    if args.after is not None and not args.verify:
        parser.error("--after requires --verify")
    if args.show or args.mark or args.verify:
        try:
            return inspect_database(args)
        except sqlite3.Error as exc:
            print(f"Could not read {DB}: {exc}. Start the collector first.", file=sys.stderr)
            return 1

    with closing(sqlite3.connect(DB)) as db, db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute(
            "CREATE TABLE IF NOT EXISTS activity_buckets ("
            "sequence INTEGER PRIMARY KEY, event_id TEXT NOT NULL UNIQUE, "
            "bucket_ms INTEGER NOT NULL, payload TEXT NOT NULL)"
        )
    with ThreadingHTTPServer(("127.0.0.1", 8765), Handler) as server:
        print(f"Open {ORIGIN} | SQLite: {DB}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
