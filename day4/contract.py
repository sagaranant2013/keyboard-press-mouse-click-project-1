"""The Day 1 wire contract. No Spark dependency, so it also runs on Windows."""
import hashlib
import json
import string
from uuid import UUID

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
FIELDS = ("event_id", "schema_version", "bucket_ms", "bucket_seconds", "scope", "counts")
SCHEMA = ("event_id STRING, schema_version INT, bucket_ms BIGINT, bucket_seconds INT, "
          "scope STRING, counts MAP<STRING,INT>, payload_hash STRING, reason STRING")


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate JSON property")
    return result


def reject(reason):
    return (None,) * 7 + (reason,)


def decode(raw, key):
    try:
        obj = json.loads(raw, object_pairs_hook=unique_object)
    except (ValueError, TypeError, RecursionError):
        return reject("MALFORMED_JSON")
    if type(obj) is not dict or set(obj) != set(FIELDS):
        return reject("BAD_FIELDS")
    event, version, start, width, scope, counts = (obj[name] for name in FIELDS)
    try:
        uid = UUID(event) if isinstance(event, str) else None
    except ValueError:
        uid = None
    if not uid or uid.version != 4 or str(uid) != event:
        return reject("BAD_UUID")
    if key != event:
        return reject("KEY_MISMATCH")
    if type(version) is not int or version != 1:
        return reject("BAD_VERSION")
    if scope != "focused_pad":
        return reject("BAD_SCOPE")
    if type(width) is not int or width != 10:
        return reject("BAD_WIDTH")
    if type(start) is not int or not 0 <= start < 2**53 or start % 10000:
        return reject("BAD_BUCKET")
    if not isinstance(counts, dict) or not counts or set(counts) - ALLOWED:
        return reject("BAD_METRIC")
    if any(type(n) is not int or not 1 <= n <= 100000 for n in counts.values()):
        return reject("BAD_COUNT")
    canonical = json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("utf-8")
    digest = hashlib.sha256(canonical).hexdigest()
    return event, version, start, width, scope, counts, digest, None


def fixture():
    return {"event_id": "d0a10001-0000-4000-8000-000000000001",
            "schema_version": 1, "bucket_ms": 1767261600000, "bucket_seconds": 10,
            "scope": "focused_pad", "counts": {"key_KeyA": 3, "click_primary": 2}}
