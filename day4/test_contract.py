"""Run on the laptop with Python only."""
import json
import unittest
from contract import decode, fixture


class Rules(unittest.TestCase):
    def reason(self, **changes):
        return decode(json.dumps({**fixture(), **changes}), fixture()["event_id"])[-1]

    def test_valid(self):
        self.assertIsNone(self.reason())
        self.assertIsNone(self.reason(counts={"key_Space": 100000, "wheel_left": 1}))

    def test_shape(self):
        for raw in ("{", None, '{"counts":{"a":1,"a":1}}'):
            self.assertEqual(decode(raw, "k")[-1], "MALFORMED_JSON")
        self.assertEqual(self.reason(extra=True), "BAD_FIELDS")
        self.assertEqual(decode("[]", "k")[-1], "BAD_FIELDS")

    def test_identity(self):
        self.assertEqual(self.reason(event_id="oops"), "BAD_UUID")
        self.assertEqual(decode(json.dumps(fixture()), None)[-1], "KEY_MISMATCH")

    def test_schema(self):
        for value in (True, "1", 2, 1.0):
            self.assertEqual(self.reason(schema_version=value), "BAD_VERSION")
        self.assertEqual(self.reason(scope="other"), "BAD_SCOPE")
        self.assertEqual(self.reason(bucket_seconds=5), "BAD_WIDTH")

    def test_timestamp(self):
        for value in (-10000, 1, None, 2**53, 10000.0):
            self.assertEqual(self.reason(bucket_ms=value), "BAD_BUCKET")

    def test_counts(self):
        for value in (None, {}, [], {"not_on_pad": 1}):
            self.assertEqual(self.reason(counts=value), "BAD_METRIC")
        for n in (0, -1, 100001, "3", 1.5, True, None):
            self.assertEqual(self.reason(counts={"key_KeyA": n}), "BAD_COUNT")

    def test_payload_hash(self):
        obj = fixture()
        key = obj["event_id"]
        original = decode(json.dumps(obj), key)[-2]
        self.assertEqual(original, decode(json.dumps(obj, sort_keys=True, indent=2), key)[-2])
        obj["counts"]["key_KeyA"] += 1
        self.assertNotEqual(original, decode(json.dumps(obj), key)[-2])


if __name__ == "__main__":
    unittest.main(verbosity=2)
