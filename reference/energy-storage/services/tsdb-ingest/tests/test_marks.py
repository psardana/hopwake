import unittest

from hopwake_hook import STORE, Hook

import json

from tsdb_ingest.records import NS, Marker, Row, SkipFault

T = "energy.measurements.Measurement"


class FakeHook:
    def __init__(self, known=()):
        self.known = set(known)
        self.marks = []
        self.payloads = []
        self.tries = 0

    def mark_time(self, op, device, message_type, at, payload=None):
        self.marks.append((op, device, message_type, at))
        self.payloads.append(payload)

    def mark_time_alias(self, op, kind, value, message_type, at, payload=None):
        self.tries += 1
        if (kind, value) not in self.known:
            return False
        self.marks.append((op, kind + ":" + value, message_type, at))
        self.payloads.append(payload)
        return True


class MarkerTest(unittest.TestCase):
    def test_alias_marked_once(self):
        h = FakeHook(known={("systemId", "100042")})
        m = Marker(h, "systemId")
        self.assertTrue(m.mark("100042", T, 1731900000 * NS))
        self.assertTrue(m.mark("100042", T, 1731900000 * NS))
        self.assertTrue(m.mark("100042", T, 1731900001 * NS))
        self.assertEqual(h.marks, [(STORE, "systemId:100042", T, 1731900000 * NS), (STORE, "systemId:100042", T, 1731900001 * NS)])
        self.assertEqual(h.tries, 2)

    def test_unknown_alias_tried_again(self):
        h = FakeHook()
        m = Marker(h, "systemId")
        self.assertFalse(m.mark("100045", T, 5 * NS))
        self.assertFalse(m.mark("100045", T, 5 * NS))
        self.assertEqual(h.tries, 2)
        h.known.add(("systemId", "100045"))
        self.assertTrue(m.mark("100045", T, 5 * NS))
        self.assertTrue(m.mark("100045", T, 5 * NS))
        self.assertEqual(h.tries, 3)
        self.assertEqual(len(h.marks), 1)

    def test_device_marked_once(self):
        h = FakeHook()
        m = Marker(h)
        self.assertTrue(m.mark("EMS0000020", T, 5 * NS))
        self.assertTrue(m.mark("EMS0000020", T, 5 * NS))
        self.assertEqual(h.marks, [(STORE, "EMS0000020", T, 5 * NS)])

    def test_no_hook(self):
        self.assertTrue(Marker(None, "systemId").mark("1", T, NS))

    def test_forgets_when_full(self):
        h = FakeHook(known={("systemId", "1")})
        m = Marker(h, "systemId")
        m.LIMIT = 2
        for s in range(4):
            m.mark("1", T, s * NS)
        m.mark("1", T, 0)  # forgotten when the set passed the limit
        self.assertEqual(h.tries, 5)

    def test_stored_row_is_the_payload(self):
        row = Row("100042", T, 1731900000 * NS + 123_456_789, '{"systemId":"100042","power_w":2000,"cells":[{"v":3.3}]}')
        for alias_kind, h in (("", FakeHook()), ("systemId", FakeHook(known={("systemId", "100042")}))):
            with self.subTest(alias_kind=alias_kind):
                self.assertTrue(Marker(h, alias_kind).mark(row.key, T, row.at_ns, payload=row.payload))
                (payload,) = h.payloads
                self.assertTrue(callable(payload), "the payload is built only when the hook asks for it")
                self.assertEqual(json.loads(payload()), {
                    "key": "100042",
                    "message_type": T,
                    "time": "2024-11-18T03:20:00.123456Z",  # to the microsecond, as timestamptz keeps it
                    "data": {"systemId": "100042", "power_w": 2000, "cells": [{"v": 3.3}]},
                })

    def test_real_hook_builds_no_payload_for_unwatched_devices(self):
        # No HOPWAKE_API: nothing is watched, so the row is never rendered.
        h = Hook(tenant="energy-storage", hop="hook:tsdb.stored", endpoint="http://127.0.0.1:9", service="tsdb-ingest", aliases="")
        built = []
        try:
            self.assertTrue(Marker(h).mark("EMS0000042", T, NS, payload=lambda: built.append(1) or "{}"))
            self.assertEqual(h.accepted, 1)
            self.assertEqual(built, [])
        finally:
            h.close(timeout=1)

    def test_real_hook_without_aliases(self):
        # No HOPWAKE_API: no alias is known, nothing is sent.
        h = Hook(tenant="energy-storage", hop="hook:tsdb.stored", endpoint="http://127.0.0.1:9", service="tsdb-ingest", aliases="")
        try:
            m = Marker(h, "systemId")
            self.assertFalse(m.mark("100042", T, 1731900000 * NS))
            self.assertEqual(h.accepted, 0)
        finally:
            h.close(timeout=1)


class SkipFaultTest(unittest.TestCase):
    def test_timing(self):
        now = [100.0]
        f = SkipFault(" 100042, 100043,,", "30s", clock=lambda: now[0], wall=lambda: 1700000000.0)
        self.assertEqual(f.keys, {"100042", "100043"})
        self.assertFalse(f.skips("100042"))
        now[0] = 129.9
        self.assertFalse(f.skips("100042"))
        now[0] = 130.0
        self.assertTrue(f.skips("100042"))
        self.assertTrue(f.skips("100043"))
        self.assertFalse(f.skips("100044"))
        self.assertEqual(f.describe(), '{"fault":"skip","keys":2,"from":"2023-11-14T22:13:50Z"}')

    def test_at_once(self):
        # An unset, unparsable or negative FAULT_AFTER starts the fault at start.
        for after in ("", "0s", "soon", "-5s"):
            f = SkipFault("1", after, clock=lambda: 0.0)
            self.assertTrue(f.skips("1"), after)

    def test_no_keys(self):
        f = SkipFault("", "0s")
        self.assertEqual(f.keys, set())
        self.assertFalse(f.skips(""))


if __name__ == "__main__":
    unittest.main()
