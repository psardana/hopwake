import datetime as dt
import json
import os
import socket
import sys
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import hopwake_hook  # noqa: E402
from hopwake_hook import DROP, RECEIVE, ROUTE, SERVE, STORE, Hook, journey_id, time_journey_id  # noqa: E402
from hopwake_hook import hook as hookmod  # noqa: E402
from hopwake_hook.kafka import header  # noqa: E402

AT = dt.datetime(2026, 11, 18, 10, 0, 0, 750000, tzinfo=dt.timezone.utc)
TYPE = "telemetry.measurements.Measurement"
ENV = ("HOPWAKE_TENANT", "HOPWAKE_OTLP_ENDPOINT", "HOPWAKE_TIME_PRECISION", "HOPWAKE_API", "HOPWAKE_TOKEN")
REDACTED = "\u2039redacted\u203a"


class Collector:
    """Stands in for Hopwake: takes OTLP/JSON spans and serves aliases and,
    when given one, a capture list."""

    def __init__(self, aliases=None, capture=None):
        self.requests = []
        self.gets = []  # (path, Authorization header)
        self.aliases = aliases if aliases is not None else []
        self.capture = capture
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                outer.requests.append((self.path, self.headers.get("Content-Type"), json.loads(body)))
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b"{}")

            def do_GET(self):
                outer.gets.append((self.path, self.headers.get("Authorization")))
                status, data = 404, b"{}"
                if self.path == "/api/aliases":
                    status, data = 200, json.dumps(outer.aliases).encode()
                elif self.path == "/api/capture" and outer.capture is not None:
                    status, data = 200, json.dumps(outer.capture).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = "http://127.0.0.1:%d" % self.server.server_address[1]

    def spans(self):
        out = []
        for _, _, body in self.requests:
            for rs in body["resourceSpans"]:
                svc = {a["key"]: a["value"]["stringValue"] for a in rs["resource"]["attributes"]}["service.name"]
                for ss in rs["scopeSpans"]:
                    for s in ss["spans"]:
                        s = dict(s)
                        s["service"] = svc
                        s["attrs"] = {a["key"]: next(iter(a["value"].values())) for a in s["attributes"]}
                        out.append(s)
        return out

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class Silent:
    """Accepts connections and never answers."""

    def __init__(self):
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(64)
        self.url = "http://127.0.0.1:%d" % self.sock.getsockname()[1]

    def close(self):
        self.sock.close()


def unused_port_url():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return "http://127.0.0.1:%d" % port


class HookTest(unittest.TestCase):
    def setUp(self):
        self.env = mock.patch.dict(os.environ, {k: "" for k in ENV})
        self.env.start()
        for k in ENV:
            del os.environ[k]
        self.addCleanup(self.env.stop)

    def collector(self, aliases=None, capture=None):
        c = Collector(aliases, capture)
        self.addCleanup(c.close)
        return c

    def test_requires_tenant_and_hop(self):
        with self.assertRaises(ValueError):
            Hook(hop="hook:x")
        with self.assertRaises(ValueError):
            Hook(tenant="t")

    def test_defaults(self):
        h = Hook(tenant="t", hop="hook:x")
        self.addCleanup(h.close)
        self.assertEqual(h.endpoint, "http://localhost:4318")
        self.assertEqual(h.service, "hook:x")
        self.assertEqual(h.time_precision_ns, 0)
        self.assertIsNone(h.aliases_url)

    def test_environment_and_code_wins(self):
        os.environ.update({
            "HOPWAKE_TENANT": "env-tenant",
            "HOPWAKE_OTLP_ENDPOINT": unused_port_url(),
            "HOPWAKE_TIME_PRECISION": "500ms",
            "HOPWAKE_API": unused_port_url(),
        })
        h = Hook(hop="hook:x")
        self.addCleanup(h.close)
        self.assertEqual(h.tenant, "env-tenant")
        self.assertEqual(h.endpoint, os.environ["HOPWAKE_OTLP_ENDPOINT"])
        self.assertEqual(h.time_precision_ns, 500_000_000)
        self.assertEqual(h.aliases_url, os.environ["HOPWAKE_API"])
        g = Hook(tenant="code", hop="hook:x", endpoint="http://e:1", time_precision="1m", aliases="http://a:1")
        self.addCleanup(g.close)
        self.assertEqual((g.tenant, g.endpoint, g.time_precision_ns, g.aliases_url), ("code", "http://e:1", 60 * 10**9, "http://a:1"))
        self.assertEqual(Hook(tenant="t", hop="h", time_precision=dt.timedelta(seconds=10), endpoint="http://e:1").time_precision_ns, 10**10)

    def test_bad_precision_in_environment_is_ignored(self):
        os.environ["HOPWAKE_TIME_PRECISION"] = "soon"
        h = Hook(tenant="t", hop="h", endpoint=unused_port_url())
        self.addCleanup(h.close)
        self.assertEqual(h.time_precision_ns, 0)

    def test_on_the_wire(self):
        c = self.collector()
        before = time.time_ns()
        with Hook(tenant="t", hop="hook:x.stored", endpoint=c.url, service="svc", time_precision="1s") as h:
            h.mark(STORE, "dev-1", 7)
            h.mark_boot(STORE, "dev-1", "3", 18446744073709551615)
            h.mark_time_teach(STORE, "SEN1", "assetId", "100042", TYPE, AT)
        after = time.time_ns()
        path, ctype, _ = c.requests[0]
        self.assertEqual(path, "/v1/traces")
        self.assertEqual(ctype, "application/json")
        spans = c.spans()
        self.assertEqual(len(spans), 3)
        for s in spans:
            self.assertEqual(s["service"], "svc")
            self.assertEqual(s["name"], "hop hook:x.stored")
            self.assertEqual(s["kind"], 5)
            self.assertRegex(s["traceId"], r"^[0-9a-f]{32}$")
            self.assertRegex(s["spanId"], r"^[0-9a-f]{16}$")
            self.assertNotEqual(s["spanId"], "0" * 16)
            self.assertNotIn("parentSpanId", s)
            self.assertIsInstance(s["startTimeUnixNano"], str)
            self.assertEqual(s["startTimeUnixNano"], s["endTimeUnixNano"])
            self.assertTrue(before <= int(s["startTimeUnixNano"]) <= after)
            a = s["attrs"]
            self.assertEqual(a["hopwake.journey.id"], s["traceId"])
            for k, v in [("hopwake.schema", "hop/v1"), ("hopwake.tenant", "t"), ("hopwake.hop", "hook:x.stored"),
                         ("hopwake.op", "store"), ("hopwake.correlation", "derived"), ("messaging.system", "hook")]:
                self.assertEqual(a[k], v)
        seq, boot, teach = spans
        self.assertEqual(seq["traceId"], journey_id("t", "dev-1", 7))
        self.assertEqual(seq["attrs"]["hopwake.seq"], "7")
        self.assertNotIn("hopwake.message.type", seq["attrs"])
        self.assertNotIn("hopwake.device.alias", seq["attrs"])
        self.assertEqual(boot["traceId"], journey_id("t", "dev-1", 18446744073709551615, "3"))
        self.assertEqual(boot["attrs"]["hopwake.seq"], "-1")  # int64 on the wire, as Go sends it
        self.assertEqual(teach["traceId"], time_journey_id("t", "SEN1", TYPE, "2026-11-18T10:00:00Z"))
        self.assertEqual(teach["attrs"]["hopwake.seq"], "0")
        self.assertEqual(teach["attrs"]["hopwake.device.id"], "SEN1")
        self.assertEqual(teach["attrs"]["hopwake.message.type"], TYPE)
        self.assertEqual(teach["attrs"]["hopwake.device.alias"], "assetId:100042")

    def test_empty_message_type_is_not_sent(self):
        c = self.collector()
        with Hook(tenant="t", hop="h", endpoint=c.url) as h:
            h.mark_time(STORE, "m", "", 1794996000 * 10**9)
        (s,) = c.spans()
        self.assertNotIn("hopwake.message.type", s["attrs"])
        self.assertEqual(s["traceId"], time_journey_id("t", "m", "", "2026-11-18T10:00:00Z"))

    def test_served_once(self):
        c = self.collector()
        with Hook(tenant="t", hop="h", endpoint=c.url) as h:
            for _ in range(3):
                h.mark(SERVE, "d", 1)
                h.mark(STORE, "d", 1)
                h.mark_time(SERVE, "d", TYPE, AT)
        ops = sorted(s["attrs"]["hopwake.op"] for s in c.spans())
        self.assertEqual(ops, ["serve", "serve", "store", "store", "store"])

    def test_receive_and_drop(self):
        c = self.collector()
        with Hook(tenant="t", hop="h", endpoint=c.url) as h:
            h.mark(RECEIVE, "d", 1, reason="not sent: receive")
            h.mark(DROP, "d", 2, reason="humidity_percent 140 is outside 0 to 100")
            h.mark(DROP, "d", 3)
            h.mark_boot(DROP, "d", "7", 4, reason="boot")
            h.mark_time(DROP, "d", TYPE, AT, reason="time")
            h.mark_time_teach(DROP, "d", "assetId", "1", TYPE, AT, reason="teach")
            h.mark_time(STORE, "d", TYPE, AT, reason="not sent: store")
            h.mark(SERVE, "d", 1, reason="not sent: serve")
            h.mark(ROUTE, "d", 9, reason="not sent: route")
        got = {(s["attrs"]["hopwake.op"], s["attrs"]["hopwake.seq"], s["attrs"].get("hopwake.device.alias")): s["attrs"].get("hopwake.reason")
               for s in c.spans()}
        self.assertEqual(got, {
            ("receive", "1", None): None,
            ("drop", "2", None): "humidity_percent 140 is outside 0 to 100",
            ("drop", "3", None): None,
            ("drop", "4", None): "boot",
            ("drop", "0", None): "time",
            ("drop", "0", "assetId:1"): "teach",
            ("store", "0", None): None,
            ("serve", "1", None): None,
            ("route", "9", None): None,
        })

    def test_unknown_op_is_dropped(self):
        c = self.collector()
        with Hook(tenant="t", hop="h", endpoint=c.url) as h:
            with self.assertLogs("hopwake_hook", "WARNING"):
                h.mark("lose", "d", 1)
            self.assertEqual(h.accepted, 0)
        self.assertEqual(c.spans(), [])

    def test_served_memory_is_bounded(self):
        h = Hook(tenant="t", hop="h", endpoint=unused_port_url())
        self.addCleanup(h.close)
        self.assertTrue(h._first_serve(SERVE, "first"))
        for i in range(hookmod.SERVED_LIMIT - 1):
            h._first_serve(SERVE, str(i))
        self.assertFalse(h._first_serve(SERVE, "first"))
        self.assertTrue(h._first_serve(SERVE, "one more"))  # forgets all, then remembers this one
        self.assertEqual(len(h._served), 1)
        self.assertTrue(h._first_serve(SERVE, "first"))
        self.assertTrue(h._first_serve(STORE, "one more"))

    def test_unknown_alias_sends_nothing(self):
        h = Hook(tenant="t", hop="h", endpoint=unused_port_url())
        self.addCleanup(h.close)
        self.assertFalse(h.mark_time_alias(SERVE, "assetId", "100042", TYPE, AT))
        self.assertEqual(h.accepted, 0)
        self.assertEqual(h.queued, 0)

    def test_alias_from_the_list(self):
        c = self.collector([{"kind": "assetId", "value": "100042", "device": "SN00000042"}])
        with Hook(tenant="t", hop="h", endpoint=c.url, aliases=c.url + "/", time_precision="1s") as h:
            deadline = time.monotonic() + 5
            while not h.mark_time_alias(SERVE, "assetId", "100042", TYPE, AT):
                self.assertLess(time.monotonic(), deadline, "the alias list never arrived")
                time.sleep(0.02)
            self.assertFalse(h.mark_time_alias(SERVE, "assetId", "999999", TYPE, AT))
            self.assertEqual(h.accepted, 1)
        (s,) = c.spans()
        self.assertEqual(s["attrs"]["hopwake.device.id"], "SN00000042")
        self.assertEqual(s["attrs"]["hopwake.device.alias"], "assetId:100042")
        self.assertEqual(s["attrs"]["hopwake.op"], "serve")
        self.assertEqual(s["traceId"], time_journey_id("t", "SN00000042", TYPE, "2026-11-18T10:00:00Z"))

    def test_failed_alias_fetch_keeps_the_copy(self):
        c = self.collector([{"kind": "k", "value": "v", "device": "d"}])
        h = Hook(tenant="t", hop="h", endpoint=c.url, aliases=c.url)
        self.addCleanup(h.close)
        self.assertTrue(h._aliases.fetch())
        c.close()
        self.assertFalse(h._aliases.fetch())
        self.assertEqual(h._aliases.device("k", "v"), "d")

    def test_full_queue_drops(self):
        silent = Silent()
        self.addCleanup(silent.close)
        h = Hook(tenant="t", hop="h", endpoint=silent.url, queue_size=100)
        start = time.monotonic()
        for i in range(1000):
            h.mark(STORE, "d", i)
        self.assertLess(time.monotonic() - start, 0.5)
        self.assertLessEqual(h.queued, 100)
        self.assertGreaterEqual(h.dropped, 800)
        self.assertEqual(h.accepted + h.dropped, 1000)
        start = time.monotonic()
        self.assertFalse(h.close(timeout=0.5))
        self.assertLess(time.monotonic() - start, 1.5)

    def test_unreachable_endpoint(self):
        h = Hook(tenant="t", hop="h", endpoint=unused_port_url())
        start = time.monotonic()
        h.mark(STORE, "d", 1)
        h.mark_time(SERVE, "d", TYPE, AT)
        self.assertLess(time.monotonic() - start, 0.05)
        self.assertTrue(h.close(timeout=5))
        self.assertLess(time.monotonic() - start, 5)

    def test_slow_endpoint_is_given_up_on(self):
        silent = Silent()
        self.addCleanup(silent.close)
        h = Hook(tenant="t", hop="h", endpoint=silent.url)
        start = time.monotonic()
        h.mark(STORE, "d", 1)
        self.assertLess(time.monotonic() - start, 0.05)
        self.assertTrue(h.close(timeout=6))
        self.assertLess(time.monotonic() - start, 5)

    def test_bad_input_does_not_raise(self):
        h = Hook(tenant="t", hop="h", endpoint=unused_port_url())
        self.addCleanup(h.close)
        with self.assertLogs("hopwake_hook", "WARNING"):
            h.mark("stored", "d", 1)
            h.mark(STORE, "d", -1)
            h.mark_time(STORE, "d", TYPE, "yesterday")
        self.assertEqual(h.accepted, 0)

    def test_marks_after_close_are_dropped(self):
        c = self.collector()
        h = Hook(tenant="t", hop="h", endpoint=c.url)
        h.close()
        h.mark(STORE, "d", 1)
        self.assertEqual(h.accepted, 0)
        self.assertTrue(h.close())

    # -- payload samples

    def watched_collector(self):
        soon, gone = time.time() + 3600, time.time() - 1
        return self.collector(
            [{"kind": "assetId", "value": "100042", "device": "SN00000042"}],
            {
                "redact": ["owner.email", "readings.gps"],
                "watches": [
                    {"device": "SN00000042", "until": _rfc3339(soon)},
                    {"device": "SN00000044", "until": _rfc3339(gone)},
                ],
            },
        )

    def wait_watching(self, h, device):
        deadline = time.monotonic() + 5
        while not h.watching(device):
            self.assertLess(time.monotonic(), deadline, "the capture list never arrived")
            time.sleep(0.02)

    def test_payload_of_a_watched_device(self):
        os.environ["HOPWAKE_TOKEN"] = "hw_test_token"
        c = self.watched_collector()
        payload = '{"device_id":"SN00000042","owner":{"email":"ops@example.org","site":"north"},' \
                  '"readings":[{"gps":"52.5,13.4","w":1200},{"gps":"52.6,13.5","w":800}],"power_w":2000}'
        calls = []

        def build():
            calls.append(1)
            return payload.encode()

        with Hook(tenant="t", hop="h", endpoint=c.url, aliases=c.url, time_precision="1s") as h:
            self.wait_watching(h, "SN00000042")
            self.assertFalse(h.watching("SN00000043"))  # not on the list
            self.assertFalse(h.watching("SN00000044"))  # its watch is over
            h.mark_time(STORE, "SN00000042", TYPE, AT, payload=payload)
            h.mark(STORE, "SN00000042", 1, payload=build)
            h.mark_time(STORE, "SN00000043", TYPE, AT, payload=build)  # not watched: never built
            h.mark_time_teach(STORE, "SN00000042", "assetId", "100042", TYPE, AT, payload=bytearray(b"[1,2]"))
            h.mark_boot(STORE, "SN00000042", "3", 1, payload="{\"a\":")
            self.assertEqual(len(calls), 1)
        spans = c.spans()
        self.assertEqual(len(spans), 5)
        want = json.loads(payload)
        want["owner"]["email"] = REDACTED
        for r in want["readings"]:
            r["gps"] = REDACTED
        by_time, by_seq, other, not_object, not_json = spans
        self.assertEqual(json.loads(by_time["attrs"]["hopwake.payload"]), want)
        self.assertEqual(json.loads(by_seq["attrs"]["hopwake.payload"]), want)
        for s in (other, not_object, not_json):
            self.assertNotIn("hopwake.payload", s["attrs"])
        capture = [a for p, a in c.gets if p == "/api/capture"]
        self.assertTrue(capture)
        self.assertEqual(set(capture), {"Bearer hw_test_token"})

    def test_payload_of_an_alias_mark_goes_with_the_device(self):
        c = self.watched_collector()
        with Hook(tenant="t", hop="h", endpoint=c.url, aliases=c.url) as h:
            self.wait_watching(h, "SN00000042")
            deadline = time.monotonic() + 5
            while not h.mark_time_alias(SERVE, "assetId", "100042", TYPE, AT, payload=lambda: '{"owner":{"email":"x"}}'):
                self.assertLess(time.monotonic(), deadline, "the alias list never arrived")
                time.sleep(0.02)
        (s,) = c.spans()
        self.assertEqual(s["attrs"]["hopwake.device.id"], "SN00000042")
        self.assertEqual(json.loads(s["attrs"]["hopwake.payload"]), {"owner": {"email": REDACTED}})

    def test_payload_function_that_raises(self):
        c = self.watched_collector()

        def broken():
            raise RuntimeError("no row")

        with Hook(tenant="t", hop="h", endpoint=c.url, aliases=c.url) as h:
            self.wait_watching(h, "SN00000042")
            with self.assertLogs("hopwake_hook", "WARNING"):
                h.mark(STORE, "SN00000042", 1, payload=broken)
            h.mark(STORE, "SN00000042", 2, payload=lambda: None)
            self.assertEqual(h.accepted, 2)
        for s in c.spans():
            self.assertNotIn("hopwake.payload", s["attrs"])

    def test_no_payload_without_the_list(self):
        calls = []
        c = self.collector()  # serves no capture list
        for aliases in (None, c.url):
            with self.subTest(aliases=aliases):
                h = Hook(tenant="t", hop="h", endpoint=c.url, aliases=aliases)
                self.assertFalse(h.watching("SN00000042"))
                h.mark(STORE, "SN00000042", 1, payload=lambda: calls.append(1) or "{}")
                self.assertTrue(h.close())
        self.assertEqual(calls, [])
        for s in c.spans():
            self.assertNotIn("hopwake.payload", s["attrs"])

    def test_capture_list_follows_and_failed_fetch_keeps_the_copy(self):
        c = self.watched_collector()
        h = Hook(tenant="t", hop="h", endpoint=c.url, aliases=c.url)
        self.addCleanup(h.close)
        self.assertTrue(h._capture.fetch())
        self.assertTrue(h.watching("SN00000042"))
        c.capture = {"redact": [], "watches": []}
        self.assertTrue(h._capture.fetch())
        self.assertFalse(h.watching("SN00000042"))
        c.capture = {"redact": ["a"], "watches": [{"device": "SN00000042", "until": "2999-01-01T00:00:00Z"}]}
        self.assertTrue(h._capture.fetch())
        self.assertTrue(h.watching("SN00000042"))
        for broken in ({"watches": []}, {"redact": ["a"], "watches": [{"device": "d", "until": "soon"}]}, [1]):
            c.capture = broken
            self.assertFalse(h._capture.fetch())
        c.close()
        self.assertFalse(h._capture.fetch())
        self.assertTrue(h.watching("SN00000042"))
        self.assertEqual(h._capture.redact, ["a"])

    def test_watch_ends_at_until(self):
        c = self.collector(capture={"redact": [], "watches": [{"device": "d", "until": "2026-11-20T15:00:00.5+01:00"}]})
        h = Hook(tenant="t", hop="h", endpoint=c.url, aliases=c.url)
        self.addCleanup(h.close)
        self.assertTrue(h._capture.fetch())
        until = 1795183200_500_000_000  # 14:00:00.5Z
        self.assertTrue(h._capture.watching("d", until - 1))
        self.assertFalse(h._capture.watching("d", until))

    def test_exports(self):
        self.assertEqual((hopwake_hook.STORE, hopwake_hook.SERVE), ("store", "serve"))
        self.assertEqual(hopwake_hook.__version__, "0.1.0")


def _rfc3339(unix_seconds):
    return dt.datetime.fromtimestamp(int(unix_seconds), dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class KafkaHeaders(unittest.TestCase):
    def test_header(self):
        hs = [("seq", b"1683"), ("device", b"dev-00042"), ("seq", b"9"), ("empty", None)]
        self.assertEqual(header(hs, "seq"), "1683")
        self.assertEqual(header(hs, "device"), "dev-00042")
        self.assertEqual(header(hs, "empty"), "")
        self.assertEqual(header(hs, "missing"), "")
        self.assertIsNone(header(hs, "missing", None))
        self.assertEqual(header(None, "seq"), "")
        self.assertEqual(header({"seq": b"5"}, "seq"), "5")
        self.assertEqual(header([(b"seq", "6")], "seq"), "6")

class WindowFormatTest(unittest.TestCase):
    def test_times_as_go_writes_them(self):
        from hopwake_hook.hook import _rfc3339
        self.assertEqual(_rfc3339(1_794_960_000_000_000_000), "2026-11-18T00:00:00Z")
        self.assertEqual(_rfc3339(1_794_960_000_250_000_000), "2026-11-18T00:00:00.25Z")

    def test_output_cut_without_splitting_a_character(self):
        from hopwake_hook.hook import _cut
        self.assertEqual(_cut("a" * 2047 + "é", 2048), "a" * 2047)
        self.assertEqual(_cut("short", 2048), "short")

if __name__ == "__main__":
    unittest.main()

