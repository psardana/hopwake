"""The hook: marks readings at one hop and sends them to Hopwake."""

import datetime as _dt
import json
import logging
import os
import math
import queue
import re
import threading
import time
import urllib.request
from typing import Callable, Dict, List, Optional, Union

from .journey import Time, format_alias, format_time, journey_id, parse_duration, time_journey_id, unix_nanos

STORE = "store"  # the service kept the reading
SERVE = "serve"  # it handed the reading to someone
RECEIVE = "receive"  # it took the reading in, such as an ingest service accepting a device's request
ROUTE = "route"  # it passed the reading on, and where it went acknowledged it
DROP = "drop"  # it refused or lost the reading; say why with reason=
_OPS = (STORE, SERVE, RECEIVE, ROUTE, DROP)

_log = logging.getLogger("hopwake_hook")

QUEUE_SIZE = 65_536
SERVED_LIMIT = 100_000
SEND_TIMEOUT = 3.0
SEND_EVERY = 1.0
ALIASES_EVERY = 5.0
_BATCH = 1_000
_MAX_SEQ = (1 << 64) - 1
MAX_OUTPUT = 2048  # a window's output is cut at this many bytes, as in every hook
CAPTURE_EVERY = 5.0
MAX_PAYLOAD = 16_384  # a prepared payload larger than this, in UTF-8, is not sent
REDACTED = "\u2039redacted\u203a"  # what a redacted field's value becomes

# A payload: JSON text, or a function returning it, called only for watched devices.
Payload = Union[str, bytes, bytearray, memoryview, Callable[[], Union[str, bytes, None]], None]


def _opener():
    # Proxies from the environment only, as Go does.
    return urllib.request.build_opener(urllib.request.ProxyHandler(urllib.request.getproxies_environment()))


def _precision_ns(p) -> int:
    if p is None or p == "":
        return 0
    if isinstance(p, _dt.timedelta):
        return (p.days * 86_400 + p.seconds) * 1_000_000_000 + p.microseconds * 1_000
    if isinstance(p, str):
        return parse_duration(p)
    if isinstance(p, int) and not isinstance(p, bool):
        return p
    raise TypeError("time_precision is a duration string, a timedelta or nanoseconds")


def _headers(h: Dict[str, str]) -> Dict[str, str]:
    """Adds the hook's token (HOPWAKE_TOKEN), when set: the writer and tap roles for its project."""
    token = os.environ.get("HOPWAKE_TOKEN")
    if token:
        h["Authorization"] = "Bearer " + token
    return h


class _Aliases:
    """A copy of the alias list, refreshed from {base}/api/aliases."""

    def __init__(self, base: str, opener, stop: threading.Event):
        self.url = base.rstrip("/") + "/api/aliases"
        self._opener = opener
        self._stop = stop
        self._pairs: Dict[str, str] = {}
        t = threading.Thread(target=self._follow, name="hopwake-aliases", daemon=True)
        t.start()

    def device(self, kind: str, value: str) -> Optional[str]:
        return self._pairs.get(format_alias(kind, value))

    def _follow(self):
        while not self._stop.is_set():
            self.fetch()
            self._stop.wait(ALIASES_EVERY)

    def fetch(self) -> bool:
        try:
            req = urllib.request.Request(self.url, headers=_headers({}))
            with self._opener.open(req, timeout=SEND_TIMEOUT) as resp:
                if resp.status != 200:
                    return False
                data = json.load(resp)
            pairs = {}
            for p in data:
                kind, value, device = p["kind"], p["value"], p["device"]
                if isinstance(kind, str) and isinstance(value, str) and isinstance(device, str):
                    pairs[format_alias(kind, value)] = device
        except Exception:
            return False  # a failed fetch keeps the copy we have
        self._pairs = pairs
        return True


class _Capture:
    """A copy of the capture list, refreshed from {base}/api/capture: the
    project's redact list and the devices watched now. Until the first list
    arrives nothing is watched."""

    def __init__(self, base: str, opener, stop: threading.Event):
        self.url = base.rstrip("/") + "/api/capture"
        self._opener = opener
        self._stop = stop
        self._known = False
        self._redact: List[str] = []
        self._until: Dict[str, int] = {}
        t = threading.Thread(target=self._follow, name="hopwake-capture", daemon=True)
        t.start()

    def watching(self, device: str, now_ns: Optional[int] = None) -> bool:
        if not self._known:
            return False
        until = self._until.get(device)
        if until is None:
            return False
        return (time.time_ns() if now_ns is None else now_ns) < until

    @property
    def redact(self) -> List[str]:
        return self._redact

    def _follow(self):
        while not self._stop.is_set():
            self.fetch()
            self._stop.wait(CAPTURE_EVERY)

    def fetch(self) -> bool:
        try:
            req = urllib.request.Request(self.url, headers=_headers({}))
            with self._opener.open(req, timeout=SEND_TIMEOUT) as resp:
                if resp.status != 200:
                    return False
                data = json.load(resp)
            redact = data["redact"]
            if not isinstance(redact, list) or not all(isinstance(r, str) for r in redact):
                return False
            until = {}
            for w in data.get("watches") or []:
                device, at = w["device"], _parse_rfc3339(w["until"])
                if not isinstance(device, str) or at is None:
                    return False
                until[device] = at
        except Exception:
            return False  # a failed fetch keeps the copy we have
        # One assignment each; a reader sees the old list or the new one.
        self._redact, self._until, self._known = list(redact), until, True
        return True


class Hook:
    """Marks readings at one hop.

    Marks return at once; a background thread sends them in batches. When
    Hopwake cannot be reached they are dropped quietly.
    """

    def __init__(
        self,
        tenant: Optional[str] = None,
        hop: Optional[str] = None,
        endpoint: Optional[str] = None,
        service: Optional[str] = None,
        time_precision: Union[str, int, _dt.timedelta, None] = None,
        aliases: Optional[str] = None,
        *,
        queue_size: int = QUEUE_SIZE,
    ):
        tenant = tenant or os.environ.get("HOPWAKE_TENANT", "")
        if not tenant or not hop:
            raise ValueError("hopwake hook: tenant and hop are required")
        self.tenant = tenant
        self.hop = hop
        self.endpoint = (endpoint or os.environ.get("HOPWAKE_OTLP_ENDPOINT") or "http://localhost:4318").rstrip("/")
        self.service = service or hop
        if time_precision is None:
            try:
                self.time_precision_ns = parse_duration(os.environ.get("HOPWAKE_TIME_PRECISION", ""))
            except ValueError:
                self.time_precision_ns = 0
        else:
            self.time_precision_ns = _precision_ns(time_precision)
        self.aliases_url = aliases or os.environ.get("HOPWAKE_API") or None

        self._opener = _opener()
        self._queue: "queue.Queue[dict]" = queue.Queue(maxsize=queue_size)
        self._accepted = 0
        self._dropped = 0
        self._count_lock = threading.Lock()
        self._served = set()
        self._served_lock = threading.Lock()
        self._closed = False
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._waiters: List[threading.Event] = []
        self._waiters_lock = threading.Lock()
        self._aliases = _Aliases(self.aliases_url, self._opener, self._stop) if self.aliases_url else None
        self._capture = _Capture(self.aliases_url, self._opener, self._stop) if self.aliases_url else None
        self._sender = threading.Thread(target=self._run, name="hopwake-hook", daemon=True)
        self._sender.start()

    # -- marks

    def mark(self, op: str, device: str, seq: int, *, payload: Payload = None, reason: str = "") -> None:
        """Marks a reading known by its sequence number. reason says why a
        DROP mark dropped the reading; marks of other ops ignore it."""
        self.mark_boot(op, device, "", seq, payload=payload, reason=reason)

    def mark_boot(self, op: str, device: str, boot: str, seq: int, *, payload: Payload = None, reason: str = "") -> None:
        """mark for sources with a boot counter."""
        try:
            seq = int(seq)
            if seq < 0 or seq > _MAX_SEQ:
                raise ValueError("seq out of range")
            id_ = journey_id(self.tenant, device, seq, boot or "")
        except Exception as e:
            _log.warning("hopwake hook: mark dropped: %s", e)
            return
        self._record(op, id_, device, seq, "", "", payload, reason)

    def mark_time(
        self, op: str, device: str, message_type: str, at: Time, *, payload: Payload = None, reason: str = ""
    ) -> None:
        """Marks a reading known by device, message type and its own time."""
        self._mark_time(op, device, "", message_type, at, payload, reason)

    def mark_time_teach(
        self,
        op: str,
        device: str,
        alias_kind: str,
        alias_value: str,
        message_type: str,
        at: Time,
        *,
        payload: Payload = None,
        reason: str = "",
    ) -> None:
        """mark_time at a hop that knows both the device and an alias of it."""
        self._mark_time(op, device, format_alias(alias_kind, alias_value), message_type, at, payload, reason)

    def mark_time_alias(
        self,
        op: str,
        alias_kind: str,
        alias_value: str,
        message_type: str,
        at: Time,
        *,
        payload: Payload = None,
        reason: str = "",
    ) -> bool:
        """mark_time for a hop that knows the device only by an alias. Returns
        False, and sends nothing, when the alias is not known (yet). A payload
        goes with the device the alias names."""
        if self._aliases is None:
            return False
        device = self._aliases.device(alias_kind, alias_value)
        if device is None:
            return False
        return self._mark_time(op, device, format_alias(alias_kind, alias_value), message_type, at, payload, reason)

    def _mark_time(self, op, device, alias, message_type, at, payload=None, reason="") -> bool:
        try:
            message_type = message_type or ""
            t = format_time(unix_nanos(at), self.time_precision_ns)
            id_ = time_journey_id(self.tenant, device, message_type, t)
        except Exception as e:
            _log.warning("hopwake hook: mark dropped: %s", e)
            return False
        self._record(op, id_, device, 0, message_type, alias, payload, reason)
        return True

    # -- payload samples

    def watching(self, device: str) -> bool:
        """Whether a mark for the device would carry its payload now: the
        device is on the capture list from HOPWAKE_API. For services that
        would rather not build a payload otherwise."""
        return self._capture is not None and self._capture.watching(device)

    def _sample(self, device: str, payload: Payload) -> Optional[str]:
        """The prepared payload to send with a mark of the device, if any. A
        payload given as a function is called only for a watched device."""
        if payload is None or not self.watching(device):
            return None
        try:
            if callable(payload):
                payload = payload()
                if payload is None:
                    return None
            return prepare_payload(payload, self._capture.redact)
        except Exception as e:
            _log.warning("hopwake hook: payload dropped: %s", e)
            return None

    def _first_serve(self, op: str, id_: str) -> bool:
        if op != SERVE:
            return True
        with self._served_lock:
            if id_ in self._served:
                return False
            if len(self._served) >= SERVED_LIMIT:
                self._served = set()
            self._served.add(id_)
            return True

    def _record(self, op, id_, device, seq, message_type, alias, payload: Payload = None, reason: str = "") -> None:
        if op not in _OPS:
            _log.warning("hopwake hook: mark dropped: op %r is not one of %s", op, ", ".join(_OPS))
            return
        if self._closed or not self._first_serve(op, id_):
            return
        now = str(time.time_ns())
        attrs = [
            _s("hopwake.schema", "hop/v1"),
            _s("hopwake.tenant", self.tenant),
            _s("hopwake.device.id", device),
            # OTLP integers are signed 64-bit; the largest sequence numbers wrap, as in Go.
            {"key": "hopwake.seq", "value": {"intValue": str(seq if seq < 1 << 63 else seq - (1 << 64))}},
            _s("hopwake.journey.id", id_),
            _s("hopwake.hop", self.hop),
            _s("hopwake.op", op),
            _s("hopwake.correlation", "derived"),
            _s("messaging.system", "hook"),
        ]
        if message_type:
            attrs.append(_s("hopwake.message.type", message_type))
        if alias:
            attrs.append(_s("hopwake.device.alias", alias))
        if op == DROP and reason:
            attrs.append(_s("hopwake.reason", str(reason)))
        sample = self._sample(device, payload)
        if sample is not None:
            attrs.append(_s("hopwake.payload", sample))
        span = {
            "traceId": id_,
            "spanId": _span_id(),
            "name": "hop " + self.hop,
            "kind": 5,  # consumer
            "startTimeUnixNano": now,
            "endTimeUnixNano": now,
            "attributes": attrs,
        }
        try:
            self._queue.put_nowait(span)
        except queue.Full:
            with self._count_lock:
                self._dropped += 1
            return
        with self._count_lock:
            self._accepted += 1

    def mark_window(
        self,
        op: str,
        key: str,
        start: Time,
        end: Time,
        input_hop: str = "",
        inputs: int = 0,
        devices: Optional[List[str]] = None,
        output: str = "",
    ) -> None:
        """Says the job produced one aggregated output (an hourly or daily
        total, a median per site) and what went in. Devices may be named by
        an alias the job knows them by ("assetId:100046"). Mark a window
        again when late readings change it: the newest mark counts."""
        if self._closed:
            return
        devices = list(devices or [])
        now = str(time.time_ns())
        attrs = [
            _s("hopwake.schema", "window/v1"),
            _s("hopwake.tenant", self.tenant),
            _s("hopwake.hop", self.hop),
            _s("hopwake.op", "aggregate"),
            _s("hopwake.window.op", op or ""),
            _s("hopwake.window.key", key),
            _s("hopwake.window.start", _rfc3339(unix_nanos(start))),
            _s("hopwake.window.end", _rfc3339(unix_nanos(end))),
            _s("hopwake.window.input_hop", input_hop or ""),
            {"key": "hopwake.window.inputs", "value": {"intValue": str(int(inputs))}},
            {"key": "hopwake.window.device_count", "value": {"intValue": str(len(devices))}},
            _s("hopwake.window.devices", ",".join(devices)),
            _s("hopwake.window.device_digest", ""),
            _s("hopwake.window.output", _cut(output or "", MAX_OUTPUT)),
        ]
        span = {
            "traceId": _trace_id(),
            "spanId": _span_id(),
            "name": "window " + self.hop,
            "kind": 5,  # consumer
            "startTimeUnixNano": now,
            "endTimeUnixNano": now,
            "attributes": attrs,
        }
        try:
            self._queue.put_nowait(span)
        except queue.Full:
            with self._count_lock:
                self._dropped += 1
            return
        with self._count_lock:
            self._accepted += 1

    # -- state

    @property
    def accepted(self) -> int:
        """Marks taken into the queue so far."""
        return self._accepted

    @property
    def dropped(self) -> int:
        """Marks dropped because the queue was full."""
        return self._dropped

    @property
    def queued(self) -> int:
        """Marks waiting to be sent."""
        return self._queue.qsize()

    # -- sending

    def flush(self, timeout: float = 5.0) -> bool:
        """Sends what is queued, waiting at most timeout seconds. Returns
        False when that was not enough."""
        if not self._sender.is_alive():
            return self._queue.empty()
        done = threading.Event()
        with self._waiters_lock:
            self._waiters.append(done)
        self._wake.set()
        return done.wait(timeout)

    def close(self, timeout: float = 5.0) -> bool:
        """Sends what is queued and stops the hook; later marks are dropped."""
        if self._closed:
            return self._queue.empty()
        self._closed = True
        ok = self.flush(timeout)
        self._stop.set()
        self._wake.set()
        return ok

    def __enter__(self) -> "Hook":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def _run(self) -> None:
        while True:
            self._wake.wait(SEND_EVERY)
            self._wake.clear()
            with self._waiters_lock:
                waiters, self._waiters = self._waiters, []
            self._send_queued()
            for w in waiters:
                w.set()
            if self._stop.is_set():
                return

    def _send_queued(self) -> None:
        while True:
            batch = []
            while len(batch) < _BATCH:
                try:
                    batch.append(self._queue.get_nowait())
                except queue.Empty:
                    break
            if not batch:
                return
            self._send(batch)

    def _send(self, spans: List[dict]) -> None:
        body = {
            "resourceSpans": [
                {
                    "resource": {"attributes": [_s("service.name", self.service)]},
                    "scopeSpans": [{"scope": {"name": "hopwake/hook"}, "spans": spans}],
                }
            ]
        }
        req = urllib.request.Request(
            self.endpoint + "/v1/traces",
            data=json.dumps(body, separators=(",", ":")).encode("utf-8"),
            headers=_headers({"Content-Type": "application/json"}),
            method="POST",
        )
        try:
            with self._opener.open(req, timeout=SEND_TIMEOUT) as resp:
                resp.read()
        except Exception:
            pass  # Hopwake is not reachable: these marks are lost, the service carries on


def _s(key: str, value: str) -> dict:
    return {"key": key, "value": {"stringValue": value}}


def _span_id() -> str:
    while True:
        b = os.urandom(8)
        if any(b):
            return b.hex()


def _trace_id() -> str:
    while True:
        b = os.urandom(16)
        if any(b):
            return b.hex()


def _rfc3339(nanos: int) -> str:
    """RFC 3339 in UTC with the fraction trimmed, as Go writes it."""
    secs, frac = divmod(nanos, 1_000_000_000)
    out = _dt.datetime.fromtimestamp(secs, _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    if frac:
        out += "." + ("%09d" % frac).rstrip("0")
    return out + "Z"


def _cut(s: str, limit: int) -> str:
    """The first limit bytes of s in UTF-8, never splitting a character."""
    b = s.encode("utf-8")
    if len(b) <= limit:
        return s
    return b[:limit].decode("utf-8", errors="ignore")


def _no_constant(name: str):
    raise ValueError("%s is not JSON" % name)


def _finite(text: str) -> float:
    f = float(text)
    if math.isinf(f):
        raise ValueError("number out of range")
    return f


def prepare_payload(payload: Union[str, bytes, bytearray, memoryview], redact: List[str]) -> Optional[str]:
    """A payload as a hook sends it (docs/hooks.md, "Payload samples"): a JSON
    object with each redact path's value replaced by REDACTED, as compact
    JSON. None when it is not a JSON object or is larger than MAX_PAYLOAD
    bytes once redacted."""
    try:
        if isinstance(payload, memoryview):
            payload = bytes(payload)
        doc = json.loads(payload, parse_constant=_no_constant, parse_float=_finite)
    except Exception:
        return None
    if not isinstance(doc, dict):
        return None
    for path in redact:
        _redact_path(doc, path.split("."))
    try:
        out = json.dumps(doc, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        if len(out.encode("utf-8")) > MAX_PAYLOAD:
            return None
    except Exception:
        return None
    return out


def _redact_path(obj: dict, parts: List[str]) -> None:
    if parts[0] not in obj:
        return
    if len(parts) == 1:
        obj[parts[0]] = REDACTED
        return
    v = obj[parts[0]]
    if isinstance(v, dict):
        _redact_path(v, parts[1:])
    elif isinstance(v, list):
        for e in v:
            if isinstance(e, dict):
                _redact_path(e, parts[1:])


_RFC3339 = re.compile(
    r"([0-9]{4})-([0-9]{2})-([0-9]{2})[Tt]([0-9]{2}):([0-9]{2}):([0-9]{2})(?:\.([0-9]{1,9}))?([Zz]|[+-][0-9]{2}:[0-9]{2})",
    re.ASCII,
)


def _parse_rfc3339(s) -> Optional[int]:
    """RFC 3339 text as Unix nanoseconds, or None."""
    if not isinstance(s, str):
        return None
    m = _RFC3339.fullmatch(s)
    if not m:
        return None
    try:
        y, mo, d, h, mi, sec = (int(m.group(i)) for i in range(1, 7))
        secs = int(_dt.datetime(y, mo, d, h, mi, sec, tzinfo=_dt.timezone.utc).timestamp())
    except ValueError:
        return None
    tz = m.group(8)
    if tz not in ("Z", "z"):
        oh, om = int(tz[1:3]), int(tz[4:6])
        if oh > 23 or om > 59:
            return None
        secs -= (oh * 3600 + om * 60) * (-1 if tz[0] == "-" else 1)
    return secs * 1_000_000_000 + int((m.group(7) or "").ljust(9, "0"))
