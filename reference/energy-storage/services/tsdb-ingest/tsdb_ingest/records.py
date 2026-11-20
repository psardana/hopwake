"""Reads one Kafka record into a row, the way the Go stand-in does: key,
time, the skip fault, and the marks."""

import datetime as dt
import json
import re
import time
from typing import NamedTuple, Optional

from hopwake_hook import STORE, format_time, parse_duration

from .decode import DecodeError
from .gofmt import go_sprint

NS = 1_000_000_000
# Go's zero time.Time, 0001-01-01T00:00:00Z, in Unix nanoseconds.
ZERO_TIME_NS = -62135596800 * NS
_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)

_INT = re.compile(r"[+-]?[0-9]+", re.ASCII)
_RFC3339 = re.compile(
    r"([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})(?:[.,]([0-9]+))?(Z|[+-][0-9]{2}:[0-9]{2})",
    re.ASCII,
)


def lookup(doc, path):
    """journey.Lookup: a dotted path with optional [n] indexes. Returns
    (value, found)."""
    cur = doc
    for part in path.split("."):
        name, idx = part, -1
        i = part.find("[")
        if i >= 0 and part.endswith("]"):
            n = part[i + 1 : -1]
            if not _INT.fullmatch(n) or int(n) < 0:
                return None, False
            name, idx = part[:i], int(n)
        if name != "":
            if not isinstance(cur, dict) or name not in cur:
                return None, False
            cur = cur[name]
        if idx >= 0:
            if not isinstance(cur, list) or idx >= len(cur):
                return None, False
            cur = cur[idx]
    return cur, True


def _days_from_civil(y, m, d):
    if m <= 2:
        y -= 1
    era = y // 400
    yoe = y - era * 400
    doy = (153 * (m + (-3 if m > 2 else 9)) + 2) // 5 + d - 1
    doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    return era * 146097 + doe - 719468


def _days_in(y, m):
    if m == 2:
        return 29 if (y % 4 == 0 and y % 100 != 0) or y % 400 == 0 else 28
    return 30 if m in (4, 6, 9, 11) else 31


def parse_rfc3339(s) -> Optional[int]:
    """time.Parse(time.RFC3339Nano, s) as Unix nanoseconds, or None."""
    m = _RFC3339.fullmatch(s)
    if not m:
        return None
    y, mo, d, h, mi, sec = (int(m.group(i)) for i in range(1, 7))
    if not (1 <= mo <= 12 and 1 <= d <= _days_in(y, mo) and h < 24 and mi < 60 and sec < 60):
        return None
    frac = (m.group(7) or "")[:9].ljust(9, "0")
    offset = 0
    tz = m.group(8)
    if tz != "Z":
        oh, om = int(tz[1:3]), int(tz[4:6])
        if oh > 24 or om > 60:
            return None
        offset = (oh * 3600 + om * 60) * (-1 if tz[0] == "-" else 1)
    secs = _days_from_civil(y, mo, d) * 86400 + h * 3600 + mi * 60 + sec - offset
    return secs * NS + int(frac)


def parse_int64(s) -> Optional[int]:
    """strconv.ParseInt(s, 10, 64), or None."""
    if not _INT.fullmatch(s):
        return None
    n = int(s)
    return n if -(1 << 63) <= n < (1 << 63) else None


def time_of(doc, fields) -> Optional[int]:
    """The first of the comma-separated fields that holds a time, as Unix
    nanoseconds: RFC 3339 text, or seconds since 1970 (Protobuf 64-bit
    integers arrive as text). None for no time, or Go's zero time."""
    for f in fields.split(","):
        v, ok = lookup(doc, f.strip())
        if not ok:
            continue
        at = None
        if isinstance(v, str):
            at = parse_rfc3339(v)
            if at is None:
                n = parse_int64(v)
                if n is not None:
                    at = n * NS
        elif isinstance(v, (int, float)) and not isinstance(v, bool):
            at = int(v) * NS  # float64 to int64 truncates, as in Go
        if at is not None:
            return None if at == ZERO_TIME_NS else at
    return None


def to_datetime(at_ns):
    """Unix nanoseconds as an aware datetime, to the microsecond (as pgx
    sends it). Raises OverflowError outside the years 1 to 9999."""
    return _EPOCH + dt.timedelta(microseconds=at_ns // 1000)


def format_rfc3339(unix_seconds):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(unix_seconds))


class SkipFault:
    """FAULT_SKIP_KEYS / FAULT_AFTER: rows of these keys are not written from
    start + FAULT_AFTER on. A FAULT_AFTER that does not parse means at once."""

    def __init__(self, keys, after, clock=time.monotonic, wall=time.time):
        self.keys = {k.strip() for k in (keys or "").split(",") if k.strip()}
        try:
            delay = parse_duration(after or "") / NS
        except ValueError:
            delay = 0.0
        self._clock = clock
        self._from = clock() + delay
        self.from_wall = wall() + delay

    def skips(self, key):
        return key in self.keys and self._clock() >= self._from

    def describe(self):
        return '{"fault":"skip","keys":%d,"from":%s}' % (len(self.keys), json.dumps(format_rfc3339(self.from_wall)))


class Marker:
    """Marks stored rows once each. A row known only by an alias Hopwake does
    not know yet is not remembered, so it is tried again if it comes again."""

    LIMIT = 200_000

    def __init__(self, hook, alias_kind=""):
        self.hook = hook
        self.alias_kind = alias_kind
        self._seen = set()

    def _first(self, k):
        if len(self._seen) > self.LIMIT:
            self._seen = set()
        if k in self._seen:
            return False
        self._seen.add(k)
        return True

    def mark(self, key, message_type, at_ns, payload=None):
        """Returns False when the row could not be marked: its alias is not known.
        payload, JSON text or a function returning it, goes with the mark
        while Hopwake watches the device; the hook calls a function only then."""
        if self.hook is None:
            return True
        if not self.alias_kind:
            if self._first("%s|%s|%d" % (key, message_type, at_ns)):
                self.hook.mark_time(STORE, key, message_type, at_ns, payload=payload)
            return True
        k = "%s:%s|%s|%d" % (self.alias_kind, key, message_type, at_ns)
        if not self._first(k):
            return True
        if not self.hook.mark_time_alias(STORE, self.alias_kind, key, message_type, at_ns, payload=payload):
            self._seen.discard(k)
            return False
        return True


class Row(NamedTuple):
    key: str
    message_type: str
    at_ns: int
    data: str

    def params(self):
        return (self.key, self.message_type, to_datetime(self.at_ns), self.data)

    def payload(self):
        """The row as it is stored in the series table, as a JSON object with
        the table's column names: the payload sample for its mark. The time
        is what timestamptz keeps, to the microsecond."""
        return '{"key":%s,"message_type":%s,"time":%s,"data":%s}' % (
            json.dumps(self.key),
            json.dumps(self.message_type),
            json.dumps(format_time(self.at_ns, 1000)),
            self.data,
        )


ROW, BAD, SKIPPED = "row", "bad", "skipped"


class Reader:
    """Turns one Kafka record into a row, or says why not (BAD, SKIPPED)."""

    def __init__(self, decoder, fixed_type="", type_header="MessageType", key_field="", time_fields="", fault=None):
        self.decoder = decoder
        self.fixed_type = fixed_type
        self.type_header = type_header
        self.key_field = key_field
        self.time_fields = time_fields
        self.fault = fault

    def message_type(self, headers):
        if self.fixed_type:
            return self.fixed_type
        t = ""
        for k, v in headers or ():
            if k == self.type_header:  # the last one wins, as in the Go loop
                t = _text(v)
        return t

    def read(self, key, value, headers):
        msg_type = self.message_type(headers)
        try:
            doc, text = self.decoder.decode(msg_type, value or b"")
        except DecodeError:
            return BAD, None
        k = _text(key)
        if self.key_field:
            v, ok = lookup(doc, self.key_field)
            if not ok:
                return BAD, None
            k = go_sprint(v)
        at = time_of(doc, self.time_fields)
        if at is None or k == "":
            return BAD, None
        try:
            to_datetime(at)
        except OverflowError:
            return BAD, None
        if self.fault is not None and self.fault.skips(k):
            return SKIPPED, None
        return ROW, Row(k, msg_type, at, text)


def _text(b):
    if b is None:
        return ""
    if isinstance(b, str):
        return b
    return bytes(b).decode("utf-8", "surrogateescape")
