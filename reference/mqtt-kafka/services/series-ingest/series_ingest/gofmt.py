"""Text forms of decoded values, written the way the Go stand-in writes them:
fmt.Sprint for row keys, and protojson's number format for the stored JSON."""

import json
import math
from decimal import Decimal


def _digits(f):
    """Shortest round-trip digits of f, and where the decimal point goes."""
    _, digits, exp = Decimal(repr(abs(f))).as_tuple()
    digits = list(digits)
    while len(digits) > 1 and digits[-1] == 0:
        digits.pop()
        exp += 1
    return "".join(map(str, digits)), len(digits) + exp


def _fixed(ds, dp):
    if dp <= 0:
        return "0." + "0" * -dp + ds
    if dp >= len(ds):
        return ds + "0" * (dp - len(ds))
    return ds[:dp] + "." + ds[dp:]


def _exp(ds, dp, min_exp_digits=2):
    s = ds[0] + ("." + ds[1:] if len(ds) > 1 else "")
    e = dp - 1
    return s + "e" + ("-" if e < 0 else "+") + str(abs(e)).zfill(min_exp_digits)


def go_float(f):
    """fmt.Sprint of a float64: %g with the shortest digits."""
    if math.isnan(f):
        return "NaN"
    if math.isinf(f):
        return "+Inf" if f > 0 else "-Inf"
    sign = "-" if math.copysign(1, f) < 0 else ""
    if f == 0:
        return sign + "0"
    ds, dp = _digits(f)
    e = dp - 1
    return sign + (_exp(ds, dp) if e < -4 or e >= 6 else _fixed(ds, dp))


def go_sprint(v):
    """fmt.Sprint of a value json.Unmarshal would give for v."""
    if isinstance(v, str):
        return v
    if isinstance(v, bool):
        return "true" if v else "false"
    if v is None:
        return "<nil>"
    if isinstance(v, (int, float)):
        return go_float(float(v))  # JSON numbers are float64 in Go
    if isinstance(v, dict):
        return "map[" + " ".join("%s:%s" % (k, go_sprint(v[k])) for k in sorted(v)) + "]"
    if isinstance(v, list):
        return "[" + " ".join(go_sprint(x) for x in v) + "]"
    return str(v)


def json_float(f):
    """A float as protojson writes it (encoding/json style)."""
    sign = "-" if math.copysign(1, f) < 0 else ""
    if f == 0:
        return sign + "0"
    ds, dp = _digits(f)
    if abs(f) < 1e-6 or abs(f) >= 1e21:
        s = _exp(ds, dp)
        if s[-4:-1] == "e-0":  # e-07 -> e-7
            s = s[:-2] + s[-1]
        return sign + s
    return sign + _fixed(ds, dp)


def to_json(v):
    """Compact JSON of a MessageToDict result, numbers as protojson writes them."""
    if isinstance(v, str):
        return json.dumps(v, ensure_ascii=False)
    if isinstance(v, bool):
        return "true" if v else "false"
    if v is None:
        return "null"
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        return json_float(v)
    if isinstance(v, dict):
        return "{" + ",".join(json.dumps(str(k), ensure_ascii=False) + ":" + to_json(x) for k, x in v.items()) + "}"
    if isinstance(v, (list, tuple)):
        return "[" + ",".join(to_json(x) for x in v) + "]"
    raise TypeError("cannot write %r as JSON" % (v,))
