"""Runs the hook conformance script (docs/hooks.md) with the Python hook.
Run it under hookcheck:

    go run ./cmd/hookcheck -service conformance-python -- python3 pkg/hook/python/conformance.py
"""

import datetime as dt
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from hopwake_hook import DROP, RECEIVE, ROUTE, SERVE, STORE, Hook  # noqa: E402


def fail(msg: str) -> None:
    print("conformance: " + msg, file=sys.stderr)
    sys.exit(1)


def main() -> None:
    try:
        h = Hook(tenant=os.environ.get("HOPWAKE_TENANT"), hop=os.environ.get("HOPWAKE_HOP"), service="conformance-python")
    except ValueError as e:
        fail(str(e))
    at = dt.datetime(2026, 11, 18, 10, 0, 0, 750000, tzinfo=dt.timezone.utc)
    typ = "telemetry.measurements.Measurement"
    h.mark(STORE, "dev-00042", 1683)
    h.mark_boot(STORE, "dev-00042", "7", 12)
    h.mark(SERVE, "dev-00042", 1683)
    h.mark(SERVE, "dev-00042", 1683)  # the same reading served again: not sent
    h.mark_time(STORE, "SN00000042", typ, at)
    h.mark_time_teach(STORE, "SN00000042", "assetId", "100042", typ, at)
    if h.accepted != 5:
        fail("%d marks queued after step 6, want 5" % h.accepted)
    # The alias list arrives shortly after the hook starts.
    deadline = time.monotonic() + 15
    while not h.mark_time_alias(SERVE, "assetId", "100042", typ, at):
        if time.monotonic() > deadline:
            fail("the alias assetId:100042 was never known")
        time.sleep(0.1)
    before = h.accepted
    if h.mark_time_alias(SERVE, "assetId", "999999", typ, at):
        fail("the unknown alias assetId:999999 was resolved")
    if h.accepted != before:
        fail("the unknown alias assetId:999999 queued a mark")
    # Payload samples: the capture list watches SN00000042 only.
    deadline = time.monotonic() + 15
    while not h.watching("SN00000042"):
        if time.monotonic() > deadline:
            fail("SN00000042 was never watched")
        time.sleep(0.1)
    if h.watching("SN00000043"):
        fail("SN00000043 is watched")
    sample_at = dt.datetime(2026, 11, 18, 10, 0, 1, 250000, tzinfo=dt.timezone.utc)
    payload = ('{"device_id":"SN00000042","owner":{"email":"ops@example.org","site":"north"},'
               '"readings":[{"gps":"52.5,13.4","w":1200},{"gps":"52.6,13.5","w":800}],"power_w":2000}')
    built = []

    def build():
        built.append(1)
        return payload

    h.mark_time(STORE, "SN00000042", typ, sample_at, payload=payload)
    h.mark_time(STORE, "SN00000043", typ, sample_at, payload=build)
    if built:
        fail("the payload of SN00000043, not watched, was built")
    # A reason goes only with a drop mark.
    h.mark(RECEIVE, "dev-00042", 1684, reason="not sent")
    h.mark(DROP, "dev-00042", 1685, reason="humidity_percent 140 is outside 0 to 100")
    h.mark(ROUTE, "dev-00042", 1686)
    day = dt.datetime(2026, 11, 18, tzinfo=dt.timezone.utc)
    h.mark_window("delta", "100042", day, day + dt.timedelta(days=1), input_hop="hook:series.stored",
                  inputs=276, devices=["assetId:100042"], output='{"total_kwh":4.2}')
    if not h.close():
        fail("close did not send everything in time")
    if h.dropped:
        fail("%d marks dropped" % h.dropped)


if __name__ == "__main__":
    main()
