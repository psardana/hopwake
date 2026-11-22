"""Consumes Protobuf records from Kafka and writes one row per record into the
series table, keyed by the record's key field and its time, then marks each
stored row through the Hopwake hook (hop hook:series.stored) when
HOPWAKE_OTLP_ENDPOINT is set. With -alias-kind the mark is made under that
alias and Hopwake resolves it. While Hopwake watches a device, its marks
carry the stored row as a payload sample.

Faults, set by environment: FAULT_SKIP_KEYS (comma-separated key values) are
not written from FAULT_AFTER on, the way a consumer bug loses rows.
"""

import argparse
import os
import signal
import sys
import time
from pathlib import Path

from .decode import Decoder, compare, load_manifest, proto_sums
from .records import BAD, ROW, SKIPPED, Marker, Reader, SkipFault

SERVICE = "series-ingest"

SCHEMA = """CREATE TABLE IF NOT EXISTS series (
	key text NOT NULL,
	message_type text NOT NULL,
	time timestamptz NOT NULL,
	data jsonb NOT NULL,
	stored_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (key, message_type, time)
)"""

INSERT = "INSERT INTO series (key, message_type, time, data) VALUES (%s, %s, %s, %s::jsonb) ON CONFLICT DO NOTHING"

POLL_MAX = 2000
REPORT_EVERY = 10.0

_DEFAULT_DESCRIPTORS = str(Path(__file__).resolve().parent.parent / "protos.desc")


def log(fmt, *args):
    sys.stderr.write(time.strftime("%Y/%m/%d %H:%M:%S ") + (fmt % args if args else fmt) + "\n")
    sys.stderr.flush()


def fatal(fmt, *args):
    log(fmt, *args)
    sys.exit(1)


def env(key, fallback):
    return os.environ.get(key) or fallback


def parse_args(argv=None):
    p = argparse.ArgumentParser(prog="series-ingest", allow_abbrev=False, description=__doc__.split("\n\n")[0])

    def opt(name, default, help):
        p.add_argument("-" + name, "--" + name, dest=name.replace("-", "_"), default=default, help=help)

    opt("kafka", env("WRITER_KAFKA", "localhost:9092"), "Kafka bootstrap servers")
    opt("topics", env("WRITER_TOPICS", "records.in"), "comma-separated topics to consume")
    opt("group", env("WRITER_GROUP", "serieswriter"), "consumer group")
    opt("db", env("WRITER_DB", "postgres://localhost:5432/series"), "Postgres connection string")
    opt("protos", env("WRITER_PROTOS", "protos"), "directory of .proto files")
    opt("descriptors", env("WRITER_DESCRIPTORS", _DEFAULT_DESCRIPTORS), "descriptor set compiled from -protos at build time")
    opt("type", "", "the records' Protobuf type; empty reads it from -type-header")
    opt("type-header", "MessageType", "Kafka header holding the message type")
    opt("key-field", "", "field holding the row key; empty uses the Kafka record key")
    opt("time-fields", "measured_at,timestamp,time", "fields holding a record's time, tried in order")
    opt("as-type", "", "message type the readings started as, for Hopwake marks")
    opt("alias-kind", "", "the row key is an alias of this kind (e.g. assetId), not the device")
    return p.parse_args(argv)


def load_decoder(args):
    if not proto_sums(args.protos):
        fatal("protodec: no .proto files under %s", args.protos)
    manifest_path = os.path.splitext(args.descriptors)[0] + ".json"
    try:
        manifest = load_manifest(manifest_path)
        dec = Decoder(args.descriptors, own_files=set(manifest["files"]) - set(manifest.get("skipped", {})))
    except Exception as e:
        fatal("protodec: %s", e)
    changed, added, removed = compare(manifest, args.protos)
    if changed or added or removed:
        log("the .proto files under %s differ from the ones built into the image (%d changed, %d added, %d removed); "
            "decoding with the built ones, rebuild the image to pick them up", args.protos, len(changed), len(added), len(removed))
    return dec


def connect(dsn):
    import psycopg

    last = None
    for _ in range(30):
        try:
            return psycopg.connect(dsn, autocommit=True)
        except psycopg.Error as e:
            last = e
            time.sleep(2)
    raise last


def new_hook():
    if not os.environ.get("HOPWAKE_OTLP_ENDPOINT"):
        return None
    from hopwake_hook import Hook

    try:
        return Hook(tenant=env("HOPWAKE_TENANT", "reference"), hop=env("HOPWAKE_HOP", "hook:series.stored"), service=SERVICE)
    except Exception as e:
        fatal("%s", e)


def write(conn, rows):
    with conn.transaction():
        with conn.cursor() as cur:
            cur.executemany(INSERT, [r.params() for r in rows])


def main(argv=None):
    args = parse_args(argv)
    dec = load_decoder(args)

    stopping = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stopping.append(True))

    try:
        conn = connect(args.db)
        conn.execute(SCHEMA)
    except Exception as e:
        fatal("%s", e)
    hook = new_hook()
    marker = Marker(hook, args.alias_kind)
    fault = SkipFault(os.environ.get("FAULT_SKIP_KEYS", ""), os.environ.get("FAULT_AFTER", ""))
    if fault.keys:
        log("%s", fault.describe())
    reader = Reader(dec, args.type, args.type_header, args.key_field, args.time_fields, fault)

    from confluent_kafka import Consumer, KafkaError, KafkaException

    consumer = Consumer({
        "bootstrap.servers": args.kafka,
        "group.id": args.group,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe(args.topics.split(","))
    log("writing %s to the series table", args.topics)

    written = skipped = bad = unmarked = 0
    report = time.monotonic()
    try:
        while not stopping:
            msgs = consumer.consume(num_messages=POLL_MAX, timeout=1.0)
            if stopping:
                break
            msgs = [m for m in msgs if m.error() is None]
            if not msgs:
                continue
            rows = []
            for m in msgs:
                kind, row = reader.read(m.key(), m.value(), m.headers())
                if kind == ROW:
                    rows.append(row)
                elif kind == SKIPPED:
                    skipped += 1
                elif kind == BAD:
                    bad += 1
            if rows:
                try:
                    if conn.closed or conn.broken:
                        conn = connect_once(args.db)
                    write(conn, rows)
                except Exception as e:
                    log("write: %s", str(e).strip())
                    time.sleep(2)
                    continue  # offsets stay uncommitted, so the batch is read again
                written += len(rows)
                for r in rows:
                    # The row goes with the mark only while Hopwake watches its device;
                    # r.payload is called only then.
                    if not marker.mark(r.key, args.as_type or r.message_type, r.at_ns, payload=r.payload):
                        unmarked += 1
            try:
                consumer.commit(asynchronous=False)
            except KafkaException as e:
                if e.args[0].code() != KafkaError._NO_OFFSET and not stopping:
                    log("commit: %s", e)
            if time.monotonic() - report >= REPORT_EVERY:
                log("%d rows written, %d undecodable, %d skipped by faults, %d not marked (alias not yet known)",
                    written, bad, skipped, unmarked)
                report = time.monotonic()
    finally:
        consumer.close()
        if hook is not None:
            hook.close()
        conn.close()


def connect_once(dsn):
    import psycopg

    return psycopg.connect(dsn, autocommit=True)


if __name__ == "__main__":
    main()
