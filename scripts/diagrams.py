#!/usr/bin/env python3
"""Draws the docs' diagrams as SVG, light and dark, in one style:

  docs/guides/img/<scenario>-pipeline-{light,dark}.svg   one per guide
  docs/img/how-it-works-{light,dark}.svg                  the README's
  docs/img/architecture-{light,dark}.svg                  How it works (docs/architecture.md)

A guide's pipeline is drawn on a grid, left to right. A numbered badge on a
part is a hop of the guide's hop table, coloured by what sees it; a letter in
red marks where a planted fault happens, explained under the drawing.

    python3 scripts/diagrams.py
"""
from pathlib import Path
from html import escape

ROOT = Path(__file__).resolve().parent.parent

THEMES = {
    "light": dict(bg="#ffffff", band="#f6f8fa", bandline="#d0d7de", box="#ffffff", flow="#f6f8fa", line="#8c959f",
                  ink="#1f2328", quiet="#59636e", accent="#0d7a6f", accentfill="#e3f4f1", tap="#0d7a6f",
                  hook="#8250df", hookfill="#f3eefc", marks="#0969da", span="#6e7781", group="#b35900",
                  stop="#cf222e", stopfill="#fff1f0", held="#9a6700", heldfill="#fff8c5"),
    "dark": dict(bg="#0d1117", band="#161b22", bandline="#30363d", box="#0d1117", flow="#161b22", line="#6e7681",
                 ink="#e6edf3", quiet="#9198a1", accent="#3fb9a8", accentfill="#10302c", tap="#3fb9a8",
                 hook="#b392f0", hookfill="#2a2140", marks="#4493f8", span="#9198a1", group="#e3964a",
                 stop="#f85149", stopfill="#3a1717", held="#d29922", heldfill="#2e2512"),
}
FONT = "-apple-system, BlinkMacSystemFont, 'Segoe UI', 'Noto Sans', Helvetica, Arial, sans-serif"
SEEN = {  # badge kind -> legend words
    "tap": "the tap reads it",
    "hook": "a hook marks it",
    "marks": "the device or gateway marks it",
    "span": "the service's own span",
    "group": "the sink's consumer group commits it",
}

# A guide's pipeline: parts on a grid (column, row), what flows between them,
# the hops (number, kind) on each part, and the planted faults.
#   kind: flow (a broker, topic or stream), svc (a service), store, device, app
#   hops: [(number or "", seen-by)], optional: on demand (dashed)
#   edges: (from, to[, "hv"|"vh"]); default: same row or column straight, else down then across
GUIDES = {
    "plant": dict(
        cols=8, title="One reading crosses six hops; the tap reads every topic, the recorder and API mark the rest",
        parts={
            "sensor": (0, 0, "device", "Sensor", "MQTT 3.1.1, JSON", []),
            "broker": (1, 0, "flow", "Broker", "plant/+/+/telemetry", [(1, "tap")]),
            "bridge": (2, 0, "svc", "bridge", "Go", []),
            "raw": (3, 0, "flow", "Kafka", "telemetry.raw", [(2, "tap")]),
            "norm": (4, 0, "svc", "normaliser", "Python", [(3, "span")]),
            "normd": (5, 0, "flow", "Kafka", "telemetry.normalized", [(4, "tap")]),
            "agg": (6, 0, "svc", "aggregator", "Java", []),
            "minute": (7, 0, "flow", "Kafka", "site_minute", [("", "tap")]),
            "dlq": (4, 1, "flow", "dead letters", "telemetry.dlq", [("", "tap")]),
            "rec": (5, 1, "svc", "recorder", "Go", [(5, "hook")]),
            "pg": (5, 2, "store", "Postgres", "readings", []),
            "api": (4, 2, "app", "API", "TypeScript", [(6, "hook")], True),
        },
        edges=[("sensor", "broker"), ("broker", "bridge"), ("bridge", "raw"), ("raw", "norm"), ("norm", "normd"),
               ("normd", "agg"), ("agg", "minute"), ("norm", "dlq"), ("normd", "rec"), ("rec", "pg"), ("pg", "api")],
        faults={"bridge": ["A"], "norm": ["B", "C"], "sensor": ["D", "E"]},
        notes=[("A", "dev-00042: the bridge drops its readings"),
               ("B", "dev-00043: a renamed field, refused to the dead-letter topic"),
               ("C", "dev-00044: converted with the wrong constant; a confirmed mapping catches it"),
               ("D", "dev-00045: sends its pressure as text, against the declared schema"),
               ("E", "dev-00048, 49: in the fleet list, never started")],
    ),
    "mqtt-kafka": dict(
        cols=6, title="One reading crosses ten hops, from the device's own mark to two APIs",
        parts={
            "device": (0, 0, "device", "Device", "MQTT 5, Protobuf", [(1, "marks")]),
            "broker": (1, 0, "flow", "Broker", "fleet/+/telemetry", [(2, "tap")]),
            "bridge": (2, 0, "svc", "mqtt-kafka-bridge", "routes by type", []),
            "meas": (3, 0, "flow", "Kafka", "device.measurements", [(3, "tap")]),
            "svc": (4, 0, "svc", "measurements-service", "Java", [(4, "hook"), (5, "hook")]),
            "points": (5, 0, "flow", "Kafka", "series.points", [(6, "tap")]),
            "ingest": (5, 1, "svc", "series-ingest", "Python", [(7, "hook")]),
            "mapi": (4, 1, "app", "measurements-api", "Rust", [(8, "hook")], True),
            "dash": (3, 1, "app", "dashboard-api", ".NET", [(9, "hook")], True),
            "reports": (4, 2, "app", "reports-api", "Node", [(10, "hook")], True),
        },
        edges=[("device", "broker"), ("broker", "bridge"), ("bridge", "meas"), ("meas", "svc"), ("svc", "points"),
               ("points", "ingest"), ("ingest", "mapi"), ("mapi", "dash"), ("mapi", "reports")],
        faults={"device": ["A"], "bridge": ["B"], "meas": ["C"], "svc": ["D"], "ingest": ["E"]},
        notes=[("A", "SN00000036 silent; SN00000041 sends, never reaches the broker"),
               ("B", "SN00000042: the bridge drops its messages"),
               ("C", "SN00000043, 44: cannot be read (a field missing, an unknown type)"),
               ("D", "SN00000045: no asset ID in the registry"),
               ("E", "SN00000046: the time-series ingest skips it")],
    ),
    "registry": dict(
        cols=5, title="Records framed with a schema ID; the tap decodes them with the registry, read-only",
        parts={
            "devices": (0, 0, "device", "Devices", "dev-01 … dev-10", []),
            "avro": (1, 0, "flow", "Kafka", "readings.avro", [(1, "tap")]),
            "proto": (1, 1, "flow", "Kafka", "readings.proto", [("", "tap")]),
            "store": (2, 0, "svc", "store", "decodes, refuses", []),
            "stored": (3, 0, "flow", "Kafka", "readings.stored", [(2, "tap")]),
            "rejected": (3, 1, "flow", "Kafka", "readings.rejected", [("", "tap")]),
            "db": (2, 2, "store", "readings-db", "latest reading", []),
            "api": (3, 2, "app", "readings API", "Go", [(3, "hook")], True),
            "dash": (4, 2, "app", "dashboard", "Go", [(4, "hook")], True),
            "reg": (0, 2, "store", "Schema Registry", "the tap reads schemas", []),
        },
        edges=[("devices", "avro"), ("devices", "proto"), ("avro", "store"), ("proto", "store", "hvh"), ("store", "stored"),
               ("store", "rejected", "hvh"), ("store", "db"), ("db", "api"), ("api", "dash")],
        faults={"store": ["A", "B"], "avro": ["C"]},
        notes=[("A", "dev-03: the store drops its readings"),
               ("B", "dev-04: the store refuses them, with a reason"),
               ("C", "dev-05: a schema ID the registry does not have")],
    ),
    "sparkplug": dict(
        cols=6, title="Sparkplug B data named from its births, followed from the namespace to a dashboard",
        parts={
            "edges": (0, 0, "device", "Edge nodes", "births, data", []),
            "broker": (1, 0, "flow", "Broker", "spBv1.0/plant/#", [(1, "tap")]),
            "host": (2, 0, "svc", "host application", "names metrics", []),
            "metrics": (3, 0, "flow", "Kafka", "plant.metrics", [(2, "tap")]),
            "store": (4, 0, "svc", "store", "Go", [(3, "hook")]),
            "db": (5, 0, "store", "readings-db", "latest reading", []),
            "api": (5, 1, "app", "readings API", "Go", [(4, "hook")], True),
            "dash": (4, 1, "app", "dashboard", "Go", [(5, "hook")], True),
        },
        edges=[("edges", "broker"), ("broker", "host"), ("host", "metrics"), ("metrics", "store"), ("store", "db"),
               ("db", "api"), ("api", "dash")],
        faults={"host": ["A"], "broker": ["B"]},
        notes=[("A", "edge-3/pump-1: the host stops writing its data"),
               ("B", "edge-2/pump-3: left out of a rebirth, its aliases cannot be named")],
    ),
    "lorawan": dict(
        cols=6, title="LoRaWAN followed by the frame header, with no network keys and no hook for the alias",
        parts={
            "sensors": (0, 0, "device", "Sensors", "1 to 3 gateways each", []),
            "gw": (1, 0, "flow", "Gateway bridge", "eu868/gateway/+/up", [(1, "tap")]),
            "ns": (2, 0, "svc", "ChirpStack", "network server", []),
            "integ": (3, 0, "flow", "Integration", "application/+/up", [(2, "tap")]),
            "app": (4, 0, "svc", "application", "Go", [(3, "hook")]),
            "db": (5, 0, "store", "readings-db", "latest reading", []),
            "api": (5, 1, "app", "readings API", "Go", [(4, "hook")], True),
            "dash": (4, 1, "app", "dashboard", "Go", [(5, "hook")], True),
        },
        edges=[("sensors", "gw"), ("gw", "ns"), ("ns", "integ"), ("integ", "app"), ("app", "db"), ("db", "api"),
               ("api", "dash")],
        faults={"ns": ["A"], "app": ["B"], "sensors": ["C"]},
        notes=[("A", "sensor-07: a wrong session key, ChirpStack refuses it"),
               ("B", "sensor-05: the application drops its readings"),
               ("C", "sensor-09: stops sending")],
    ),
    "edge": dict(
        cols=6, title="Gateways say what they did with each reading: sent, kept, or dropped and why",
        parts={
            "sensors": (0, 0, "device", "Sensors", "4 per site", []),
            "gws": (1, 0, "svc", "Edge gateways", "keep 100 readings", [(1, "marks")]),
            "broker": (2, 0, "flow", "Central broker", "sites/+/up", [(2, "tap")]),
            "store": (3, 0, "svc", "store", "Go", [(3, "hook")]),
            "db": (4, 0, "store", "readings-db", "latest reading", []),
            "api": (5, 0, "app", "readings API", "Go", [(4, "hook")], True),
            "dash": (5, 1, "app", "dashboard", "Go", [(5, "hook")], True),
        },
        edges=[("sensors", "gws"), ("gws", "broker"), ("broker", "store"), ("store", "db"), ("db", "api"), ("api", "dash")],
        faults={"gws": ["A", "B"]},
        notes=[("A", "gw-2: uplink down for 3 minutes, then late; a full buffer drops the oldest"),
               ("B", "gw-3: the broker refuses its readings; it keeps them, held")],
    ),
    "sinks": dict(
        cols=5, title="Each sink is followed by its consumer group, and is a channel of its own",
        parts={
            "svcs": (0, 0, "device", "Services", "Connect's JSON", []),
            "topic": (1, 0, "flow", "Kafka", "readings", [(1, "tap")]),
            "jdbc": (2, 0, "svc", "JDBC sink", "Kafka Connect", [(2, "group")]),
            "s3": (2, 1, "svc", "S3 sink", "Kafka Connect", [("", "group")]),
            "flink": (2, 2, "svc", "Flink job", "minute averages", [("", "group")]),
            "pg": (3, 0, "store", "Postgres", "checked by the tap", []),
            "obj": (3, 1, "store", "Object storage", "SeaweedFS", []),
            "minute": (3, 2, "flow", "Kafka", "readings.minute", []),
            "dlqj": (4, 0, "flow", "dead letters", "readings.dlq.jdbc", [("", "tap")]),
            "dlqs": (4, 1, "flow", "dead letters", "readings.dlq.s3", [("", "tap")]),
        },
        edges=[("svcs", "topic"), ("topic", "jdbc"), ("topic", "s3"), ("topic", "flink"), ("jdbc", "pg"), ("s3", "obj"),
               ("flink", "minute")],
        arcs=[("jdbc", "dlqj"), ("s3", "dlqs")],
        faults={"jdbc": ["A", "B"], "s3": ["A"]},
        notes=[("A", "dev-07: a required field left out; both Connect sinks send it to their dead letters"),
               ("B", "dev-08: a routing transform writes it to another table; the tap's store check finds no row")],
    ),
    "rabbitmq": dict(
        cols=6, title="RabbitMQ exchanges read through queues of the tap's own, with rights on hopwake.* only",
        parts={
            "devices": (0, 0, "device", "Gateway", "AMQP, JSON", []),
            "tele": (1, 0, "flow", "Exchange", "telemetry", [(1, "tap")]),
            "ingest": (2, 0, "svc", "ingest worker", "Go", []),
            "readings": (3, 0, "flow", "Exchange", "readings", [(2, "tap")]),
            "store": (4, 0, "svc", "store", "Go", [(3, "hook")]),
            "db": (5, 0, "store", "readings-db", "latest reading", []),
            "rejected": (4, 1, "flow", "Exchange", "readings.rejected", [("", "tap")]),
            "api": (5, 1, "app", "readings API", "Go", [(4, "hook")], True),
            "dash": (5, 2, "app", "dashboard", "Go", [(5, "hook")], True),
        },
        edges=[("devices", "tele"), ("tele", "ingest"), ("ingest", "readings"), ("readings", "store"), ("store", "db"),
               ("store", "rejected"), ("db", "api"), ("api", "dash")],
        faults={"ingest": ["A"], "store": ["B"]},
        notes=[("A", "dev-03: the ingest worker drops its readings"),
               ("B", "dev-04: reports 200 °C; the store refuses it, with the reason in a header")],
    ),
    "nats": dict(
        cols=7, title="NATS: the tap reads the core subjects devices publish to, and the stream for what it kept",
        parts={
            "devices": (0, 0, "device", "Gateway", "NATS, JSON", []),
            "tele": (1, 0, "flow", "Subjects", "telemetry.>", [(1, "tap")]),
            "ingest": (2, 0, "svc", "ingest ×2", "queue group, Go", [(2, "hook")]),
            "readings": (3, 0, "flow", "Subjects", "readings.<site>.>", []),
            "stream": (4, 0, "flow", "JetStream", "READINGS", [(3, "tap")]),
            "store": (5, 0, "svc", "store", "Go", [(4, "hook")]),
            "db": (6, 0, "store", "readings-db", "latest reading", []),
            "rejected": (5, 1, "flow", "Subjects", "rejected.readings.>", [("", "tap")]),
            "api": (6, 1, "app", "readings API", "Go", [(5, "hook")], True),
            "dash": (6, 2, "app", "dashboard", "Go", [(6, "hook")], True),
        },
        edges=[("devices", "tele"), ("tele", "ingest"), ("ingest", "readings"), ("readings", "stream"), ("stream", "store"),
               ("store", "db"), ("store", "rejected"), ("db", "api"), ("api", "dash")],
        faults={"readings": ["A"], "store": ["B"]},
        notes=[("A", "dev-05: moved to site s4, which no stream takes; the workers' publishes fail, and their hook says why"),
               ("B", "dev-07: reports a humidity of 140 %; the store refuses it, with the reason in a header")],
    ),
    "pubsub": dict(
        cols=6, title="Pub/Sub topics read through subscriptions of the tap's own, with no filter",
        parts={
            "devices": (0, 0, "device", "Gateway", "Pub/Sub, JSON", []),
            "tele": (1, 0, "flow", "Topic", "telemetry", [(1, "tap")]),
            "ingest": (2, 0, "svc", "ingest worker", "filtered subscription", []),
            "readings": (3, 0, "flow", "Topic", "readings", [(2, "tap")]),
            "store": (4, 0, "svc", "store", "Go", [(3, "hook")]),
            "db": (5, 0, "store", "readings-db", "latest reading", []),
            "dead": (4, 1, "flow", "Topic", "readings-dead", [("", "tap")]),
            "api": (5, 1, "app", "readings API", "Go", [(4, "hook")], True),
            "dash": (5, 2, "app", "dashboard", "Go", [(5, "hook")], True),
        },
        edges=[("devices", "tele"), ("tele", "ingest"), ("ingest", "readings"), ("readings", "store"), ("store", "db"),
               ("store", "dead"), ("db", "api"), ("api", "dash")],
        faults={"ingest": ["A"], "store": ["B"]},
        notes=[("A", "dev-06: a new model, HX-1, which the ingest subscription's filter leaves out"),
               ("B", "dev-08: a humidity of 140 %; the store cannot store it, and Pub/Sub dead-letters it after five tries")],
    ),
    "dataflow": dict(
        cols=5, title="A Dataflow job between Pub/Sub and BigQuery: a hook in the job, BigQuery asked which rows arrived",
        parts={
            "devices": (0, 0, "device", "Gateway", "Pub/Sub, JSON", []),
            "tele": (1, 0, "flow", "Topic", "telemetry", [(1, "tap")]),
            "job": (2, 0, "svc", "readings job", "Dataflow, Java", [(2, "hook")]),
            "bq": (3, 0, "store", "BigQuery", "telemetry.readings", [(3, "tap")]),
            "dead": (3, 1, "flow", "Topic", "readings-dead", [("", "tap")]),
        },
        edges=[("devices", "tele"), ("tele", "job"), ("job", "bq"), ("job", "dead")],
        faults={"job": ["A"], "bq": ["B"]},
        notes=[("A", "dev-03: moves to site s4, which the job does not know; it leaves those readings out"),
               ("B", "dev-07: sends its humidity as text; BigQuery refuses the rows, and the job dead-letters them with BigQuery's reason")],
    ),
    "http-coap": dict(
        cols=6, title="Devices post over HTTP and CoAP; the ingest service's hook marks each reading, accepted or refused",
        parts={
            "http": (0, 0, "device", "Devices", "HTTP, bearer token", []),
            "coap": (0, 1, "device", "Devices", "CoAP, 512 bytes", []),
            "ingest": (1, 0, "svc", "ingest service", "Go", [(1, "hook")]),
            "broker": (2, 0, "flow", "MQTT broker", "readings/+", [(2, "tap")]),
            "store": (3, 0, "svc", "store", "Go", [(3, "hook")]),
            "db": (4, 0, "store", "readings-db", "latest reading", []),
            "api": (5, 0, "app", "readings API", "Go", [(4, "hook")], True),
            "dash": (5, 1, "app", "dashboard", "Go", [(5, "hook")], True),
        },
        edges=[("http", "ingest"), ("coap", "ingest", "hv"), ("ingest", "broker"), ("broker", "store"), ("store", "db"),
               ("db", "api"), ("api", "dash")],
        faults={"ingest": ["A", "B"]},
        notes=[("A", "dev-03: sends last year's token; refused with 401, and the hook says why"),
               ("B", "dev-08: CoAP payloads over the 512-byte limit; refused with 4.13, and the hook says why")],
    ),
    "plants": dict(
        cols=4, title="Each sensor's plant read from its topic; a plant whose sensors fail together gets one verdict",
        parts={
            "plants": (0, 0, "device", "12 plants", "40 sensors each", []),
            "broker": (1, 0, "flow", "MQTT broker", "plants/+/sensors/+/telemetry", [(1, "tap")]),
            "store": (2, 0, "svc", "store", "Go", [(2, "hook")]),
            "db": (3, 0, "store", "readings-db", "latest reading", []),
        },
        edges=[("plants", "broker"), ("broker", "store"), ("store", "db")],
        faults={"plants": ["A", "B"]},
        notes=[("A", "P-07: the plant's link is cut; all 40 sensors go quiet together"),
               ("B", "dev-0081 to dev-0083: three sensors of P-03 go quiet on their own")],
    ),
    "stores": dict(
        cols=4, title="Stores that take readings by themselves, asked read-only which readings arrived",
        parts={
            "devices": (0, 0, "device", "Sensors", "MQTT, JSON", []),
            "broker": (1, 0, "flow", "MQTT broker", "sensors/+/telemetry", [(1, "tap")]),
            "loader": (2, 0, "svc", "stores' ingestion", "no team code", []),
            "pg": (3, 0, "store", "Warehouse", "Postgres", [(2, "tap")]),
            "adx": (3, 1, "store", "Data Explorer", "emulator", [(2, "tap")]),
        },
        edges=[("devices", "broker"), ("broker", "loader"), ("loader", "pg"), ("loader", "adx", "vh")],
        faults={"loader": ["A", "B"]},
        notes=[("A", "dev-05: Data Explorer's ingestion leaves its readings out"),
               ("B", "dev-06: the warehouse's ingestion leaves its readings out")],
    ),
    "opcua": dict(
        cols=4, title="Controllers read over OPC UA, read-only, and the gateway's topic beside them",
        parts={
            "plc1": (0, 0, "flow", "plc-1", "OPC UA, 5 counters", [(1, "tap")]),
            "plc2": (0, 1, "flow", "plc-2", "OPC UA, 5 counters", [(1, "tap")]),
            "gw": (1, 0, "svc", "gateway", "OPC UA to MQTT", []),
            "broker": (2, 0, "flow", "MQTT broker", "controllers/+/+/telemetry", [(2, "tap")]),
        },
        edges=[("plc1", "gw"), ("plc2", "gw", "hv"), ("gw", "broker")],
        faults={"gw": ["A", "B"]},
        notes=[("A", "plc-2/SlowUInt3: falls out of the gateway's configuration"),
               ("B", "plc-1/SlowUInt5: forwarded in OPC UA's own JSON encoding after a gateway update")],
    ),
    "aws": dict(
        cols=6, title="AWS IoT Core into Kinesis, read with a read-only certificate and role",
        parts={
            "devices": (0, 0, "device", "Devices", "MQTT over TLS", []),
            "iot": (1, 0, "flow", "AWS IoT Core", "plant/+/+/telemetry", [(1, "tap")]),
            "rule": (2, 0, "svc", "IoT Core rule", "SQL into Kinesis", []),
            "kin": (3, 0, "flow", "Kinesis", "hopwake-telemetry", [(2, "tap")]),
            "fn": (4, 0, "svc", "function", "store", [(3, "hook")]),
            "db": (5, 0, "store", "readings-db", "latest reading", []),
            "api": (5, 1, "app", "readings API", "Go", [(4, "hook")], True),
            "dash": (4, 1, "app", "dashboard", "Go", [(5, "hook")], True),
        },
        edges=[("devices", "iot"), ("iot", "rule"), ("rule", "kin"), ("kin", "fn"), ("fn", "db"), ("db", "api"), ("api", "dash")],
        faults={"rule": ["A"], "fn": ["B"]},
        notes=[("A", "dev-00003: the rule's SQL leaves it out"), ("B", "dev-00004: the function drops its records")],
    ),
    "azure": dict(
        cols=6, title="Azure IoT Hub's built-in endpoint and a route into Event Hubs, read with listen-only rights",
        parts={
            "devices": (0, 0, "device", "Devices", "MQTT over TLS", []),
            "hub": (1, 0, "svc", "Azure IoT Hub", "routes", []),
            "builtin": (1, 1, "flow", "Built-in endpoint", "messages/events", [(1, "tap")]),
            "route": (2, 0, "svc", "route", "telemetry", []),
            "eh": (3, 0, "flow", "Event Hubs", "telemetry", [(2, "tap")]),
            "fn": (4, 0, "svc", "function", "store", [(3, "hook")]),
            "db": (5, 0, "store", "readings-db", "latest reading", []),
            "api": (5, 1, "app", "readings API", "Go", [(4, "hook")], True),
            "dash": (4, 1, "app", "dashboard", "Go", [(5, "hook")], True),
        },
        edges=[("devices", "hub"), ("hub", "builtin"), ("hub", "route"), ("route", "eh"), ("eh", "fn"), ("fn", "db"),
               ("db", "api"), ("api", "dash")],
        faults={"route": ["A"], "fn": ["B"]},
        notes=[("A", "dev-00003: the route's condition leaves it out"), ("B", "dev-00004: the function drops its records")],
    ),
}

W = 1200
PAD = 32
ROW = 124
BH = 64


def fit(words, width, size, weight=400):
    """A font size at which words fit width: about 0.56 em a character, 0.6 bold."""
    per = 0.6 if weight >= 600 else 0.56
    return round(min(size, width / (per * max(len(words), 1))), 1)


def svg_open(t, h, label):
    return [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {h}" width="{W}" height="{h}" role="img" aria-label="{escape(label)}">',
            f'<title>{escape(label)}</title>', '<defs>',
            *(f'<marker id="{n}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
              f'<path d="M0 0L10 5L0 10z" fill="{c}"/></marker>' for n, c in
              (("arrow", t["line"]), ("tarrow", t["tap"]), ("harrow", t["hook"]), ("aarrow", t["accent"]), ("garrow", t["group"]), ("carrow", t["held"]))),
            '</defs>', f'<rect width="{W}" height="{h}" fill="{t["bg"]}"/>', f'<g font-family="{FONT}">']


def guide(spec, t):
    cols = spec["cols"]
    rows = 1 + max(p[1] for p in spec["parts"].values())
    cw = (W - 2 * PAD) / cols
    bw = cw - 34
    top = 84 if spec.get("arcs") else 64
    geo = {}
    for k, p in spec["parts"].items():
        c, r = p[0], p[1]
        x = PAD + c * cw + 17
        y = top + r * ROW
        geo[k] = (x, y)
    notes = spec.get("notes", [])
    kinds = []
    for p in spec["parts"].values():
        for _, kind in p[5]:
            if kind not in kinds:
                kinds.append(kind)
    legend_y = top + rows * ROW + 6
    h = legend_y + 34 + 24 * len(notes) + 16
    o = svg_open(t, h, spec["title"])
    a = o.append
    a(f'<text x="{PAD}" y="34" font-size="16" font-weight="600" fill="{t["ink"]}">{escape(spec["title"])}</text>')

    def port(k, side):
        x, y = geo[k]
        return {"l": (x, y + BH / 2), "r": (x + bw, y + BH / 2), "t": (x + bw / 2, y), "b": (x + bw / 2, y + BH)}[side]

    def edge(f, to, how=None, colour="line", marker="arrow", dash=""):
        (fx, fy), (tx, ty) = geo[f], geo[to]
        d = ""
        if how == "over":  # up, across above the row, and down into the target
            x1, y1 = fx + bw * 0.72, fy
            x2, y2 = tx + bw / 2, ty
            d = f"M{x1} {y1 - 2}V{y1 - 24}H{x2}V{y2 - 3}"
        elif fy == ty:
            (x1, y1), (x2, y2) = (port(f, "r"), port(to, "l")) if tx > fx else (port(f, "l"), port(to, "r"))
            d = f"M{x1 + 2} {y1}H{x2 - 3}" if tx > fx else f"M{x1 - 2} {y1}H{x2 + 3}"
        elif fx == tx:
            (x1, y1), (x2, y2) = (port(f, "b"), port(to, "t")) if ty > fy else (port(f, "t"), port(to, "b"))
            d = f"M{x1} {y1 + 2}V{y2 - 3}" if ty > fy else f"M{x1} {y1 - 2}V{y2 + 3}"
        elif how == "hvh":
            # across to the gap before the target, up or down, then in: two
            # lines into one box never share a track
            down = ty > fy
            x1 = fx + bw if tx > fx else fx
            y1 = fy + BH * (0.75 if down else 0.5)
            y2 = ty + BH * (0.5 if down else 0.75)
            xm = tx - 17 if tx > fx else tx + bw + 17
            x2 = tx if tx > fx else tx + bw
            d = f"M{x1 + (2 if tx > fx else -2)} {y1}H{xm}V{y2}H{x2 + (-3 if tx > fx else 3)}"
        elif how == "hv":
            x1, y1 = port(f, "r") if tx > fx else port(f, "l")
            x2, y2 = port(to, "b") if ty < fy else port(to, "t")
            d = f"M{x1 + (2 if tx > fx else -2)} {y1}H{x2}V{y2 + (3 if ty < fy else -3)}"
        else:  # down (or up) then across
            x1, y1 = port(f, "b") if ty > fy else port(f, "t")
            x2, y2 = port(to, "l") if tx > fx else port(to, "r")
            d = f"M{x1} {y1 + (2 if ty > fy else -2)}V{y2}H{x2 + (-3 if tx > fx else 3)}"
        a(f'<path d="{d}" fill="none" stroke="{t[colour]}" stroke-width="1.5" {dash} marker-end="url(#{marker})"/>')

    for e in spec["edges"]:
        edge(e[0], e[1], e[2] if len(e) > 2 else None)
    for f, to in spec.get("arcs", []):
        edge(f, to, "over", "quiet", "arrow", 'stroke-dasharray="4 4"')

    for k, p in spec["parts"].items():
        x, y = geo[k]
        kind, name, sub, hops = p[2], p[3], p[4], p[5]
        optional = len(p) > 6 and p[6]
        fill = t["flow"] if kind == "flow" else t["box"]
        dash = ' stroke-dasharray="5 4"' if optional else ""
        rx = 4 if kind == "flow" else (18 if kind == "store" else 10)
        a(f'<rect x="{x}" y="{y}" width="{bw}" height="{BH}" rx="{rx}" fill="{fill}" stroke="{t["line"]}" stroke-width="1.25"{dash}/>')
        if kind == "flow":
            a(f'<path d="M{x} {y + 8}H{x + bw}" stroke="{t["line"]}" stroke-width="1"/>')
        a(f'<text x="{x + bw / 2}" y="{y + 30}" text-anchor="middle" font-size="{fit(name, bw - 16, 14.5, 600)}" font-weight="600" fill="{t["ink"]}">{escape(name)}</text>')
        a(f'<text x="{x + bw / 2}" y="{y + 49}" text-anchor="middle" font-size="{fit(sub, bw - 14, 12)}" fill="{t["quiet"]}">{escape(sub)}</text>')
        for i, (n, by) in enumerate(hops):
            cx, cy = x + 2 + i * 24, y - 1
            a(f'<circle cx="{cx}" cy="{cy}" r="11" fill="{t[by]}"/>')
            if n != "":
                a(f'<text x="{cx}" y="{cy + 4}" text-anchor="middle" font-size="{11 if n >= 10 else 12}" font-weight="700" fill="{t["bg"]}">{n}</text>')
        letters = spec.get("faults", {}).get(k, [])
        for i, letter in enumerate(letters):  # left to right, ending at the corner
            cx, cy = x + bw - 2 - (len(letters) - 1 - i) * 24, y - 1
            a(f'<circle cx="{cx}" cy="{cy}" r="11" fill="{t["stopfill"]}" stroke="{t["stop"]}" stroke-width="1.5"/>')
            a(f'<text x="{cx}" y="{cy + 4}" text-anchor="middle" font-size="12" font-weight="700" fill="{t["stop"]}">{letter}</text>')

    # legend: what each badge colour means, then the planted faults
    x = PAD
    for kind in kinds:
        a(f'<circle cx="{x + 9}" cy="{legend_y + 9}" r="7" fill="{t[kind]}"/>')
        a(f'<text x="{x + 22}" y="{legend_y + 14}" font-size="13" fill="{t["quiet"]}">{SEEN[kind]}</text>')
        x += 34 + 7.1 * len(SEEN[kind])
    if any(len(p) > 6 and p[6] for p in spec["parts"].values()):
        a(f'<rect x="{x}" y="{legend_y + 2}" width="22" height="14" rx="3" fill="none" stroke="{t["line"]}" stroke-dasharray="4 3"/>')
        a(f'<text x="{x + 30}" y="{legend_y + 14}" font-size="13" fill="{t["quiet"]}">on demand</text>')
    for i, (letter, words) in enumerate(notes):
        y = legend_y + 40 + i * 24
        a(f'<circle cx="{PAD + 9}" cy="{y - 4}" r="9" fill="{t["stopfill"]}" stroke="{t["stop"]}" stroke-width="1.25"/>')
        a(f'<text x="{PAD + 9}" y="{y}" text-anchor="middle" font-size="11" font-weight="700" fill="{t["stop"]}">{letter}</text>')
        a(f'<text x="{PAD + 26}" y="{y}" font-size="13.5" fill="{t["ink"]}">{escape(words)}</text>')
    a('</g></svg>')
    return "\n".join(o)


def how(t):
    """The README's picture: the pipeline, unchanged, and Hopwake beside it."""
    H = 660
    o = svg_open(t, H, "Hopwake sits beside a pipeline: a read-only tap and hooks send hop events to ClickHouse, "
                       "and the journey service says per device where readings stop and why")
    a = o.append
    a(f'<rect x="24" y="24" width="{W - 48}" height="214" rx="14" fill="{t["band"]}" stroke="{t["bandline"]}"/>')
    a(f'<text x="48" y="56" font-size="15" font-weight="600" fill="{t["quiet"]}" letter-spacing=".04em">YOUR PIPELINE, UNCHANGED</text>')
    steps = [("Devices", ["sensors, edge", "gateways"], "hook", "marks"),
             ("Broker or ingest", ["MQTT, Sparkplug B,", "LoRaWAN, OPC UA,", "IoT Hub"], "tap", "read"),
             ("Bridge or rule", ["routes readings", "onward"], None, ""),
             ("Stream", ["Kafka, RabbitMQ,", "NATS, Pub/Sub,", "Kinesis, Event Hubs"], "tap", "read"),
             ("Services", ["reshape, store,", "serve"], "hook", "hooks"),
             ("Sinks, stores", ["Kafka Connect,", "Flink, Data", "Explorer, SQL"], "tap", "read"),
             ("Apps and APIs", ["what people", "see"], "hook", "hooks")]
    bw, bh, gap, x0, y0 = 138, 100, 21, 48, 84
    for i, (name, sub, by, word) in enumerate(steps):
        x = x0 + i * (bw + gap)
        a(f'<rect x="{x}" y="{y0}" width="{bw}" height="{bh}" rx="10" fill="{t["box"]}" stroke="{t["line"]}" stroke-width="1.25"/>')
        up = 9 * (len(sub) - 2)  # a third line moves the text up
        a(f'<text x="{x + bw / 2}" y="{y0 + 34 - up}" text-anchor="middle" font-size="16" font-weight="600" fill="{t["ink"]}">{name}</text>')
        for k, line in enumerate(sub):
            a(f'<text x="{x + bw / 2}" y="{y0 + 58 - up + k * 18}" text-anchor="middle" font-size="13" fill="{t["quiet"]}">{line}</text>')
        if by:
            fill = t["accentfill"] if by == "tap" else t["hookfill"]
            pw = 14 + 7.2 * len(word)
            a(f'<rect x="{x + bw / 2 - pw / 2}" y="{y0 + bh + 10}" width="{pw}" height="22" rx="11" fill="{fill}" stroke="{t[by]}" stroke-width="1"/>')
            a(f'<text x="{x + bw / 2}" y="{y0 + bh + 25}" text-anchor="middle" font-size="12.5" font-weight="600" fill="{t[by]}">{word}</text>')
        if i:
            a(f'<path d="M{x - gap + 2} {y0 + bh / 2}H{x - 3}" stroke="{t["line"]}" stroke-width="1.5" marker-end="url(#arrow)"/>')
    a(f'<rect x="24" y="268" width="{W - 48}" height="368" rx="14" fill="none" stroke="{t["accent"]}" stroke-width="1.5"/>')
    a(f'<text x="48" y="300" font-size="15" font-weight="600" fill="{t["accent"]}" letter-spacing=".04em">HOPWAKE, BESIDE IT</text>')
    tx, ty, tw, th = 150, 322, 380, 80
    a(f'<rect x="{tx}" y="{ty}" width="{tw}" height="{th}" rx="10" fill="{t["accentfill"]}" stroke="{t["tap"]}" stroke-width="1.5"/>')
    a(f'<text x="{tx + tw / 2}" y="{ty + 33}" text-anchor="middle" font-size="17" font-weight="600" fill="{t["ink"]}">Tap, read-only</text>')
    a(f'<text x="{tx + tw / 2}" y="{ty + 56}" text-anchor="middle" font-size="13.5" fill="{t["quiet"]}">reads the parts marked read</text>')
    hx, hy, hw, hh = 640, 322, 380, 80
    a(f'<rect x="{hx}" y="{hy}" width="{hw}" height="{hh}" rx="10" fill="{t["hookfill"]}" stroke="{t["hook"]}" stroke-width="1.5"/>')
    a(f'<text x="{hx + hw / 2}" y="{hy + 33}" text-anchor="middle" font-size="17" font-weight="600" fill="{t["ink"]}">Hooks and marks</text>')
    a(f'<text x="{hx + hw / 2}" y="{hy + 56}" text-anchor="middle" font-size="13.5" fill="{t["quiet"]}">a few lines in services, devices, gateways</text>')
    for x, col, mk in ((tx + tw / 2, "tap", "tarrow"), (hx + hw / 2, "hook", "harrow")):
        a(f'<path d="M{x} {ty - 4}V{236}" stroke="{t[col]}" stroke-width="1.5" stroke-dasharray="5 4" marker-end="url(#{mk})"/>')
    sy = 456
    boxes = [("OpenTelemetry Collector", "hop events as spans", 150, 260), ("ClickHouse", "ordered by device and time", 450, 240),
             ("Journey service", "judges every device", 730, 240)]
    for name, sub, x, w in boxes:
        acc = name == "Journey service"
        a(f'<rect x="{x}" y="{sy}" width="{w}" height="76" rx="10" fill="{t["accentfill"] if acc else t["box"]}" '
          f'stroke="{t["accent"] if acc else t["line"]}" stroke-width="{1.5 if acc else 1.25}"/>')
        a(f'<text x="{x + w / 2}" y="{sy + 32}" text-anchor="middle" font-size="17" font-weight="600" fill="{t["ink"]}">{name}</text>')
        a(f'<text x="{x + w / 2}" y="{sy + 54}" text-anchor="middle" font-size="13.5" fill="{t["quiet"]}">{sub}</text>')
    a(f'<path d="M{410 + 3} {sy + 38}H{450 - 3}" stroke="{t["line"]}" stroke-width="1.5" marker-end="url(#arrow)"/>')
    a(f'<path d="M{690 + 3} {sy + 38}H{730 - 3}" stroke="{t["line"]}" stroke-width="1.5" marker-end="url(#arrow)"/>')
    a(f'<rect x="1010" y="{sy}" width="142" height="76" rx="10" fill="{t["box"]}" stroke="{t["line"]}" stroke-width="1.25"/>')
    a(f'<text x="1081" y="{sy + 32}" text-anchor="middle" font-size="17" font-weight="600" fill="{t["ink"]}">Alerts</text>')
    a(f'<text x="1081" y="{sy + 54}" text-anchor="middle" font-size="13.5" fill="{t["quiet"]}">to your team</text>')
    a(f'<path d="M{970 + 3} {sy + 38}H{1010 - 3}" stroke="{t["line"]}" stroke-width="1.5" marker-end="url(#arrow)"/>')
    a(f'<path d="M{tx + tw / 2} {ty + th + 3}V{sy - 3}" stroke="{t["tap"]}" stroke-width="1.5" marker-end="url(#tarrow)"/>')
    a(f'<path d="M{hx + hw / 2} {hy + hh + 3}V{sy - 22}H{380}V{sy - 3}" stroke="{t["hook"]}" stroke-width="1.5" fill="none" marker-end="url(#harrow)"/>')
    a(f'<text x="{tx + tw / 2 - 10}" y="{sy - 10}" text-anchor="end" font-size="13" fill="{t["quiet"]}">hop events</text>')
    # verdicts, per device
    vy = 566
    rows = [("ok", "accent", "accentfill", "readings reach every hop, 1.2s from first to last"),
            ("stopped", "stop", "stopfill", "readings stop at the measurements service: a required field is missing"),
            ("held", "held", "heldfill", "readings wait at the edge gateway, which may keep them 30 min")]
    x = 48
    for word, col, fill, _ in rows:
        a(f'<rect x="{x}" y="{vy}" width="{78}" height="26" rx="13" fill="{t[fill]}" stroke="{t[col]}" stroke-width="1"/>')
        a(f'<text x="{x + 39}" y="{vy + 18}" text-anchor="middle" font-size="13" font-weight="600" fill="{t[col]}">{word}</text>')
        x += 90
    a(f'<text x="{x + 6}" y="{vy + 18}" font-size="13.5" fill="{t["ink"]}">per device and channel, with where and why, and late or lost readings</text>')
    a(f'<path d="M{850} {sy + 76 + 3}V{vy - 4}" stroke="{t["accent"]}" stroke-width="1.5" marker-end="url(#aarrow)"/>')
    a(f'<text x="{860}" y="{vy - 12}" font-size="13" fill="{t["accent"]}">verdicts</text>')
    a('</g></svg>')
    return "\n".join(o)


def arch(t):
    """How it works page: Hopwake's parts and what flows between them."""
    H = 720
    o = svg_open(t, H, "Hopwake's parts: a read-only tap and hooks send hop events through an OpenTelemetry Collector "
                       "into ClickHouse; the journey service reads them with the rules, fleet and access files and serves "
                       "people, team channels and other tools")
    a = o.append

    def box(x, y, w, h, title, lines, kind="plain"):
        fill, stroke, sw = {"accent": (t["accentfill"], t["accent"], 1.5), "hook": (t["hookfill"], t["hook"], 1.5),
                            "cfg": (t["heldfill"], t["held"], 1.25)}.get(kind, (t["box"], t["line"], 1.25))
        a(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="10" fill="{fill}" stroke="{stroke}" stroke-width="{sw}"/>')
        a(f'<text x="{x + 18}" y="{y + 30}" font-size="17" font-weight="600" fill="{t["ink"]}">{title}</text>')
        for i, line in enumerate(lines):
            a(f'<text x="{x + 18}" y="{y + 54 + i * 20}" font-size="13.5" fill="{t["quiet"]}">{escape(line)}</text>')

    def arrow(d, col="line", mk="arrow", dash=False, start=False):
        a(f'<path d="{d}" fill="none" stroke="{t[col]}" stroke-width="1.5"{' stroke-dasharray="5 4"' if dash else ''} '
          f'{"marker-start" if start else "marker-end"}="url(#{mk})"/>')

    a(f'<rect x="24" y="24" width="300" height="672" rx="14" fill="{t["band"]}" stroke="{t["bandline"]}"/>')
    a(f'<text x="44" y="56" font-size="15" font-weight="600" fill="{t["quiet"]}" letter-spacing=".04em">YOUR PIPELINE</text>')
    box(44, 80, 260, 120, "Brokers and streams", ["MQTT, Sparkplug B, LoRaWAN,", "IoT Core, IoT Hub; Kafka,", "Kinesis, Event Hubs; sinks"])
    box(44, 300, 260, 120, "Services and devices", ["store, serve, aggregate;", "devices and gateways that", "say what they did"])
    box(44, 520, 260, 140, "Your configuration", ["rules.yaml: sources, routes", "fleet.txt: who should report", "profiles: device kinds", "access file: who sees what"], "cfg")
    a(f'<rect x="352" y="24" width="824" height="672" rx="14" fill="none" stroke="{t["accent"]}" stroke-width="1.5"/>')
    a(f'<text x="372" y="56" font-size="15" font-weight="600" fill="{t["accent"]}" letter-spacing=".04em">HOPWAKE</text>')
    box(372, 80, 280, 120, "Tap, read-only", ["subscribes beside other readers,", "decodes JSON, Protobuf, Avro,", "follows sinks' commits"], "accent")
    box(372, 300, 280, 120, "Hooks", ["a few lines in a service or device:", "marks a reading stored or served;", "payloads for watched devices"], "hook")
    box(712, 190, 200, 120, "Collector", ["OpenTelemetry Collector,", "one receiver per project,", "checks every token"])
    box(950, 190, 206, 120, "ClickHouse", ["hop events by device", "and time, counters, tap", "health, alerts, silences"])
    box(712, 400, 444, 120, "Journey service", ["judges every device: ok, stopped, held, silent;", "proposes mappings, sends alerts; serves the", "page and API, with OpenID Connect sign-in"], "accent")
    box(712, 580, 136, 96, "People", ["the page, by", "sign-in"])
    box(866, 580, 136, 96, "Your team", ["Slack, Teams,", "e-mail, webhook"])
    box(1020, 580, 136, 96, "Your tools", ["the HTTP API,", "by token"])
    arrow("M306 140H368", "accent", "aarrow", dash=True, start=True)
    a(f'<text x="314" y="130" font-size="12.5" fill="{t["accent"]}">reads</text>')
    arrow("M306 360H368", "hook", "harrow", dash=True, start=True)
    a(f'<text x="314" y="350" font-size="12.5" fill="{t["hook"]}">in</text>')
    arrow("M654 140H684V230H708")
    arrow("M654 360H684V270H708")
    a(f'<text x="678" y="246" text-anchor="end" font-size="12.5" fill="{t["quiet"]}">hop</text>')
    a(f'<text x="678" y="262" text-anchor="end" font-size="12.5" fill="{t["quiet"]}">events</text>')
    arrow("M914 250H946")
    arrow("M1053 312V396")
    arrow("M306 600H680V500H708", "held", "carrow")
    a(f'<text x="560" y="590" font-size="12.5" fill="{t["held"]}">rules, fleet, access</text>')
    arrow("M780 522V576")
    arrow("M934 522V576")
    arrow("M1088 522V576")
    arrow("M512 422V470H708", dash=True)
    a(f'<text x="384" y="496" font-size="12.5" fill="{t["quiet"]}">the tap and hooks ask what to watch, what</text>')
    a(f'<text x="384" y="514" font-size="12.5" fill="{t["quiet"]}">to capture and redact, and alias pairs</text>')
    a('</g></svg>')
    return "\n".join(o)


def main():
    for name, t in THEMES.items():
        for scenario, spec in GUIDES.items():
            (ROOT / f"docs/guides/img/{scenario}-pipeline-{name}.svg").write_text(guide(spec, t) + "\n")
        (ROOT / f"docs/img/how-it-works-{name}.svg").write_text(how(t) + "\n")
        (ROOT / f"docs/img/architecture-{name}.svg").write_text(arch(t) + "\n")
    print(f"drew {len(GUIDES)} guide pipelines, the README's picture and How it works, light and dark")


if __name__ == "__main__":
    main()
