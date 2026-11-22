# series-ingest (Python)

The MQTT and Kafka pipeline's series ingest, written in Python. It takes the place of the Go stand-in
`reference/serieswriter` and behaves the same: it consumes Protobuf records
from Kafka (consumer group, offsets committed after each batch), writes one
row per record into the `series` table and marks each stored row at the hop
`hook:series.stored` through Hopwake's Python hook (`pkg/hook/python`), under
the service name `series-ingest`.

## Decoding

There are no generated classes. At image build time `build_descriptors.py`
compiles the pipeline's `protos/` (with protoc from grpcio-tools, in the
build stage only) into `/app/protos.desc`, plus `/app/protos.json` with the
hash of every source file. At run time any message type in that set can be
decoded; `json_format.MessageToDict(preserving_proto_field_name=True)` gives
the JSON the Go decoder gives, and numbers are written the way protojson
writes them. The `-protos` directory is still read: when its files differ
from the ones built in, the service says so in its log and keeps decoding
with the built ones. Rebuild the image after changing a `.proto` file.

## Options

The Go stand-in's flags and environment, unchanged:

| Flag | Environment | Default |
| --- | --- | --- |
| `-kafka` | `WRITER_KAFKA` | `localhost:9092` |
| `-topics` | `WRITER_TOPICS` | `records.in` |
| `-group` | `WRITER_GROUP` | `serieswriter` |
| `-db` | `WRITER_DB` | `postgres://localhost:5432/series` |
| `-protos` | `WRITER_PROTOS` | `protos` |
| `-type`, `-type-header` | | empty (read the type from the header), `MessageType` |
| `-key-field` | | empty (use the Kafka record key) |
| `-time-fields` | | `measured_at,timestamp,time` |
| `-as-type`, `-alias-kind` | | empty |
| `-descriptors` | `WRITER_DESCRIPTORS` | `/app/protos.desc` |

Faults: `FAULT_SKIP_KEYS` (comma-separated keys) are not written from
`FAULT_AFTER` (a Go duration, counted from start) on. Hopwake: `HOPWAKE_OTLP_ENDPOINT`
(no marks when unset), `HOPWAKE_API`, `HOPWAKE_TENANT`,
`HOPWAKE_TIME_PRECISION`, and `HOPWAKE_HOP` to rename the hop.

A row is marked once. A row whose alias Hopwake does not know yet is
counted as "not marked" and tried again if the same reading comes again.

While Hopwake watches a device (payload samples, ADR 0035), its marks carry
the row as stored: `{"key", "message_type", "time", "data"}`, the `series`
columns, with `time` to the microsecond. The row is rendered only for
watched devices.

## Build and test

From the repository root:

```sh
docker build -f reference/mqtt-kafka/services/series-ingest/Dockerfile -t hopwake-mqtt-kafka-series-ingest-py .
```

The build runs the unit tests (`tests/`) in a stage of its own and fails
when they fail. To run them outside Docker, with a virtual environment kept
outside the repository:

```sh
python3.12 -m venv /tmp/series-ingest-venv
/tmp/series-ingest-venv/bin/pip install protobuf==6.33.6 grpcio-tools==1.78.0 ./pkg/hook/python
cd reference/mqtt-kafka/services/series-ingest
/tmp/series-ingest-venv/bin/python build_descriptors.py ../../protos /tmp/series-ingest.desc /tmp/series-ingest.json
SERIES_DESCRIPTORS=/tmp/series-ingest.desc /tmp/series-ingest-venv/bin/python -m unittest discover -s tests -v
```
