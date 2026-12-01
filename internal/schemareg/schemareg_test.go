package schemareg

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/hamba/avro/v2"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/psardana/hopwake/internal/protodec"
)

const avroSchema = `{"type": "record", "name": "Reading", "namespace": "fleet",
  "fields": [{"name": "device", "type": "string"}, {"name": "time", "type": "string"}, {"name": "power_w", "type": "double"}]}`

const protoSchema = `syntax = "proto3";
package fleet.v1;
import "common.proto";
message Envelope {
  message Reading { string device = 1; string time = 2; fleet.common.Unit unit = 3; double value = 4; }
}`

const commonProto = `syntax = "proto3";
package fleet.common;
enum Unit { UNIT_UNSPECIFIED = 0; WATT = 1; }`

func registry(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/schemas/ids/1":
			json.NewEncoder(w).Encode(map[string]any{"schema": avroSchema})
		case "/schemas/ids/1/versions":
			w.Write([]byte(`[{"subject": "readings-value", "version": 3}]`))
		case "/schemas/ids/2":
			json.NewEncoder(w).Encode(map[string]any{"schema": protoSchema, "schemaType": "PROTOBUF",
				"references": []map[string]any{{"name": "common.proto", "subject": "common", "version": 1}}})
		case "/subjects/common/versions/1":
			json.NewEncoder(w).Encode(map[string]any{"schema": commonProto, "schemaType": "PROTOBUF"})
		case "/schemas/ids/3":
			w.Write([]byte(`{"schema": "{\"type\": \"object\"}", "schemaType": "JSON"}`))
		default:
			http.Error(w, `{"error_code": 40403, "message": "Schema not found"}`, http.StatusNotFound)
		}
	}))
}

func framed(id int, body []byte) []byte {
	b := []byte{0, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(b[1:], uint32(id))
	return append(b, body...)
}

func TestDecodesAvroProtobufAndJSON(t *testing.T) {
	srv := registry(t)
	defer srv.Close()
	c := New(srv.URL, "", "")
	ctx := context.Background()

	sch := avro.MustParse(avroSchema)
	body, err := avro.Marshal(sch, map[string]any{"device": "dev-1", "time": "2026-11-19T10:00:00Z", "power_w": 1200.5})
	if err != nil {
		t.Fatal(err)
	}
	r, err := c.Decode(ctx, framed(1, body))
	if err != nil {
		t.Fatal(err)
	}
	if r.Type != "fleet.Reading" || r.Ref() != "readings-value v3 (id 1)" || !strings.Contains(string(r.JSON), `"device":"dev-1"`) {
		t.Fatalf("avro: %+v %s", r, r.JSON)
	}

	// Protobuf: message indexes [0, 0] pick Envelope.Reading; the schema
	// imports another subject.
	_, f, err := protodec.FromSources("schema.proto", map[string]string{"schema.proto": protoSchema, "common.proto": commonProto})
	if err != nil {
		t.Fatal(err)
	}
	pb, err := protodec.FromFile(f).Encode("fleet.v1.Envelope.Reading", []byte(`{"device": "dev-2", "time": "2026-11-19T10:00:00Z", "unit": "WATT", "value": 3}`))
	if err != nil {
		t.Fatal(err)
	}
	idx := protowire.AppendVarint(nil, protowire.EncodeZigZag(2))
	idx = protowire.AppendVarint(idx, protowire.EncodeZigZag(0))
	idx = protowire.AppendVarint(idx, protowire.EncodeZigZag(0))
	r, err = c.Decode(ctx, framed(2, append(idx, pb...)))
	if err != nil {
		t.Fatal(err)
	}
	if r.Type != "fleet.v1.Envelope.Reading" || !strings.Contains(string(r.JSON), `"unit":"WATT"`) {
		t.Fatalf("protobuf: %+v %s", r, r.JSON)
	}

	r, err = c.Decode(ctx, framed(3, []byte(`{"device": "dev-3"}`)))
	if err != nil || !strings.Contains(string(r.JSON), "dev-3") || r.Ref() != "id 3" {
		t.Fatalf("json: %+v %v", r, err)
	}
}

func TestDecodeFailsShortAndClearly(t *testing.T) {
	srv := registry(t)
	c := New(srv.URL, "", "")
	ctx := context.Background()
	if _, err := c.Decode(ctx, []byte(`{"plain": "json"}`)); !errors.Is(err, ErrNotFramed) {
		t.Fatalf("plain JSON is not framed: %v", err)
	}
	if _, err := c.Decode(ctx, framed(99, []byte{1})); err == nil || err.Error() != "schema not found in the registry" {
		t.Fatalf("unknown schema: %v", err)
	}
	if _, err := c.Decode(ctx, framed(1, []byte{0xff})); err == nil || !strings.Contains(err.Error(), "decode avro") {
		t.Fatalf("a record that does not fit its schema: %v", err)
	}
	if _, err := c.Decode(ctx, framed(3, []byte(`{}`))); err != nil {
		t.Fatal(err)
	}
	srv.Close()
	down := New(srv.URL, "", "")
	if _, err := down.Decode(ctx, framed(1, []byte{1})); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("a closed registry is unreachable: %v", err)
	}
	// Known schemas keep working while the registry is away.
	if _, err := c.Decode(ctx, framed(3, []byte(`{}`))); err != nil {
		t.Fatalf("cached schema: %v", err)
	}
}
