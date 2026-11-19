package resolve

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/psardana/hopwake/internal/journey"
	"github.com/psardana/hopwake/internal/sparkplug"
)

// set builds the resolvers of a rules file written into a temporary folder
// with one .proto file beside it.
func set(t *testing.T, rules string) (*Set, *journey.Config) {
	t.Helper()
	dir := t.TempDir()
	proto := "syntax = \"proto3\";\npackage p;\nmessage Reading { string device = 1; uint64 seq = 2; }\n"
	if err := os.MkdirAll(filepath.Join(dir, "protos"), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{"protos/r.proto": proto, "rules.yaml": rules} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	c, err := journey.LoadConfig(filepath.Join(dir, "rules.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewSet(c, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	return s, c
}

func source(t *testing.T, c *journey.Config, kind, topic string) journey.Source {
	t.Helper()
	src, ok := c.Source(kind, topic)
	if !ok {
		t.Fatalf("no source for %s %s", kind, topic)
	}
	return src
}

func TestEachFormatHasItsResolver(t *testing.T) {
	s, c := set(t, `
tenant: t
sources:
  - {kind: kafka, match: json, device_field: device, seq_field: seq, type_from: MessageType}
  - {kind: kafka, match: pb, device_field: device, seq_field: seq, format: protobuf, proto: {path: protos, type_from: MessageType}}
  - {kind: kafka, match: reg, device_from_key: true, seq_field: seq, format: registry, registry: {url: "http://127.0.0.1:1"}}
  - {kind: mqtt, match: "spBv1.0/plant/#", format: sparkplug}
route: [kafka:json]
`)
	ctx := context.Background()
	typed := func(name string) string {
		if name == "MessageType" {
			return "p.Reading"
		}
		return ""
	}

	r := s.For(source(t, c, "kafka", "json")).Resolve(ctx, Message{Topic: "json", Payload: []byte(`{"device":"d","seq":1}`), Header: typed})
	if r.Type != "p.Reading" || string(r.Body) != `{"device":"d","seq":1}` || r.Shape.Fingerprint == "" || r.Lazy || r.Err != "" {
		t.Errorf("json: %+v", r)
	}

	r = s.For(source(t, c, "kafka", "pb")).Resolve(ctx, Message{Topic: "pb", Payload: []byte{0x0a, 0x01, 'd'}, Header: typed})
	if !r.Lazy || r.Decoder == nil || r.Type != "p.Reading" {
		t.Errorf("protobuf: %+v", r)
	}
	if r = s.For(source(t, c, "kafka", "pb")).Resolve(ctx, Message{Topic: "pb", Payload: []byte{0x0a}}); r.Err == "" || r.Lazy {
		t.Errorf("protobuf without a type: %+v", r)
	}

	// Nothing listens on port 1: the registry is away, so the record is missed.
	if r = s.For(source(t, c, "kafka", "reg")).Resolve(ctx, Message{Topic: "reg", Payload: []byte{0, 0, 0, 0, 1, 2}}); r.Unreachable == nil {
		t.Errorf("registry away: %+v", r)
	}

	sp := s.For(source(t, c, "mqtt", "spBv1.0/plant/NBIRTH/edge-1"))
	if r = sp.Resolve(ctx, Message{Topic: "spBv1.0/STATE/host"}); !r.Skip {
		t.Errorf("STATE is no reading: %+v", r)
	}
	seq := uint64(0)
	birth := sparkplug.Encode(1795046400123, &seq, []sparkplug.Metric{{Name: "bdSeq", Datatype: sparkplug.Int64, Value: int64(1)}})
	r = sp.Resolve(ctx, Message{Topic: "spBv1.0/plant/NBIRTH/edge-1", Payload: birth})
	if r.Device != "plant/edge-1" || r.TimeMs != 1795046400123 || r.Type != "sparkplug.NBIRTH" || r.Err != "" {
		t.Errorf("sparkplug: %+v", r)
	}
}

func TestUnknownFormatIsRefused(t *testing.T) {
	c := &journey.Config{Tenant: "t", Sources: []journey.Source{{Kind: "kafka", Match: "x", Format: "xml"}}}
	if _, err := NewSet(c, t.Logf); err == nil {
		t.Fatal("format xml has no resolver")
	}
}

// Births seen by one Sparkplug source name the data of the session after them.
func TestSparkplugBirthsNameLaterData(t *testing.T) {
	s, c := set(t, "tenant: t\nsources:\n  - {kind: mqtt, match: \"spBv1.0/plant/#\", format: sparkplug}\n")
	sp := s.For(source(t, c, "mqtt", "spBv1.0/plant/DDATA/edge-1/pump-1"))
	ctx := context.Background()
	u := func(n uint64) *uint64 { return &n }
	one := uint64(1)
	steps := []Message{
		{Topic: "spBv1.0/plant/NBIRTH/edge-1", Payload: sparkplug.Encode(1, u(0), []sparkplug.Metric{{Name: "bdSeq", Datatype: sparkplug.Int64, Value: int64(0)}})},
		{Topic: "spBv1.0/plant/DBIRTH/edge-1/pump-1", Payload: sparkplug.Encode(2, u(1), []sparkplug.Metric{{Name: "flow_lpm", Alias: &one, Datatype: sparkplug.Double, Value: 1.5}})},
	}
	for _, m := range steps {
		if r := sp.Resolve(ctx, m); r.Err != "" {
			t.Fatal(r.Err)
		}
	}
	r := sp.Resolve(ctx, Message{Topic: "spBv1.0/plant/DDATA/edge-1/pump-1", Payload: sparkplug.Encode(3, u(2), []sparkplug.Metric{{Alias: &one, Datatype: sparkplug.Double, Value: 2.5}})})
	if r.Err != "" || r.Device != "plant/edge-1/pump-1" || !strings.Contains(string(r.Body), `"flow_lpm":2.5`) {
		t.Fatalf("%+v %s", r, r.Body)
	}
}
