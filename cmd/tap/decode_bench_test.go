package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/psardana/hopwake/internal/journey"
	"github.com/psardana/hopwake/internal/protodec"
)

// A nested measurement like an energy controller's: its own time and three
// groups of readings, each with a time of its own.
const benchProto = `syntax = "proto2";
package bench.v1;
import "google/protobuf/timestamp.proto";
message Totals { optional google.protobuf.Timestamp at = 1; optional uint32 state = 2;
  optional double home_wh = 3; optional double solar_wh = 4; optional double import_wh = 5;
  optional double export_wh = 6; optional double charge_wh = 7; optional double discharge_wh = 8; }
message Battery { optional google.protobuf.Timestamp at = 1; optional double current_a = 2;
  optional double voltage_v = 3; optional double level_pct = 4; }
message Temps { optional google.protobuf.Timestamp at = 1; optional double battery_c = 2; optional double case_c = 3; }
message Measurement { required google.protobuf.Timestamp measured_at = 1;
  optional Totals totals = 2; optional Battery battery = 3; optional Temps temps = 4; }
`

const benchDoc = `{"measured_at": "2026-11-19T10:00:05Z",
 "totals": {"at": "2026-11-19T10:00:05Z", "state": 4, "home_wh": 1532.5, "solar_wh": 2210.25, "import_wh": 12.5,
   "export_wh": 840.75, "charge_wh": 410.5, "discharge_wh": 120.25},
 "battery": {"at": "2026-11-19T10:00:05Z", "current_a": -3.2, "voltage_v": 51.4, "level_pct": 67.5},
 "temps": {"at": "2026-11-19T10:00:05Z", "battery_c": 24.5, "case_c": 28.1}}`

func benchSetup(b *testing.B) (*protodec.Decoder, []byte, journey.Rule) {
	dir := b.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "m.proto"), []byte(benchProto), 0o600); err != nil {
		b.Fatal(err)
	}
	d, err := protodec.Load(dir)
	if err != nil {
		b.Fatal(err)
	}
	payload, err := d.Encode("bench.v1.Measurement", []byte(benchDoc))
	if err != nil {
		b.Fatal(err)
	}
	rule := journey.Rule{Tenant: "rig", TopicPattern: "fleet/{device}/up", TimeField: "measured_at", TimePrecision: time.Second}
	return d, payload, rule
}

const benchType = "bench.v1.Measurement"

var benchMeta = journey.Meta{Type: benchType}

// What every reading cost before: decode to JSON with its shape, then read the
// key from the JSON.
func BenchmarkDecodeThenKey(b *testing.B) {
	d, payload, rule := benchSetup(b)
	b.ReportAllocs()
	for b.Loop() {
		res, err := d.Decode(benchType, payload)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := rule.ExtractMeta("fleet/EMS0000042/up", res.JSON, benchMeta); err != nil {
			b.Fatal(err)
		}
	}
}

// A reading sampling drops: numbered from the wire bytes only.
func BenchmarkScanKey(b *testing.B) {
	d, payload, rule := benchSetup(b)
	b.ReportAllocs()
	for b.Loop() {
		f, err := d.Scan(benchType, payload, rule.Paths()...)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := rule.ExtractFields("fleet/EMS0000042/up", f, benchMeta); err != nil {
			b.Fatal(err)
		}
	}
}

// A reading that is recorded but whose content nothing reads.
func BenchmarkScanKeyAndCheck(b *testing.B) {
	d, payload, rule := benchSetup(b)
	b.ReportAllocs()
	for b.Loop() {
		f, err := d.Scan(benchType, payload, rule.Paths()...)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := rule.ExtractFields("fleet/EMS0000042/up", f, benchMeta); err != nil {
			b.Fatal(err)
		}
		if _, err := d.Check(benchType, payload); err != nil {
			b.Fatal(err)
		}
	}
}
