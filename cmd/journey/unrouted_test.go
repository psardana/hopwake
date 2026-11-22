package main

import (
	"testing"
	"time"

	"github.com/psardana/hopwake/internal/journey"
)

// A type no route covers is reported once, with its devices and hops; types
// a route covers, and counters, are not.
func TestUnroutedTypes(t *testing.T) {
	rules, err := journey.ParseConfig([]byte(`
tenant: t
sources:
  - {kind: kafka, match: up, device_field: d, seq_field: s, type_from: MessageType}
routes:
  - name: measurements
    types: [telemetry.measurements]
    steps: [{hop: "kafka:up"}]
ignore_types: [telemetry.heartbeat]
`))
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC)
	typed := map[string]map[string]map[string]time.Time{
		"a": {"telemetry.measurements.v2": {"kafka:up": at}, "telemetry.diagnostics": {"kafka:up": at}, "telemetry.heartbeat.v1": {"kafka:up": at}, counterType: {"kafka:up": at}},
		"b": {"telemetry.diagnostics": {"kafka:up": at.Add(time.Minute)}},
	}
	got := unroutedTypes(rules, typed)
	if len(got) != 1 || got[0].Type != "telemetry.diagnostics" || got[0].Devices != 2 || len(got[0].Hops) != 1 || !got[0].Last.Equal(at.Add(time.Minute)) {
		t.Fatalf("%+v", got)
	}
	untyped, _ := journey.ParseConfig([]byte("tenant: t\nsources:\n  - {kind: kafka, match: up, device_field: d, seq_field: s}\nroute: [kafka:up]\n"))
	if got := unroutedTypes(untyped, typed); len(got) != 0 {
		t.Fatalf("an untyped route covers every type: %+v", got)
	}
}
