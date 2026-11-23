package main

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/psardana/hopwake/internal/journey"
)

func TestStoreRowsReadLikeReadings(t *testing.T) {
	at := time.Date(2026, 11, 22, 3, 10, 0, 0, time.UTC)
	seq, dev := int64(1683), "dev-05"
	for name, row := range map[string]map[string]any{
		"database/sql": {"device": []byte("dev-05"), "seq": int64(1683), "at": at},
		"kusto":        {"device": &dev, "seq": &seq, "at": &at},
	} {
		f := fieldsOf(row)
		if f["seq"] != json.Number("1683") || f["device"] != "dev-05" || f["at"] != "2026-11-22T03:10:00Z" {
			t.Fatalf("%s: %#v", name, f)
		}
		c, err := journey.ParseConfig([]byte("tenant: x\nsources:\n  - {kind: store, match: w, device_field: device, seq_field: seq, store: {driver: postgres, dsn_env: X, query: 'SELECT 1 WHERE {from} < {to}'}}\n"))
		if err != nil {
			t.Fatal(err)
		}
		k, err := c.RuleOf(c.Sources[0]).ExtractFields("", f, journey.Meta{})
		if err != nil || k.Device != "dev-05" || k.Seq != 1683 {
			t.Fatalf("%s: %+v %v", name, k, err)
		}
	}
}

func TestOPCUANodeNames(t *testing.T) {
	for id, want := range map[string]string{"ns=3;s=SlowUInt1": "SlowUInt1", "ns=2;i=1001": "1001", "i=85": "85", "s=Pump.Speed": "Pump.Speed"} {
		if got := journey.NodeName(id); got != want {
			t.Errorf("%s: %q, want %q", id, got, want)
		}
	}
}

// A BigQuery store's connection string is its project, or key=value pairs
// naming the project, the dataset's location and an emulator's endpoint.
func TestBigQueryDSN(t *testing.T) {
	d, err := parseBigQueryDSN("hopwake")
	if err != nil || d != (bigQueryDSN{project: "hopwake"}) {
		t.Fatalf("%+v %v", d, err)
	}
	d, err = parseBigQueryDSN("project=hopwake-local; location=europe-west3;endpoint=http://bigquery:9050")
	if err != nil || d != (bigQueryDSN{"hopwake-local", "europe-west3", "http://bigquery:9050"}) {
		t.Fatalf("%+v %v", d, err)
	}
	for _, bad := range []string{"location=eu", "project=p;user=me", "project=p;oops"} {
		if _, err := parseBigQueryDSN(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
