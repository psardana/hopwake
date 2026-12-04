package protodec

import (
	"bytes"
	"encoding/json"
	"testing"
)

const kinds = `syntax = "proto2";
package bench.v1;
import "google/protobuf/timestamp.proto";
enum State { IDLE = 0; RUNNING = 4; }
message Group {
  optional google.protobuf.Timestamp at = 1;
  optional double home_wh = 2;
  optional float cell_v = 3;
  optional sint32 current_a = 4;
  optional State state = 5;
}
message Measurement {
  required google.protobuf.Timestamp measured_at = 1;
  optional string serial = 2;
  optional uint64 system_id = 3;
  optional int32 offset = 4;
  optional bool on_grid = 5;
  optional bytes raw = 6;
  optional fixed64 counter = 7;
  optional sfixed32 delta = 8;
  optional Group main = 9;
  optional Group spare = 10;
  repeated Group cells = 11;
}
`

const doc = `{"measured_at": "2026-11-19T10:00:00.250Z", "serial": "EMS0000042", "system_id": 100042,
 "offset": -7, "on_grid": true, "raw": "AQID", "counter": 18446744073709551615, "delta": -3,
 "main": {"at": "2026-11-19T10:00:01Z", "home_wh": 12.5, "cell_v": 3.3, "current_a": -8, "state": "RUNNING"},
 "cells": [{"home_wh": 1}]}`

// Every path Scan reads gives what a lookup on Decode's JSON gives.
func TestScanAgreesWithDecode(t *testing.T) {
	d := load(t, map[string]string{"m.proto": kinds})
	bin, err := d.Encode("bench.v1.Measurement", []byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	res, err := d.Decode("bench.v1.Measurement", bin)
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(bytes.NewReader(res.JSON))
	dec.UseNumber()
	var body map[string]any
	if err := dec.Decode(&body); err != nil {
		t.Fatal(err)
	}
	lookup := func(path string) (any, bool) {
		var cur any = body
		for _, p := range splitDots(path) {
			m, ok := cur.(map[string]any)
			if !ok {
				return nil, false
			}
			if cur, ok = m[p]; !ok {
				return nil, false
			}
		}
		return cur, true
	}
	paths := []string{"serial", "system_id", "offset", "on_grid", "raw", "counter", "delta",
		"main.home_wh", "main.cell_v", "main.current_a", "main.state"}
	got, err := d.Scan("bench.v1.Measurement", bin, paths...)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range paths {
		want, ok := lookup(p)
		if !ok {
			t.Fatalf("%s: not in the decoded JSON", p)
		}
		if got[p] != want {
			t.Errorf("%s: scan %#v, decode %#v", p, got[p], want)
		}
	}
	// Timestamps come as RFC 3339; Decode's JSON may write the fraction differently.
	if got, _ := d.Scan("bench.v1.Measurement", bin, "measured_at", "main.at"); got["measured_at"] != "2026-11-19T10:00:00.25Z" || got["main.at"] != "2026-11-19T10:00:01Z" {
		t.Errorf("timestamps: %#v", got)
	}
}

// Paths Scan cannot answer are left out, so the caller decodes in full.
func TestScanLeavesOutWhatItCannotRead(t *testing.T) {
	d := load(t, map[string]string{"m.proto": kinds})
	bin, err := d.Encode("bench.v1.Measurement", []byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	got, err := d.Scan("bench.v1.Measurement", bin, "spare.home_wh", "cells.home_wh", "main", "nope", "serial.x")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Errorf("want nothing, got %#v", got)
	}
	if _, err := d.Scan("bench.v1.Other", bin, "serial"); err != ErrUnknownType {
		t.Errorf("unknown type: %v", err)
	}
	if got, _ := d.Scan("bench.v1.Measurement", []byte{0xff, 0xff}, "serial"); len(got) != 0 {
		t.Errorf("malformed bytes: %#v", got)
	}
}

func splitDots(s string) []string {
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '.' {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	return append(out, s[start:])
}
