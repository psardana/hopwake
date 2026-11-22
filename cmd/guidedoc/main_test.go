package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

const rules = `tenant: t
sources:
  - name: one
    kind: mqtt
    match: fleet/+/telemetry
    device_from_topic: fleet/{device}/telemetry
  # a comment between entries
  - {name: stored, kind: hook, match: latest.stored}
  - {name: stored too, kind: hook, match: latest.stored.copy}
routes:
  - name: r
`

func TestRuleLinesQuoteTheSourceAsWritten(t *testing.T) {
	got, err := ruleLines(rules, "mqtt:fleet/+/telemetry")
	if err != nil || got != "  - name: one\n    kind: mqtt\n    match: fleet/+/telemetry\n    device_from_topic: fleet/{device}/telemetry\n" {
		t.Fatalf("%q %v", got, err)
	}
	// A match that is the start of another is not that other.
	if got, err := ruleLines(rules, "hook:latest.stored"); err != nil || !strings.Contains(got, "name: stored,") {
		t.Fatalf("%q %v", got, err)
	}
	if _, err := ruleLines(rules, "kafka:nowhere"); err == nil {
		t.Fatal("found a source that is not there")
	}
}

func TestRenderFillsBlocksAndKeepsTheProse(t *testing.T) {
	t0 := time.Date(2026, 11, 21, 6, 0, 0, 0, time.UTC)
	c := Capture{Tenant: "t", Precision: "1s", CapturedAt: t0, Journey: CapturedJourney{ID: "abc", Device: "d1", MessageType: "m", Time: "2026-11-21T06:00:00Z",
		Hops: []Hop{{Hop: "mqtt:fleet/+/telemetry", Label: "MQTT", Op: "receive", At: t0, Payload: json.RawMessage(`{"a":1}`)},
			{Hop: "hook:latest.stored", Label: "Latest readings", Via: "svc", Op: "store", At: t0.Add(21 * time.Millisecond), Payload: json.RawMessage(`{"b":2}`)}}},
		Verdicts: []Verdict{{Device: "d1", State: "ok", Sentence: "d1: readings reach every hop."}, {Device: "d2", State: "stopped", Sentence: "d2: stops | here."}}}
	src := "Intro.\n\n<!-- guide:payload hop=hook:latest.stored -->\nold text\n<!-- /guide -->\n\nMiddle.\n\n<!-- guide:hops -->\n<!-- /guide -->\n\n<!-- guide:verdicts -->\n<!-- /guide -->\n\n<!-- guide:screenshot name=fleet alt=\"The fleet page\" -->\n<!-- /guide -->\nEnd.\n"
	out, err := render(src, c, rules, "s")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Intro.\n\n", "```json\n{\n  \"b\": 2\n}\n```\n<!-- /guide -->", "\nMiddle.\n", "| 2 | Latest readings (`hook:latest.stored`) | hook in svc | store | 21 ms |",
		"| `d2` | stopped | d2: stops \\| here. |", `srcset="img/s-fleet-dark.png"`, `alt="The fleet page"`, "End.\n"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in\n%s", want, out)
		}
	}
	if strings.Contains(out, "old text") {
		t.Error("the old block content was kept")
	}
	// Rendering twice changes nothing: check compares against this.
	again, _ := render(out, c, rules, "s")
	if again != out {
		t.Error("render is not stable")
	}
	if _, err := render("<!-- guide:payload hop=hook:none -->\n<!-- /guide -->\n", c, rules, "s"); err == nil {
		t.Error("a block with no captured value rendered")
	}
}
