package main

import (
	"testing"
	"time"

	"github.com/psardana/hopwake/internal/verdict"
)

func TestQuietSince(t *testing.T) {
	now := time.Date(2026, 11, 19, 12, 56, 0, 0, time.UTC)
	last := now.Add(-3 * time.Minute)
	js := []verdict.Journey{{First: last, Hops: []verdict.HopTime{{Hop: "mqtt", At: last}, {Hop: "wallbox", At: last.Add(17 * time.Millisecond)}}}}
	ok := verdict.Verdict{State: verdict.OK}

	// Every reading in the window arrived, then nothing for three minutes.
	v := quietSince("WB1", ok, js, now, time.Minute, nil, 15*time.Second)
	if v.State != verdict.Silent || v.Since == nil || !v.Since.Equal(last.Add(17*time.Millisecond)) {
		t.Fatalf("want silent since the last hop, got %+v", v)
	}
	// Within the channel's allowance it stays healthy.
	if v := quietSince("WB1", ok, js, now, 5*time.Minute, nil, 15*time.Second); v.State != verdict.OK {
		t.Fatalf("want ok, got %s", v.State)
	}
	// The tap not watching the first hop since before then: unsure.
	b := &verdict.Blind{Hop: "mqtt", From: now.Add(-4 * time.Minute), To: now, Away: true}
	if v := quietSince("WB1", ok, js, now, time.Minute, b, 15*time.Second); v.State != verdict.Unsure {
		t.Fatalf("want unsure while the tap is away, got %s", v.State)
	}
}
