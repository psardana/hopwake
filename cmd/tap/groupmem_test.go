package main

import (
	"fmt"
	"runtime"
	"testing"
)

// TestGroupKeepMemory reports what the records kept for group hops cost per
// partition, to size TAP_GROUP_KEEP. Run with -v.
func TestGroupKeepMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("measures memory")
	}
	const keep = 200_000
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	g := newGroupFollower(map[string][]string{"sink": {"readings"}}, keep)
	for i := range keep {
		g.remember("readings", 0, readRecord{offset: int64(i), jid: fmt.Sprintf("%032x", i), device: fmt.Sprintf("SN%08d", i%5000), seq: uint64(i), msgType: "telemetry.measurements.Measurement"})
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	per := float64(after.HeapAlloc-before.HeapAlloc) / keep
	t.Logf("%d records: %.0f MB, %.0f bytes a record", keep, float64(after.HeapAlloc-before.HeapAlloc)/1e6, per)
	runtime.KeepAlive(g)
}
