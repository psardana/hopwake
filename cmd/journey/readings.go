package main

import (
	"sort"
	"time"
)

// A device that starts counting again when it restarts gives a sequence
// number, and with it a journey ID, again: without a boot field, the same ID
// then names readings from different days. The journey view splits them as
// the device's list of readings does (verdict.Assemble): a hop more than the
// journey span after a reading's first hop starts a new reading.

type readingHop struct {
	Device  string    `json:"device"`
	Seq     uint64    `json:"seq"`
	Hop     string    `json:"hop"`
	Op      string    `json:"op"`
	At      time.Time `json:"at"`
	Bytes   uint32    `json:"bytes"`
	Reason  string    `json:"reason,omitempty"`
	Payload string    `json:"payload,omitempty"` // watched devices only
}

// splitReadings splits one journey ID's hops into readings, oldest first.
func splitReadings(hops []readingHop, span time.Duration) [][]readingHop {
	sort.SliceStable(hops, func(i, j int) bool { return hops[i].At.Before(hops[j].At) })
	var out [][]readingHop
	for _, h := range hops {
		if n := len(out); n == 0 || h.At.Sub(out[n-1][0].At) > span {
			out = append(out, nil)
		}
		out[len(out)-1] = append(out[len(out)-1], h)
	}
	return out
}

// pickReading returns the reading under way at, or the newest without one.
func pickReading(readings [][]readingHop, at time.Time) int {
	if at.IsZero() {
		return len(readings) - 1
	}
	best, bestD := 0, time.Duration(1<<62)
	for i, r := range readings {
		from, to := r[0].At, r[len(r)-1].At
		var d time.Duration
		switch {
		case at.Before(from):
			d = from.Sub(at)
		case at.After(to):
			d = at.Sub(to)
		}
		if d < bestD {
			best, bestD = i, d
		}
	}
	return best
}
