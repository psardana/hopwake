package main

import (
	"testing"
	"time"
)

func TestGroupHopFollowsCommittedOffsets(t *testing.T) {
	g := newGroupFollower(map[string][]string{"connect-jdbc-sink": {"readings"}}, 3)
	if !g.follows("readings") || g.follows("other") {
		t.Fatal("follows the wrong topics")
	}
	for off := int64(10); off < 15; off++ {
		g.remember("readings", 0, readRecord{offset: off, jid: string(rune('a' + off - 10)), device: "dev-01", seq: uint64(off)})
	}
	// Only the last 3 are kept: offsets 12, 13, 14.
	if got := g.advance([]committed{{"connect-jdbc-sink", "readings", 0, 11}}); len(got) != 0 {
		t.Fatalf("the first offsets seen only set where to start: %+v", got)
	}
	g.reject("group:connect-jdbc-sink", "d", time.Now()) // offset 13 went to the dead-letter topic
	got := g.advance([]committed{{"connect-jdbc-sink", "readings", 0, 14}})
	if len(got) != 1 || got[0].offset != 12 || got[0].hop != "group:connect-jdbc-sink" || got[0].topic != "readings" {
		t.Fatalf("%+v", got)
	}
	if got := g.advance([]committed{{"connect-jdbc-sink", "readings", 0, 14}}); len(got) != 0 {
		t.Fatalf("an offset that did not move reached nothing: %+v", got)
	}
	if got := g.advance([]committed{{"connect-jdbc-sink", "readings", 0, 15}}); len(got) != 1 || got[0].offset != 14 {
		t.Fatalf("%+v", got)
	}
	// Another partition starts on its own.
	if got := g.advance([]committed{{"connect-jdbc-sink", "readings", 1, 100}}); len(got) != 0 {
		t.Fatalf("%+v", got)
	}
}
