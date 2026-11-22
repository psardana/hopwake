package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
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
	if got, _ := g.advance([]committed{{"connect-jdbc-sink", "readings", 0, 11}}); len(got) != 0 {
		t.Fatalf("the first offsets seen only set where to start: %+v", got)
	}
	g.reject("group:connect-jdbc-sink", "d", time.Now()) // offset 13 went to the dead-letter topic
	got, missed := g.advance([]committed{{"connect-jdbc-sink", "readings", 0, 14}})
	if len(got) != 1 || got[0].offset != 12 || got[0].hop != "group:connect-jdbc-sink" || got[0].topic != "readings" {
		t.Fatalf("%+v", got)
	}
	if missed["group:connect-jdbc-sink"] != 1 {
		t.Fatalf("offset 11 was let go before the group passed it: %v, want 1 missed", missed)
	}
	if got, _ := g.advance([]committed{{"connect-jdbc-sink", "readings", 0, 14}}); len(got) != 0 {
		t.Fatalf("an offset that did not move reached nothing: %+v", got)
	}
	if got, _ := g.advance([]committed{{"connect-jdbc-sink", "readings", 0, 15}}); len(got) != 1 || got[0].offset != 14 {
		t.Fatalf("%+v", got)
	}
	// Another partition starts on its own.
	if got, _ := g.advance([]committed{{"connect-jdbc-sink", "readings", 1, 100}}); len(got) != 0 {
		t.Fatalf("%+v", got)
	}
}

func TestVerifierBelievesOnlyWhatTheStoreHas(t *testing.T) {
	asked := map[uint64]int{}
	var mu sync.Mutex
	v := &verifier{hop: "group:connect-jdbc-sink", slots: make(chan struct{}, 4), tries: 3, wait: time.Millisecond,
		ask: func(_ context.Context, _ string, seq uint64) error {
			mu.Lock()
			defer mu.Unlock()
			asked[seq]++
			switch {
			case seq == 1, seq == 2 && asked[seq] == 2: // there, or written a little after the commit
				return nil
			case seq == 4:
				return errors.New("connection refused")
			}
			return pgx.ErrNoRows
		}}
	got := map[uint64]bool{}
	var wg sync.WaitGroup
	for seq := uint64(1); seq <= 4; seq++ {
		wg.Add(1)
		if !v.check(context.Background(), "dev-07", seq, func(found bool) { mu.Lock(); got[seq] = found; mu.Unlock(); wg.Done() }) {
			t.Fatal("no room to check")
		}
	}
	wg.Wait()
	if !got[1] || !got[2] || got[3] || !got[4] {
		t.Fatalf("found %v: 1 and 2 are written, 3 never, and a store that cannot be asked is believed (4)", got)
	}
	if asked[3] != 3 {
		t.Fatalf("asked %d times about a missing reading, want 3", asked[3])
	}
}

// A group ahead of the tap is followed as far as the tap has read; the
// readings after that reach the hop once the tap has read them.
func TestGroupAheadOfTheTapWaitsForIt(t *testing.T) {
	g := newGroupFollower(map[string][]string{"flink-minute": {"readings"}}, 100)
	g.remember("readings", 0, readRecord{offset: 0, jid: "a"})
	g.advance([]committed{{"flink-minute", "readings", 0, 1}})
	g.remember("readings", 0, readRecord{offset: 1, jid: "b"})
	got, _ := g.advance([]committed{{"flink-minute", "readings", 0, 3}}) // the group is past offset 2 the tap has not read
	if len(got) != 1 || got[0].jid != "b" {
		t.Fatalf("%+v", got)
	}
	g.remember("readings", 0, readRecord{offset: 2, jid: "c"})
	if got, missed := g.advance([]committed{{"flink-minute", "readings", 0, 3}}); len(got) != 1 || got[0].jid != "c" || len(missed) != 0 {
		t.Fatalf("%+v %v: offset 2 reaches the hop once the tap has read it", got, missed)
	}
}

func TestGroupTrimsAcrossCompactions(t *testing.T) {
	// keep 10: after 100 records only 90..99 are kept, whatever compactions
	// happened on the way; a group that commits past what was let go counts
	// those as the tap's misses, and still reaches the kept ones.
	g := newGroupFollower(map[string][]string{"sink": {"readings"}}, 10)
	g.advance([]committed{{"sink", "readings", 0, 85}})
	for off := int64(0); off < 100; off++ {
		g.remember("readings", 0, readRecord{offset: off, jid: fmt.Sprint(off)})
	}
	got, missed := g.advance([]committed{{"sink", "readings", 0, 95}})
	if missed["group:sink"] != 5 || len(got) != 5 || got[0].offset != 90 || got[4].offset != 94 {
		t.Fatalf("missed %v, reached %v", missed, got)
	}
	if got, _ := g.advance([]committed{{"sink", "readings", 0, 100}}); len(got) != 5 || got[0].offset != 95 {
		t.Fatalf("reached %v", got)
	}
}
