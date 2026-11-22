package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/psardana/hopwake/internal/hop"
	"github.com/psardana/hopwake/internal/journey"
)

// groupFollower follows consumer groups that read a topic the tap reads too,
// such as a Kafka Connect sink or a Flink job, where no hook fits. A reading
// reached a group when the group's committed offset passed the record it came
// in. The tap keeps the records it read, by partition and offset, for a
// while, and asks Kafka for each group's committed offsets; it needs only
// describe rights on the groups.
type groupFollower struct {
	groups map[string][]string // group → the topics it is followed on
	keep   int                 // records kept per partition

	partsMu sync.RWMutex
	parts   map[topicPart]*partRecords // what the tap read, per partition

	mu       sync.Mutex // done and rejected
	done     map[groupPart]int64
	rejected map[string]map[string]time.Time
}

// partRecords is what the tap read in one partition, oldest first, behind its
// own lock, so reading one partition never waits on another. Records let go
// to stay within keep are dropped from the front in batches: the slice is
// compacted once a quarter of keep has been let go, so each record costs a
// constant amount of work however large keep is, and memory stays under
// 1.25 times keep.
type partRecords struct {
	mu      sync.Mutex
	recs    []readRecord // recs[start:] are kept
	start   int
	readTo  int64 // the offset after the newest record the tap read
	trimmed int64 // the offset after the newest record let go to stay within keep
}

func (p *partRecords) kept() []readRecord { return p.recs[p.start:] }

func (g *groupFollower) part(k topicPart, create bool) *partRecords {
	g.partsMu.RLock()
	p := g.parts[k]
	g.partsMu.RUnlock()
	if p != nil || !create {
		return p
	}
	g.partsMu.Lock()
	defer g.partsMu.Unlock()
	if p = g.parts[k]; p == nil {
		p = &partRecords{}
		g.parts[k] = p
	}
	return p
}

type topicPart struct {
	topic string
	part  int32
}

type groupPart struct {
	group string
	topicPart
}

// readRecord is one record the tap read: enough to mark its reading at a
// group's hop later.
type readRecord struct {
	offset  int64
	jid     string
	corr    hop.Correlation
	device  string
	seq     uint64
	msgType string
}

// reached is a reading that reached a group's hop.
type reached struct {
	hop   string
	topic string
	readRecord
}

func newGroupFollower(groups map[string][]string, keep int) *groupFollower {
	return &groupFollower{groups: groups, keep: keep, parts: map[topicPart]*partRecords{},
		done: map[groupPart]int64{}, rejected: map[string]map[string]time.Time{}}
}

// follows reports whether some group is followed on topic.
func (g *groupFollower) follows(topic string) bool {
	for _, ts := range g.groups {
		for _, t := range ts {
			if t == topic {
				return true
			}
		}
	}
	return false
}

// remember keeps a record the tap read from a followed topic.
func (g *groupFollower) remember(topic string, part int32, r readRecord) {
	p := g.part(topicPart{topic, part}, true)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recs = append(p.recs, r)
	if n := len(p.recs) - p.start - g.keep; n > 0 {
		p.start += n
		p.trimmed = p.recs[p.start-1].offset + 1
		if p.start >= max(g.keep/4, 1) {
			p.recs = append(make([]readRecord, 0, g.keep+g.keep/4), p.kept()...)
			p.start = 0
		}
	}
	p.readTo = max(p.readTo, r.offset+1)
}

// reject notes that a dead letter named a reading for a group's hop: the
// group's offset passes it, but it never reached the group.
func (g *groupFollower) reject(groupHop, jid string, now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	m := g.rejected[groupHop]
	if m == nil {
		m = map[string]time.Time{}
		g.rejected[groupHop] = m
	}
	m[jid] = now
	for id, at := range m {
		if now.Sub(at) > 10*time.Minute {
			delete(m, id)
		}
	}
}

// committed is one group's committed offset in one partition.
type committed struct {
	group  string
	topic  string
	part   int32
	offset int64
}

// fetch asks Kafka for a group's committed offsets in the topics it is
// followed on.
func fetchCommitted(ctx context.Context, r kmsg.Requestor, group string, topics []string) ([]committed, error) {
	// No topics in the request means every topic the group committed in: a
	// topic named without partitions would mean none of its partitions.
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = group
	g := kmsg.NewOffsetFetchRequestGroup()
	g.Group = group
	req.Groups = []kmsg.OffsetFetchRequestGroup{g}
	follow := map[string]bool{}
	for _, t := range topics {
		follow[t] = true
	}
	resp, err := req.RequestWith(ctx, r)
	if err != nil {
		return nil, err
	}
	var out []committed
	add := func(topic string, part int32, offset int64, code int16) {
		if follow[topic] && code == 0 && offset >= 0 {
			out = append(out, committed{group, topic, part, offset})
		}
	}
	if err := kerr.ErrorForCode(resp.ErrorCode); err != nil {
		return nil, err
	}
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			add(t.Topic, p.Partition, p.Offset, p.ErrorCode)
		}
	}
	for _, rg := range resp.Groups {
		if err := kerr.ErrorForCode(rg.ErrorCode); err != nil {
			return nil, err
		}
		for _, t := range rg.Topics {
			for _, p := range t.Partitions {
				add(t.Topic, p.Partition, p.Offset, p.ErrorCode)
			}
		}
	}
	return out, nil
}

// advance takes a group's committed offsets and returns the readings that
// reached its hop since the last call, and per group hop how many records
// the group committed past that the tap had already let go of (keep too
// small for how far the group lags), so they count as the tap's own misses,
// not as readings the sink lost. The first offsets seen for a partition only
// set where to start: what the group did before the tap read along is not
// known. A group ahead of the tap is followed only as far as the tap has
// read; the rest waits for a later call.
func (g *groupFollower) advance(cs []committed) ([]reached, map[string]int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []reached
	missed := map[string]int64{}
	for _, c := range cs {
		k := groupPart{c.group, topicPart{c.topic, c.part}}
		p := g.part(k.topicPart, true)
		p.mu.Lock()
		prev, ok := g.done[k]
		if !ok {
			g.done[k] = c.offset
			p.mu.Unlock()
			continue
		}
		to := c.offset
		if to > p.readTo {
			to = max(prev, p.readTo)
		}
		g.done[k] = to
		if to <= prev {
			p.mu.Unlock()
			continue
		}
		groupHop := "group:" + c.group
		if p.trimmed > prev {
			missed[groupHop] += min(p.trimmed, to) - prev
		}
		// Offsets only grow within a partition: find the first record at or
		// past prev, then take records until to.
		kept := p.kept()
		i := sort.Search(len(kept), func(i int) bool { return kept[i].offset >= prev })
		for ; i < len(kept) && kept[i].offset < to; i++ {
			r := kept[i]
			if _, no := g.rejected[groupHop][r.jid]; no {
				continue
			}
			out = append(out, reached{hop: groupHop, topic: c.topic, readRecord: r})
		}
		p.mu.Unlock()
	}
	return out, missed
}

// recordAt is where a Kafka record sat: its partition and offset.
type recordAt struct {
	part   int32
	offset int64
}

// followGroups asks Kafka for every followed group's committed offsets every
// period and hands each reading that reached a group to onReached. up says
// whether the last round could read every group's offsets.
func followGroups(ctx context.Context, g *groupFollower, r kmsg.Requestor, every time.Duration, up *atomic.Bool, onReached func(reached), onMissed func(groupHop string, n int64)) {
	t := time.NewTicker(every)
	defer t.Stop()
	failing := map[string]bool{}
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		ok := true
		for group, topics := range g.groups {
			cs, err := fetchCommitted(ctx, r, group, topics)
			if err != nil {
				ok = false
				if !failing[group] && ctx.Err() == nil {
					log.Printf("kafka: cannot read group %s's committed offsets: %v; check the tap's describe right on it", group, err)
				}
				failing[group] = true
				continue
			}
			delete(failing, group)
			reached, missed := g.advance(cs)
			for _, x := range reached {
				onReached(x)
			}
			for groupHop, n := range missed {
				onMissed(groupHop, n)
			}
		}
		up.Store(ok)
	}
}

// verifier checks a sink's store before Hopwake believes the sink's commit:
// the group's hop is reached only once the store has the reading. It asks
// with a read-only query, a few at a time; when the store cannot be asked,
// the commit is believed, as before.
type verifier struct {
	hop     string
	pool    *pgxpool.Pool
	ask     func(ctx context.Context, device string, seq uint64) error // nil: found; pgx.ErrNoRows: not there
	slots   chan struct{}
	tries   int
	wait    time.Duration
	failing atomic.Bool
}

func newVerifier(ctx context.Context, hop string, v *journey.Verify) (*verifier, error) {
	dsn := os.Getenv(v.PostgresEnv)
	if dsn == "" {
		return nil, fmt.Errorf("%s is empty", v.PostgresEnv)
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	ask := func(ctx context.Context, device string, seq uint64) error {
		var one any
		return pool.QueryRow(ctx, v.Query, device, int64(seq)).Scan(&one)
	}
	return &verifier{hop: hop, pool: pool, ask: ask, slots: make(chan struct{}, 256), tries: 3, wait: 5 * time.Second}, nil
}

// check looks the reading up and calls done with whether the store has it,
// after a few tries for a sink that writes a little after it commits. It
// returns false, and checks nothing, when too many checks are under way.
func (v *verifier) check(ctx context.Context, device string, seq uint64, done func(found bool)) bool {
	select {
	case v.slots <- struct{}{}:
	default:
		return false
	}
	go func() {
		defer func() { <-v.slots }()
		for try := 1; ; try++ {
			err := v.ask(ctx, device, seq)
			switch {
			case err == nil:
				v.failing.Store(false)
				done(true)
				return
			case errors.Is(err, pgx.ErrNoRows):
				if try >= v.tries {
					done(false)
					return
				}
			default:
				if ctx.Err() != nil {
					return
				}
				if !v.failing.Swap(true) {
					log.Printf("%s: cannot check the store (%v); believing the sink's commits until it can", v.hop, err)
				}
				done(true)
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(v.wait):
			}
		}
	}()
	return true
}
