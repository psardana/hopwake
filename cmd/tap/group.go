package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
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

	mu       sync.Mutex
	read     map[topicPart][]readRecord // what the tap read, oldest first
	readTo   map[topicPart]int64        // the offset after the newest record the tap read
	trimmed  map[topicPart]int64        // the offset after the newest record let go to stay within keep
	done     map[groupPart]int64        // the committed offset already handled
	rejected map[string]map[string]time.Time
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
	return &groupFollower{groups: groups, keep: keep, read: map[topicPart][]readRecord{}, readTo: map[topicPart]int64{},
		trimmed: map[topicPart]int64{}, done: map[groupPart]int64{}, rejected: map[string]map[string]time.Time{}}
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
	g.mu.Lock()
	defer g.mu.Unlock()
	k := topicPart{topic, part}
	rs := append(g.read[k], r)
	if n := len(rs) - g.keep; n > 0 {
		g.trimmed[k] = rs[n-1].offset + 1
		rs = append(rs[:0:0], rs[n:]...)
	}
	g.read[k] = rs
	g.readTo[k] = max(g.readTo[k], r.offset+1)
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
		prev, ok := g.done[k]
		if !ok {
			g.done[k] = c.offset
			continue
		}
		to := c.offset
		if read := g.readTo[k.topicPart]; to > read {
			to = max(prev, read)
		}
		g.done[k] = to
		if to <= prev {
			continue
		}
		groupHop := "group:" + c.group
		if t := g.trimmed[k.topicPart]; t > prev {
			missed[groupHop] += min(t, to) - prev
		}
		for _, r := range g.read[k.topicPart] {
			if r.offset < prev || r.offset >= to {
				continue
			}
			if _, no := g.rejected[groupHop][r.jid]; no {
				continue
			}
			out = append(out, reached{hop: groupHop, topic: c.topic, readRecord: r})
		}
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
