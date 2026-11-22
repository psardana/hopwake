package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/psardana/hopwake/internal/journey"
)

// natsReader reads NATS beside the pipeline's own subscribers, from now on.
//
// A nats source is a core subject: the tap subscribes to it, with no queue
// group, so it gets a copy of every message and takes none from the
// pipeline's subscribers or queue groups. It sees what was published, whether
// or not anything kept it.
//
// A jetstream source is a stream: the tap reads what the stream stored,
// through a consumer of its own that acks nothing, so it holds no message
// back and takes none from the pipeline's consumers. The consumer has a fixed
// name (TAP_NATS_NAME, "hopwake-tap" unless set), so the tap's rights can
// name it: it needs the consumer API for that one name on each stream it
// reads, and no other consumer's. After a disconnect it carries on from the
// last message it read, as far as the stream still holds it.
type natsReader struct {
	url, creds, name string
	core             []journey.Source
	streams          []journey.Source
	pending          int // messages a core subscription may hold before NATS drops them for the tap
	observe          func(src journey.Source, subject string, body []byte, header func(string) string, delay time.Duration)
	missed           func(hop string, n int)
	up               *atomic.Bool

	mu   sync.Mutex
	last map[int]uint64 // the last stream sequence read, per jetstream source
}

func (r *natsReader) run(ctx context.Context) {
	r.last = map[int]uint64{}
	for ctx.Err() == nil {
		err := r.session(ctx)
		r.up.Store(false)
		if ctx.Err() != nil {
			return
		}
		log.Printf("nats: %v; connecting again", err)
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
}

func (r *natsReader) session(ctx context.Context) error {
	closed := make(chan struct{})
	opts := []nats.Option{
		nats.Name("hopwake-tap"),
		// Replies come back on the tap's own inbox prefix, so its subscribe
		// rights can stay on the watched subjects and _INBOX_hopwake.>.
		nats.CustomInboxPrefix("_INBOX_hopwake"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2 * time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			r.up.Store(false)
			if err != nil {
				log.Printf("nats: disconnected: %v", err)
			}
		}),
		nats.ReconnectHandler(func(*nats.Conn) { r.up.Store(true) }),
		nats.ClosedHandler(func(*nats.Conn) { close(closed) }),
		nats.ErrorHandler(func(_ *nats.Conn, s *nats.Subscription, err error) {
			if errors.Is(err, nats.ErrSlowConsumer) && s != nil {
				return // counted below from the subscription's dropped count
			}
			log.Printf("nats: %v", err)
		}),
	}
	if r.creds != "" {
		opts = append(opts, nats.UserCredentials(r.creds))
	}
	nc, err := nats.Connect(r.url, opts...)
	if err != nil {
		return err
	}
	defer func() {
		nc.Close()
		<-closed
	}()

	type watched struct {
		sub     *nats.Subscription
		hop     string
		dropped int
	}
	var subs []*watched
	var names []string
	for _, s := range r.core {
		s := s
		sub, err := nc.Subscribe(s.Match, func(m *nats.Msg) {
			r.observe(s, m.Subject, m.Data, headerOf(m.Header), 0)
		})
		if err != nil {
			return fmt.Errorf("subscribing to %s: %w; check the tap's subscribe right on it", s.Match, err)
		}
		if err := sub.SetPendingLimits(r.pending, -1); err != nil {
			return err
		}
		subs = append(subs, &watched{sub: sub, hop: s.HopName()})
		names = append(names, s.Match)
	}
	// A refused subscription shows up as an asynchronous error; make the
	// server answer before calling the session up.
	if err := nc.FlushTimeout(10 * time.Second); err != nil {
		return err
	}
	if err := nc.LastError(); err != nil {
		return err
	}

	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	failed := make(chan error, len(r.streams))
	if len(r.streams) > 0 {
		js, err := jetstream.New(nc)
		if err != nil {
			return err
		}
		used := map[string]int{}
		for i, s := range r.streams {
			name := r.name
			if used[s.Match]++; used[s.Match] > 1 {
				name = fmt.Sprintf("%s-%d", r.name, used[s.Match])
			}
			names = append(names, "stream "+s.Match+" (consumer "+name+")")
			go func(i int, s journey.Source, name string) {
				for sctx.Err() == nil {
					err := r.readStream(sctx, js, i, s, name)
					if sctx.Err() != nil {
						return
					}
					if errors.Is(err, errDenied) {
						failed <- err
						return
					}
					log.Printf("nats: stream %s: %v; reading it again", s.Match, err)
					select {
					case <-sctx.Done():
					case <-time.After(2 * time.Second):
					}
				}
			}(i, s, name)
		}
	}
	r.up.Store(true)
	log.Printf("nats: watching %s", strings.Join(names, ", "))

	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-closed:
			return errors.New("connection closed")
		case err := <-failed:
			return err
		case <-tick.C:
			// What NATS dropped because the tap fell behind is what it missed.
			for _, w := range subs {
				if d, err := w.sub.Dropped(); err == nil && d > w.dropped {
					r.missed(w.hop, d-w.dropped)
					w.dropped = d
				}
			}
		}
	}
}

var errDenied = errors.New("permission denied")

// readStream reads one stream through the tap's consumer until it fails.
func (r *natsReader) readStream(ctx context.Context, js jetstream.JetStream, i int, s journey.Source, name string) error {
	// A consumer left from before cannot change where it starts; make it anew.
	if err := js.DeleteConsumer(ctx, s.Match, name); err != nil && !errors.Is(err, jetstream.ErrConsumerNotFound) {
		if denied(err) {
			return fmt.Errorf("stream %s: %w for consumer %s; check the tap's rights on $JS.API.CONSUMER.*.%s.%s", s.Match, errDenied, name, s.Match, name)
		}
		if !errors.Is(err, jetstream.ErrStreamNotFound) {
			log.Printf("nats: stream %s: removing the tap's old consumer: %v", s.Match, err)
		}
	}
	cfg := jetstream.ConsumerConfig{
		Name:              name,
		Description:       "Hopwake's tap: reads, acks nothing",
		AckPolicy:         jetstream.AckNonePolicy,
		DeliverPolicy:     jetstream.DeliverNewPolicy,
		InactiveThreshold: 2 * time.Minute,
		MemoryStorage:     true,
		Replicas:          1,
	}
	if s.Subject != "" {
		cfg.FilterSubject = s.Subject
	}
	r.mu.Lock()
	if last := r.last[i]; last > 0 {
		cfg.DeliverPolicy, cfg.OptStartSeq = jetstream.DeliverByStartSequencePolicy, last+1
	}
	r.mu.Unlock()
	cons, err := js.CreateConsumer(ctx, s.Match, cfg)
	if err != nil {
		if denied(err) {
			return fmt.Errorf("stream %s: %w creating consumer %s; check the tap's rights on $JS.API.CONSUMER.CREATE.%s.%s", s.Match, errDenied, name, s.Match, name)
		}
		return err
	}
	it, err := cons.Messages(jetstream.PullMaxMessages(1000))
	if err != nil {
		return err
	}
	defer it.Stop()
	go func() {
		<-ctx.Done()
		it.Stop()
	}()
	var consumed uint64
	for {
		m, err := it.Next()
		if err != nil {
			return err
		}
		meta, err := m.Metadata()
		if err != nil {
			continue
		}
		if consumed > 0 && meta.Sequence.Consumer != consumed+1 {
			// A message went missing on the way: read again from the last one.
			return fmt.Errorf("a gap after stream sequence %d", r.lastOf(i))
		}
		consumed = meta.Sequence.Consumer
		r.mu.Lock()
		r.last[i] = meta.Sequence.Stream
		r.mu.Unlock()
		r.observe(s, m.Subject(), m.Data(), headerOf(m.Headers()), time.Since(meta.Timestamp))
	}
}

func (r *natsReader) lastOf(i int) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.last[i]
}

func denied(err error) bool {
	return err != nil && (errors.Is(err, nats.ErrPermissionViolation) || strings.Contains(strings.ToLower(err.Error()), "permission"))
}

func headerOf(h nats.Header) func(string) string {
	return func(name string) string {
		if h == nil {
			return ""
		}
		return h.Get(name)
	}
}
