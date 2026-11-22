package main

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// storageTable is one table's share of the disk: what it holds now and what
// a day adds at the last hour's rate.
type storageTable struct {
	Table   string `json:"table"`
	Bytes   uint64 `json:"bytes"`   // on disk now, compressed
	PerDay  uint64 `json:"per_day"` // what a day adds, at the last hour's rate
	KeepFor string `json:"keep_for"`
	Sampled bool   `json:"sampled"` // shrinks with the tap's sampling
	keep    time.Duration
}

// sampleOption is what the disk would hold if taps sent hop events for one
// reading in N.
type sampleOption struct {
	N      uint64 `json:"n"`
	PerDay uint64 `json:"per_day"`
	Steady uint64 `json:"steady"` // on disk once every table holds its full retention
}

// storageView estimates the store's disk, for every project together, and
// what sampling would save. Hopwake suggests sampling and never turns it on
// by itself.
type storageView struct {
	Tables  []storageTable `json:"tables"`
	PerDay  uint64         `json:"per_day"`
	Steady  uint64         `json:"steady"`
	Sample  uint64         `json:"sample"` // the taps' current one-in-N; 0 when no tap has said
	Options []sampleOption `json:"options"`
	Suggest bool           `json:"suggest"` // large enough that sampling is worth a thought
	At      time.Time      `json:"at"`
}

// storageSuggestAt is the disk, at full retention, from which the fleet page
// suggests sampling.
const storageSuggestAt = 100 << 30

// storageCache keeps the estimate a few minutes: it changes slowly, and
// counting an hour of spans is not free.
type storageCache struct {
	mu   sync.Mutex
	view *storageView
}

func (s *server) storage(w http.ResponseWriter, r *http.Request) {
	v, err := s.storageEstimate(r.Context())
	if err != nil {
		httpError(w, err)
		return
	}
	writeJSON(w, v)
}

func (s *server) storageEstimate(ctx context.Context) (*storageView, error) {
	c := &s.store
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.view != nil && time.Since(c.view.At) < 5*time.Minute {
		return c.view, nil
	}
	raw := s.rawKeep
	if raw <= 0 {
		raw = 24 * time.Hour
	}
	keep := s.maxWindow
	// Each table: how many rows a day adds, from the last hour's (or from
	// as much of it as the store holds, for a store younger than an hour), or
	// for the daily sightings today's; and how long it keeps them.
	perDay := func(table, ts string) string {
		return `SELECT toUInt64(count() * 86400 / greatest(60, dateDiff('second', min(` + ts + `), now()))) FROM ` + table +
			` WHERE ` + ts + ` >= now() - INTERVAL 1 HOUR`
	}
	tables := []struct {
		name, perDayRows string
		keep             time.Duration
		sampled          bool
	}{
		{"otel_traces", perDay("otel_traces", "Timestamp"), raw, true},
		{"otel_traces_trace_id_ts", perDay("otel_traces_trace_id_ts", "Start"), raw, true},
		{"hop_events", perDay("hop_events", "ts"), keep, true},
		{"device_counters", perDay("device_counters", "bucket"), keep, false},
		{"hop_last_seen", `SELECT count() FROM hop_last_seen WHERE day = today()`, keep + 24*time.Hour, false},
	}
	v := &storageView{At: time.Now()}
	for _, t := range tables {
		var bytes, rows uint64
		err := s.db.QueryRow(ctx, `SELECT sum(bytes_on_disk), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = ? AND active`, t.name).Scan(&bytes, &rows)
		if err != nil {
			return nil, fmt.Errorf("reading the tables' sizes from system.parts; the journey service's ClickHouse user needs SELECT on it (deploy/clickhouse-init.sh): %w", err)
		}
		var perDayRows uint64
		if rows > 0 {
			if err := s.db.QueryRow(ctx, t.perDayRows).Scan(&perDayRows); err != nil {
				return nil, fmt.Errorf("%s: %w", t.name, err)
			}
		}
		st := storageTable{Table: t.name, Bytes: bytes, KeepFor: t.keep.String(), Sampled: t.sampled, keep: t.keep}
		if rows > 0 {
			st.PerDay = uint64(float64(perDayRows) * float64(bytes) / float64(rows))
		}
		v.Tables = append(v.Tables, st)
	}
	if err := s.db.QueryRow(ctx, `SELECT toUInt64(max(sample)) FROM tap_health WHERE ts >= now() - INTERVAL 10 MINUTE`).Scan(&v.Sample); err != nil {
		return nil, err
	}
	// What is recorded now, and what one reading in N would record: the
	// sampled tables shrink in proportion, the counters and sightings not.
	for _, t := range v.Tables {
		v.PerDay += t.PerDay
		v.Steady += uint64(float64(t.PerDay) * t.keep.Hours() / 24)
	}
	cur := max(v.Sample, 1)
	for _, n := range []uint64{1, 10, 50} {
		o := sampleOption{N: n}
		for _, t := range v.Tables {
			day := float64(t.PerDay)
			if t.Sampled {
				day = day * float64(cur) / float64(n)
			}
			o.PerDay += uint64(day)
			o.Steady += uint64(day * t.keep.Hours() / 24)
		}
		v.Options = append(v.Options, o)
	}
	v.Suggest = v.Steady >= storageSuggestAt
	c.view = v
	return v, nil
}
