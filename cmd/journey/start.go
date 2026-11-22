package main

import (
	"net/http"
	"strings"
	"time"
)

// startHop is one hop of the project's routes as the first-run walkthrough
// shows it: what reads it, whether readings have arrived there, and whether
// a tap reports from it.
type startHop struct {
	Hop       string     `json:"hop"`
	Kind      string     `json:"kind"`             // mqtt, kafka, kinesis, eventhub, rabbitmq, group: a tap's; hook, device: marked from inside
	Source    string     `json:"source,omitempty"` // the rules file's name for it
	Optional  bool       `json:"optional,omitempty"`
	LastSeen  *time.Time `json:"last_seen,omitempty"` // the newest reading seen there, ever
	TapBeat   *time.Time `json:"tap_beat,omitempty"`  // the newest health report from a tap reading it, in the last hour
	Connected bool       `json:"connected,omitempty"` // that report said the tap was connected
}

// start answers the first-run walkthrough of a project: GET /api/start. It
// looks over the whole retention, not the page's window, so a project that
// once had data never shows the walkthrough again.
func (s *server) start(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	tenant := s.rules.Tenant
	sources := map[string]string{}
	for _, src := range s.rules.Sources {
		sources[src.Kind+":"+src.Match] = src.Name
	}
	optional := map[string]bool{}
	for _, h := range s.optional() {
		optional[h] = true
	}
	var hops []*startHop
	byHop := map[string]*startHop{}
	for _, h := range s.allHops() {
		kind, _, _ := strings.Cut(h, ":")
		sh := &startHop{Hop: h, Kind: kind, Source: sources[h], Optional: optional[h]}
		hops = append(hops, sh)
		byHop[h] = sh
	}

	rows, err := s.db.Query(ctx, `SELECT hop, max(last) FROM hop_last_seen WHERE tenant = ? GROUP BY hop`, tenant)
	if err != nil {
		httpError(w, err)
		return
	}
	for rows.Next() {
		var h string
		var at time.Time
		if err := rows.Scan(&h, &at); err != nil {
			rows.Close()
			httpError(w, err)
			return
		}
		if sh := byHop[h]; sh != nil {
			sh.LastSeen = &at
		}
	}
	rows.Close()

	rows, err = s.db.Query(ctx, `SELECT hop, max(ts), argMax(connected, ts) FROM tap_health
		WHERE tenant = ? AND ts >= now64(9) - INTERVAL 1 HOUR GROUP BY hop`, tenant)
	if err != nil {
		httpError(w, err)
		return
	}
	for rows.Next() {
		var h string
		var at time.Time
		var connected uint8
		if err := rows.Scan(&h, &at, &connected); err != nil {
			rows.Close()
			httpError(w, err)
			return
		}
		if sh := byHop[h]; sh != nil {
			sh.TapBeat, sh.Connected = &at, connected == 1
		}
	}
	rows.Close()

	var devices uint64
	var newest string
	var newestAt time.Time
	if err := s.db.QueryRow(ctx, `SELECT uniqExact(device) FROM hop_last_seen WHERE tenant = ? AND device != ''`, tenant).Scan(&devices); err != nil {
		httpError(w, err)
		return
	}
	if devices > 0 {
		if err := s.db.QueryRow(ctx, `SELECT device, max(last) AS at FROM hop_last_seen WHERE tenant = ? AND device != ''
			GROUP BY device ORDER BY at DESC LIMIT 1`, tenant).Scan(&newest, &newestAt); err != nil {
			httpError(w, err)
			return
		}
	}
	watches, err := s.activeWatches(ctx, "")
	if err != nil {
		httpError(w, err)
		return
	}
	out := map[string]any{"tenant": tenant, "hops": hops, "devices_seen": devices, "expected": len(s.expected), "watching": len(watches)}
	if newest != "" {
		out["newest"] = map[string]any{"device": newest, "at": newestAt}
	}
	writeJSON(w, out)
}
