package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log"
	"net/http"
	"path"
	"strings"
	"time"
)

// Silences keep alerts quiet (HW-111): for devices matching a pattern,
// optionally on one channel, from a time until a time. A silence that starts
// later is a maintenance window. A stop a silence holds back is told once
// the silence ends, if it still lasts; resolves are always told.
const longestSilence = 30 * 24 * time.Hour

type silence struct {
	ID      string    `json:"id"`
	Devices string    `json:"devices"`           // a pattern: SN00000042, SN000000*, plant/edge-2/*, * for all, or a group: plant:P-0142, plant:P-01*
	Channel string    `json:"channel,omitempty"` // empty: every channel
	From    time.Time `json:"from"`
	Until   time.Time `json:"until"`
	By      string    `json:"by"`
	Note    string    `json:"note,omitempty"`
}

// holds says whether the silence keeps a stop of device on channel quiet now.
// groups are the device's groups by name (rules: groups): a pattern that
// starts with one of their names and a colon, such as plant:P-0142, holds
// every device of the groups it matches.
func (sl silence) holds(device string, groups map[string]string, channel string, now time.Time) bool {
	if now.Before(sl.From) || !now.Before(sl.Until) {
		return false
	}
	if sl.Channel != "" && !strings.Contains(", "+channel+", ", ", "+sl.Channel+", ") {
		return false
	}
	if sl.Devices == "*" {
		return true
	}
	if name, pat, ok := strings.Cut(sl.Devices, ":"); ok {
		if v, in := groups[name]; in {
			ok, err := path.Match(pat, v)
			return err == nil && ok
		}
	}
	ok, err := path.Match(sl.Devices, device)
	return err == nil && ok
}

// activeSilences are the project's silences that have not ended. An ended
// silence never comes back, so any row that ends it counts, even one written
// in the same millisecond as the silence.
func (s *server) activeSilences(ctx context.Context, now time.Time) ([]silence, error) {
	if s.db == nil {
		return nil, nil
	}
	rows, err := s.db.Query(ctx, `
		SELECT id, argMax(devices, at), argMax(channel, at), argMax(start, at), argMax(until, at), argMax(by, at), argMax(note, at)
		FROM silences WHERE tenant = ?
		GROUP BY id HAVING max(removed) = 0 AND argMax(until, at) > ?
		ORDER BY argMax(start, at)`, s.rules.Tenant, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []silence{}
	for rows.Next() {
		var sl silence
		if err := rows.Scan(&sl.ID, &sl.Devices, &sl.Channel, &sl.From, &sl.Until, &sl.By, &sl.Note); err != nil {
			return nil, err
		}
		out = append(out, sl)
	}
	return out, rows.Err()
}

// silences lists the silences that have not ended, current and planned.
func (s *server) silences(w http.ResponseWriter, r *http.Request) {
	list, err := s.activeSilences(r.Context(), time.Now())
	if err != nil {
		httpError(w, err)
		return
	}
	writeJSON(w, list)
}

// silence adds one: {"devices": "SN00000042", "channel": "", "minutes": 60,
// "from": "2026-11-22T02:00:00Z", "note": "firmware rollout"}.
func (s *server) silence(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Devices string    `json:"devices"`
		Channel string    `json:"channel"`
		Minutes int       `json:"minutes"`
		From    time.Time `json:"from"`
		Note    string    `json:"note"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body); err != nil {
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	now := time.Now()
	if body.Devices == "" {
		http.Error(w, "devices: a device or a pattern (* for all)", http.StatusBadRequest)
		return
	}
	if _, err := path.Match(body.Devices, ""); err != nil {
		http.Error(w, "devices: not a pattern", http.StatusBadRequest)
		return
	}
	if body.Minutes <= 0 {
		body.Minutes = 60
	}
	if body.From.IsZero() || body.From.Before(now) {
		body.From = now
	}
	d := min(time.Duration(body.Minutes)*time.Minute, longestSilence)
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	sl := silence{ID: hex.EncodeToString(b), Devices: body.Devices, Channel: body.Channel, From: body.From, Until: body.From.Add(d), By: who(r), Note: body.Note}
	if len(sl.Note) > 200 {
		sl.Note = sl.Note[:200]
	}
	if err := s.writeSilence(r.Context(), sl, false); err != nil {
		httpError(w, err)
		return
	}
	log.Printf("silence %s: %s %s from %s until %s by %s (%s)", sl.ID, sl.Devices, sl.Channel, sl.From.Format(time.RFC3339), sl.Until.Format(time.RFC3339), sl.By, sl.Note)
	writeJSON(w, sl)
}

// unsilence ends a silence now.
func (s *server) unsilence(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	list, err := s.activeSilences(r.Context(), time.Now())
	if err != nil {
		httpError(w, err)
		return
	}
	for _, sl := range list {
		if sl.ID == id {
			sl.By = who(r)
			if err := s.writeSilence(r.Context(), sl, true); err != nil {
				httpError(w, err)
				return
			}
			log.Printf("silence %s ended by %s", id, sl.By)
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}
	http.Error(w, "no such silence", http.StatusNotFound)
}

func (s *server) writeSilence(ctx context.Context, sl silence, removed bool) error {
	r := uint8(0)
	if removed {
		r = 1
	}
	return s.db.Exec(ctx, `INSERT INTO silences (tenant, id, devices, channel, start, until, by, note, removed, at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		s.rules.Tenant, sl.ID, sl.Devices, sl.Channel, sl.From, sl.Until, sl.By, sl.Note, r, time.Now())
}

// who names the caller for the record: the person, or the token.
func who(r *http.Request) string {
	if p, ok := principal(r); ok {
		if !p.Person {
			return "token:" + p.Name
		}
		return p.Name
	}
	return "unknown"
}
