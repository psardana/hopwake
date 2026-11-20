package capture

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

// List is a hook's copy of the journey service's capture list (ADR 0035):
// the project's redact list and the devices watched now. Until the first
// list arrives nothing is watched, so a hook that cannot reach Hopwake sends
// no payloads.
type List struct {
	url   string
	token string

	mu     sync.RWMutex
	known  bool
	redact []string
	until  map[string]time.Time
}

// NewList follows base + "/api/capture" until ctx ends, sending token as a
// bearer token when it is set.
func NewList(ctx context.Context, base, token string, every time.Duration) *List {
	l := &List{url: strings.TrimRight(base, "/") + "/api/capture", token: token, until: map[string]time.Time{}}
	go l.follow(ctx, every)
	return l
}

// Watching reports whether the device's payloads may be sent now.
func (l *List) Watching(device string, now time.Time) bool {
	if l == nil {
		return false
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	t, ok := l.until[device]
	return l.known && ok && now.Before(t)
}

// Prepare redacts a payload of a watched device with the project's list;
// ok is false when the device is not watched now or the payload is not a
// JSON object.
func (l *List) Prepare(device string, payload []byte, now time.Time) (string, bool) {
	if !l.Watching(device, now) {
		return "", false
	}
	l.mu.RLock()
	redact := l.redact
	l.mu.RUnlock()
	return PrepareWhole(payload, redact)
}

// Set replaces the list, for tests and for the follower.
func (l *List) Set(redact []string, until map[string]time.Time) {
	l.mu.Lock()
	l.known, l.redact, l.until = true, redact, until
	l.mu.Unlock()
}

func (l *List) follow(ctx context.Context, every time.Duration) {
	client := &http.Client{Timeout: 3 * time.Second}
	last := -1
	for {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, l.url, nil)
		if l.token != "" {
			req.Header.Set("Authorization", "Bearer "+l.token)
		}
		if resp, err := client.Do(req); err == nil {
			var body struct {
				Redact  []string `json:"redact"`
				Watches []struct {
					Device string    `json:"device"`
					Until  time.Time `json:"until"`
				} `json:"watches"`
			}
			if resp.StatusCode == http.StatusOK && json.NewDecoder(resp.Body).Decode(&body) == nil && body.Redact != nil {
				m := make(map[string]time.Time, len(body.Watches))
				for _, w := range body.Watches {
					m[w.Device] = w.Until
				}
				l.Set(body.Redact, m)
				if len(m) != last {
					log.Printf("capture list: %d devices watched", len(m))
					last = len(m)
				}
			}
			resp.Body.Close()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}
