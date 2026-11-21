package main

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// listTTL is how long a list every tap and hook polls stays cached. Each
// instance polls every 5 seconds; with the cache a fleet of hundreds of
// instances costs one query per list every listTTL, not one per request.
const listTTL = 2 * time.Second

// listCache keeps the polled lists (watches, capture, aliases) of one
// project for listTTL. Starting or stopping a watch clears the lists that
// name watches, so a change shows at the next poll.
type listCache struct {
	mu  sync.Mutex
	ttl time.Duration
	m   map[string]cachedList
}

type cachedList struct {
	body  []byte
	until time.Time
}

// get returns the list's JSON, building it at most once per TTL: callers
// that arrive while it is being built wait for that one build.
func (c *listCache) get(ctx context.Context, key string, now time.Time, build func(context.Context) (any, error)) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.m[key]; ok && now.Before(e.until) {
		return e.body, nil
	}
	v, err := build(ctx)
	if err != nil {
		return nil, err // nothing cached: the next poll asks again
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	b = append(b, '\n')
	if c.m == nil {
		c.m = map[string]cachedList{}
	}
	ttl := c.ttl
	if ttl == 0 {
		ttl = listTTL
	}
	c.m[key] = cachedList{body: b, until: now.Add(ttl)}
	return b, nil
}

// clear drops lists, so the next request builds them again.
func (c *listCache) clear(keys ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range keys {
		delete(c.m, k)
	}
}

// serveList answers a polled list from the cache.
func (s *server) serveList(w http.ResponseWriter, r *http.Request, key string, build func(context.Context) (any, error)) {
	b, err := s.lists.get(r.Context(), key, time.Now(), build)
	if err != nil {
		httpError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(b)
}
