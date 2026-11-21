package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestListCacheBuildsOncePerTTL(t *testing.T) {
	var c listCache
	builds := 0
	build := func(context.Context) (any, error) { builds++; return []int{builds}, nil }
	t0 := time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC)
	ctx := context.Background()
	for i := 0; i < 100; i++ { // a hundred instances polling within a second
		if _, err := c.get(ctx, "capture", t0.Add(time.Duration(i)*10*time.Millisecond), build); err != nil {
			t.Fatal(err)
		}
	}
	if builds != 1 {
		t.Fatalf("%d builds within the TTL, want 1", builds)
	}
	if b, _ := c.get(ctx, "capture", t0.Add(listTTL), build); string(b) != "[2]\n" || builds != 2 {
		t.Fatalf("after the TTL: %q, %d builds", b, builds)
	}
	// A watch started or stopped clears it at once.
	c.clear("capture")
	if b, _ := c.get(ctx, "capture", t0.Add(listTTL+time.Millisecond), build); string(b) != "[3]\n" {
		t.Fatalf("after clear: %q", b)
	}
	// Lists are cached apart.
	if b, _ := c.get(ctx, "aliases", t0.Add(listTTL+time.Millisecond), build); string(b) != "[4]\n" {
		t.Fatalf("another list: %q", b)
	}
}

func TestListCacheKeepsNoFailure(t *testing.T) {
	var c listCache
	t0 := time.Now()
	fail := func(context.Context) (any, error) { return nil, errors.New("clickhouse away") }
	if _, err := c.get(context.Background(), "aliases", t0, fail); err == nil {
		t.Fatal("no error")
	}
	ok := func(context.Context) (any, error) { return []string{}, nil }
	if b, err := c.get(context.Background(), "aliases", t0, ok); err != nil || string(b) != "[]\n" {
		t.Fatalf("a failure was cached: %q %v", b, err)
	}
}
