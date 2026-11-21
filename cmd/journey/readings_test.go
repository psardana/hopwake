package main

import (
	"strings"
	"testing"
	"time"
)

func TestSplitReadings(t *testing.T) {
	t0 := time.Date(2026, 11, 21, 13, 58, 0, 0, time.UTC)
	at := func(s string) time.Time {
		d, err := time.ParseDuration(s)
		if err != nil {
			t.Fatal(err)
		}
		return t0.Add(d)
	}
	// "a@0s b@1s …": a hop and a time after t0.
	hops := func(spec string) []readingHop {
		var out []readingHop
		for _, f := range strings.Fields(spec) {
			h, when, _ := strings.Cut(f, "@")
			out = append(out, readingHop{Hop: h, At: at(when)})
		}
		return out
	}
	shape := func(rs [][]readingHop) string {
		var parts []string
		for _, r := range rs {
			var b strings.Builder
			for _, h := range r {
				b.WriteString(h.Hop)
			}
			parts = append(parts, b.String())
		}
		return strings.Join(parts, " ")
	}
	for _, c := range []struct{ name, hops, want string }{
		{"one reading", "a@0s b@1s c@1s", "abc"},
		{"a hop seen late by a slower tap, in time order", "b@0s c@0s a@1400ms", "bca"},
		{"the device counted again a day later", "a@0s b@1s c@1s a@24h b@24h1s c@24h1s", "abc abc"},
		{"a day later it stopped at the second hop", "a@0s b@1s c@1s a@24h", "abc a"},
		{"restarted after a minute and a half", "a@0s b@1s c@1s a@90s b@91s", "abc ab"},
		{"within the span it is one reading", "a@0s b@1s a@30s b@31s", "abab"},
		{"out of order rows are sorted first", "a@24h a@0s b@1s", "ab a"},
	} {
		if got := shape(splitReadings(hops(c.hops), time.Minute)); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
	if splitReadings(nil, time.Minute) != nil {
		t.Error("readings from no hops")
	}

	rs := splitReadings(hops("a@0s b@1s a@24h b@24h1s a@48h"), time.Minute)
	for _, c := range []struct {
		at   time.Time
		want int
	}{
		{time.Time{}, 2},
		{at("500ms"), 0},
		{at("24h"), 1},
		{at("30h"), 1},
		{at("47h"), 2},
		{at("-1h"), 0},
	} {
		if got := pickReading(rs, c.at); got != c.want {
			t.Errorf("reading at %v: %d, want %d", c.at, got, c.want)
		}
	}
}
