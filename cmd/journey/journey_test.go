package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/psardana/hopwake/internal/journey"
	"github.com/psardana/hopwake/internal/verdict"
)

func TestMarkMissing(t *testing.T) {
	t0 := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	w := func(key string, minute int, devices ...string) windowRecord {
		s := t0.Add(time.Duration(minute) * time.Minute)
		return windowRecord{Key: key, Start: s, End: s.Add(time.Minute), Devices: devices}
	}
	all := []windowRecord{
		w("site-01", 0, "a", "b"),
		w("site-01", 1, "a", "b"),
		w("site-01", 2, "a"),
		w("site-02", 0, "c"),
		w("site-02", 40, "d"), // c last fed more than the lookback ago
	}
	digest := windowRecord{Key: "site-03", Start: t0, End: t0.Add(time.Minute), Digest: "abc"}
	all = append(all, digest)

	got := markMissing(all, t0.Add(2*time.Minute))
	byKey := map[string][]string{}
	for _, r := range got {
		byKey[r.Key+r.Start.Format("15:04")] = r.Missing
	}
	if m := byKey["site-0112:02"]; len(m) != 1 || m[0] != "b" {
		t.Errorf("site-01 12:02 missing %v, want [b]", m)
	}
	if _, ok := byKey["site-0112:00"]; ok {
		t.Error("a window that ended before from was returned")
	}
	if m := byKey["site-0212:40"]; len(m) != 0 {
		t.Errorf("site-02 12:40 missing %v: c last fed outside the lookback", m)
	}
}

func testServer(t *testing.T) *server {
	t.Helper()
	rules, err := journey.LoadConfig("../../reference/journey-rules.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return &server{rules: rules, grace: 15 * time.Second, span: time.Minute}
}

// Requests that are wrong are turned away before anything reaches the store.
func TestBadRequests(t *testing.T) {
	s := testServer(t)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/devices/{device}", s.device)
	mux.HandleFunc("POST /api/devices/{device}/watch", s.watch)
	mux.HandleFunc("GET /api/journeys/{id}", s.journey)
	mux.HandleFunc("GET /api/windows/{key}/{start}", s.windowDetail)
	for _, c := range []struct{ method, path, body string }{
		{"GET", "/api/devices/bad%20id", ""},
		{"GET", "/api/devices/dev-1?window=999h", ""},
		{"POST", "/api/devices/dev-1/watch", `{"minutes": 100000}`},
		{"POST", "/api/devices/dev-1/watch", `not json`},
		{"GET", "/api/journeys/xyz", ""},
		{"GET", "/api/journeys/0691ea7ca63a802e5d955da45bb21894?at=yesterday", ""},
		{"GET", "/api/windows/site-01/yesterday", ""},
	} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(c.method, c.path, strings.NewReader(c.body)))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s %s: status %d, want 400", c.method, c.path, rec.Code)
		}
	}
}

func TestRouteHelpers(t *testing.T) {
	s := testServer(t)
	if got := s.serviceAfter("mqtt:plant/+/+/telemetry"); got != "bridge" {
		t.Errorf("service after MQTT: %q", got)
	}
	if got := s.serviceAfter("kafka:telemetry.normalized"); got != "recorder" {
		t.Errorf("service after normalized: %q", got)
	}
	if o := s.optional(); len(o) != 1 || o[0] != "hook:api.served" {
		t.Errorf("optional %v", o)
	}
	seen := map[string]time.Time{"mqtt:plant/+/+/telemetry": time.Now(), "kafka:telemetry.dlq": time.Now()}
	if !s.rejectedAfter("kafka:telemetry.raw", seen) {
		t.Error("dead letters after raw not noticed")
	}
	if s.rejectedAfter("mqtt:plant/+/+/telemetry", seen) {
		t.Error("dead letters belong to the normaliser, not the bridge")
	}
}

func TestSilentSinceNamesTheLastReading(t *testing.T) {
	now := time.Date(2026, 11, 21, 6, 10, 0, 0, time.UTC)
	if got := silentSince("SN00000036", now.Add(-20*time.Minute), now); got != "SN00000036: no readings on this channel since 05:50:00 UTC." {
		t.Errorf("%q", got)
	}
	// Older than a day: the date too, so "since 05:50" is not read as today.
	if got := silentSince("SN00000036", now.Add(-50*time.Hour), now); got != "SN00000036: no readings on this channel since 19 November 2026, 04:10 UTC." {
		t.Errorf("%q", got)
	}
}

// A reading one sink sent to its dead-letter topic is rejected on that sink's
// channel only; on another sink's channel, a slow commit is not that reason.
func TestDeadLetterReasonStaysOnItsRoute(t *testing.T) {
	rules, err := journey.LoadConfig("../../reference/sinks/rules.yaml")
	if err != nil {
		t.Fatal(err)
	}
	s := &server{rules: rules, grace: 15 * time.Second, span: time.Minute}
	now := time.Now()
	first := now.Add(-30 * time.Second)
	// Both Connect sinks refused it; the S3 sink's dead letter came last.
	why := "Invalid null value for required FLOAT64 field"
	js := []verdict.Journey{{ID: "j", First: first, Reason: why, RejectedAt: "kafka:readings.dlq.s3",
		Rejections: []verdict.Rejection{{Hop: "kafka:readings.dlq.jdbc", Reason: why}, {Hop: "kafka:readings.dlq.s3", Reason: why}},
		Hops: []verdict.HopTime{{Hop: "kafka:readings", At: first}, {Hop: "kafka:readings.dlq.jdbc", At: first.Add(time.Second)},
			{Hop: "kafka:readings.dlq.s3", At: first.Add(2 * time.Second)}}}}
	routes := map[string]journey.TypedRoute{}
	for _, r := range rules.AllRoutes() {
		routes[r.Name] = r
	}
	if v := s.judge("dev-07", routes["database"], js, now, nil, nil); v.State != verdict.Stopped || v.Rejected != 1 {
		t.Fatalf("database: %+v", v)
	}
	if v := s.judge("dev-07", routes["archive"], js, now, nil, nil); v.State != verdict.Stopped || v.Rejected != 1 {
		t.Fatalf("archive: %+v", v)
	}
	if v := s.judge("dev-07", routes["averages"], js, now, nil, nil); v.Rejected != 0 || strings.Contains(v.Sentence, "rejected") {
		t.Fatalf("averages took the JDBC sink's reason: %+v", v)
	}
	if js[0].Reason == "" {
		t.Fatal("judge changed the caller's journeys")
	}
}
