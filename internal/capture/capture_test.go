package capture

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestPrepare(t *testing.T) {
	got, ok := Prepare([]byte(`{"device_id":"d","owner":{"email":"a@b.c","site":"x"},"readings":[{"gps":"1,2"},{"gps":"3,4"}],"seq":1}`),
		[]string{"owner.email", "readings.gps", "not.there"})
	want := `{"device_id":"d","owner":{"email":"‹redacted›","site":"x"},"readings":[{"gps":"‹redacted›"},{"gps":"‹redacted›"}],"seq":1}`
	if !ok || got != want {
		t.Fatalf("got %s", got)
	}
	if _, ok := Prepare([]byte{0x01, 0x02}, nil); ok {
		t.Fatal("binary payload captured")
	}
}

func TestListFollowsTheCaptureList(t *testing.T) {
	// The list is served only to the bearer of the token (ADR 0032).
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/capture" || r.Header.Get("Authorization") != "Bearer tap-secret" {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		until := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
		_, _ = w.Write([]byte(`{"redact":["owner.email"],"watches":[{"device":"d1","until":"` + until + `"},{"device":"d2","until":"2020-01-01T00:00:00Z"}]}`))
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l := NewList(ctx, srv.URL+"/", "tap-secret", 10*time.Millisecond)
	if _, ok := l.Prepare("d1", []byte(`{"a":1}`), time.Now()); ok {
		t.Fatal("a payload sent before the list arrived")
	}
	deadline := time.Now().Add(2 * time.Second)
	for !l.Watching("d1", time.Now()) {
		if time.Now().After(deadline) {
			t.Fatal("d1 never watched")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if l.Watching("d2", time.Now()) || l.Watching("d3", time.Now()) {
		t.Fatal("a device watched whose watch ended, or never began")
	}
	if got, ok := l.Prepare("d1", []byte(`{"owner":{"email":"x@example.org"},"a":1}`), time.Now()); !ok || got != `{"a":1,"owner":{"email":"‹redacted›"}}` {
		t.Fatalf("got %s %v", got, ok)
	}
	if _, ok := l.Prepare("d1", []byte(`{"a":1}`), time.Now().Add(2*time.Hour)); ok {
		t.Fatal("a payload sent after the watch ended")
	}
	var nilList *List
	if nilList.Watching("d1", time.Now()) {
		t.Fatal("a hook without Hopwake's API watches")
	}
}
