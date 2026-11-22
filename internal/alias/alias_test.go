package alias

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestResolverFollowsTheList(t *testing.T) {
	// The list is served only to the bearer of the token (ADR 0032).
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tap-secret" {
			http.Error(w, "sign in", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`[{"kind":"assetId","value":"100042","device":"SN00000042"}]`))
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := NewResolver(ctx, srv.URL, "tap-secret", 10*time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for {
		if d, ok := r.Device("assetId", "100042"); ok {
			if d != "SN00000042" {
				t.Fatalf("got %s", d)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("never resolved")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, ok := r.Device("assetId", "999"); ok {
		t.Fatal("resolved an unknown alias")
	}
	if k, v, ok := Parse("assetId:100042"); !ok || k != "assetId" || v != "100042" {
		t.Fatal("parse")
	}
}
