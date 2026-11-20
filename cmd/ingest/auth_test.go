package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/psardana/hopwake/internal/access"
	"github.com/psardana/hopwake/internal/journey"
)

// Only a sender with the writer role in the rules file's project gets spans in.
func TestIngestNeedsAWriterToken(t *testing.T) {
	acc, err := access.Parse([]byte(`
projects: {t: {}, other: {}}
tokens:
  - {name: w, projects: [t], roles: [writer], sha256: "` + access.Sum("writer-t") + `"}
  - {name: tap, projects: [t], roles: [tap], sha256: "` + access.Sum("tap-t") + `"}
  - {name: w-other, projects: [other], roles: [writer], sha256: "` + access.Sum("writer-other") + `"}
`))
	if err != nil {
		t.Fatal(err)
	}
	rules, _ := journey.ParseConfig([]byte("tenant: t\nsources:\n  - {kind: kafka, match: a, device_field: d, seq_field: s}\nroute: [kafka:a]\n"))
	in := &ingester{rules: rules, access: acc}
	for auth, want := range map[string]int{"": 401, "Bearer nope": 401, "Bearer tap-t": 403, "Bearer writer-other": 403, "Bearer writer-t": 400} {
		r := httptest.NewRequest("POST", "/v1/traces", strings.NewReader("not protobuf"))
		if auth != "" {
			r.Header.Set("Authorization", auth)
		}
		rec := httptest.NewRecorder()
		in.serve(rec, r)
		// 400: past the token check, refused only for its body.
		if rec.Code != want {
			t.Errorf("%q: %d, want %d", auth, rec.Code, want)
		}
	}
	_ = http.StatusOK
}
