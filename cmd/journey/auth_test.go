package main

import (
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/psardana/hopwake/internal/access"
	"github.com/psardana/hopwake/internal/signin"
)

func testGuard(t *testing.T) (*guard, *signin.Signin) {
	t.Helper()
	f, err := access.Parse([]byte(`
projects:
  north:
    viewers:  [user:viewer@example.org]
    watchers: [user:owner@example.org]
  south:
    viewers: [user:viewer@example.org]
tokens:
  - {name: tap-north, projects: [north], roles: [tap], sha256: "` + access.Sum("tap-north-secret") + `"}
  - {name: tap-south, projects: [south], roles: [tap], sha256: "` + access.Sum("tap-south-secret") + `"}
`))
	if err != nil {
		t.Fatal(err)
	}
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	s, err := signin.SessionsOnly(key, "https://hopwake.example.org")
	if err != nil {
		t.Fatal(err)
	}
	return &guard{access: f, signin: s, project: "north", origin: "https://hopwake.example.org"}, s
}

func cookieFor(t *testing.T, s *signin.Signin, user string) *http.Cookie {
	t.Helper()
	rec := httptest.NewRecorder()
	if err := s.Issue(rec, signin.Person{User: user, Expires: time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	return rec.Result().Cookies()[0]
}

func TestGuardRefusesWithoutTheRole(t *testing.T) {
	g, s := testGuard(t)
	var by string
	ok := func(w http.ResponseWriter, r *http.Request) {
		p, _ := principal(r)
		by = p.Name
		w.WriteHeader(http.StatusNoContent)
	}
	read := g.need(ok, access.Viewer)
	watches := g.need(ok, access.Viewer, access.Tap)
	watch := g.need(ok, access.Watcher)

	type call struct {
		name   string
		h      http.HandlerFunc
		method string
		auth   string
		cookie string
		origin string
		want   int
	}
	for _, c := range []call{
		{"nobody", read, "GET", "", "", "", 401},
		{"wrong scheme", read, "GET", "Basic dGFwOng=", "", "", 401},
		{"unknown token", read, "GET", "Bearer nope", "", "", 401},
		{"tap token reads the watch list", watches, "GET", "Bearer tap-north-secret", "", "", 204},
		{"tap token cannot read the fleet", read, "GET", "Bearer tap-north-secret", "", "", 403},
		{"other project's token", watches, "GET", "Bearer tap-south-secret", "", "", 403},
		{"viewer reads", read, "GET", "", "viewer@example.org", "", 204},
		{"viewer cannot watch", watch, "POST", "", "viewer@example.org", "https://hopwake.example.org", 403},
		{"owner watches from the page", watch, "POST", "", "owner@example.org", "https://hopwake.example.org", 204},
		{"owner's cookie from another site", watch, "POST", "", "owner@example.org", "https://evil.example", 403},
		{"owner's cookie, no origin", watch, "POST", "", "owner@example.org", "", 403},
		{"stranger", read, "GET", "", "stranger@example.org", "", 403},
	} {
		r := httptest.NewRequest(c.method, "/api/x", nil)
		if c.auth != "" {
			r.Header.Set("Authorization", c.auth)
		}
		if c.cookie != "" {
			r.AddCookie(cookieFor(t, s, c.cookie))
		}
		if c.origin != "" {
			r.Header.Set("Origin", c.origin)
		}
		rec := httptest.NewRecorder()
		c.h(rec, r)
		if rec.Code != c.want {
			t.Errorf("%s: %d, want %d", c.name, rec.Code, c.want)
		}
	}
	// The handler sees who asked, from the session, not from anything sent.
	r := httptest.NewRequest("POST", "/api/x", nil)
	r.AddCookie(cookieFor(t, s, "owner@example.org"))
	r.Header.Set("Origin", "https://hopwake.example.org")
	r.Header.Set("X-Hopwake-User", "someone-else")
	watch(httptest.NewRecorder(), r)
	if by != "owner@example.org" {
		t.Errorf("watch recorded by %q", by)
	}
}

func TestPageNeedsASignedInPersonWithARole(t *testing.T) {
	g, s := testGuard(t)
	page := g.page(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	rec := httptest.NewRecorder()
	page(rec, httptest.NewRequest("GET", "/?x=1", nil))
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), "/auth/login?next=%2F%3Fx%3D1") || !strings.Contains(rec.Body.String(), "location.hash") {
		t.Errorf("no session: %d %s", rec.Code, rec.Body)
	}
	for user, want := range map[string]int{"viewer@example.org": 200, "stranger@example.org": 403} {
		r := httptest.NewRequest("GET", "/", nil)
		r.AddCookie(cookieFor(t, s, user))
		rec := httptest.NewRecorder()
		page(rec, r)
		if rec.Code != want {
			t.Errorf("%s: %d", user, rec.Code)
		}
	}
	// A machine token does not open the page.
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("Authorization", "Bearer tap-north-secret")
	rec = httptest.NewRecorder()
	page(rec, r)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("token on the page: %d", rec.Code)
	}
}
