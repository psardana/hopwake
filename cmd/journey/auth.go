package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"github.com/psardana/hopwake/internal/access"
	"github.com/psardana/hopwake/internal/signin"
)

// guard decides who is asking and what they may do (ADR 0032). A request
// carries either a machine token (Authorization: Bearer) or a sign-in
// session cookie; with neither, or without the role a route needs, it is
// refused. Nothing is open by default.
type guard struct {
	access   *access.File
	signin   *signin.Signin // nil: people cannot sign in, machine tokens only
	project  string
	origin   string // scheme://host browsers use; changes must come from it
	provider string // the sign-in provider's name for the button, where known
}

type principalKey struct{}

// newGuard loads the access file and, when an issuer is set, sign-in. The
// service does not start without an access file: nothing is open by default.
func newGuard(ctx context.Context, path string) (*guard, error) {
	if path == "" {
		return nil, errors.New("no access file: set HOPWAKE_ACCESS (ADR 0032); nothing is open without one")
	}
	f, err := access.Load(path)
	if err != nil {
		return nil, err
	}
	g := &guard{access: f}
	cfg, on, err := signin.FromEnv()
	if err != nil {
		return nil, err
	}
	if on {
		cfg.KeepGroup = f.NamesGroup
		if g.signin, err = signin.New(ctx, cfg); err != nil {
			return nil, err
		}
		u, err := url.Parse(cfg.PublicURL)
		if err != nil {
			return nil, err
		}
		g.origin = u.Scheme + "://" + u.Host
		g.provider = providerName(cfg.Issuer)
		log.Printf("sign-in through %s, for %s; groups from %s", cfg.Issuer, cfg.PublicURL, cfg.GroupsFrom)
	} else {
		log.Printf("sign-in is not configured: machine tokens only")
	}
	return g, nil
}

// forProject is the guard of one project.
func (g *guard) forProject(name string) *guard {
	if _, ok := g.access.Projects[name]; !ok {
		log.Printf("access: the access file names no project %s, so nobody may use it", name)
	}
	c := *g
	c.project = name
	return &c
}

// who returns the principal of a request, if it has one.
func (g *guard) who(r *http.Request) (access.Principal, bool) {
	if h := r.Header.Get("Authorization"); h != "" {
		scheme, tok, ok := strings.Cut(h, " ")
		if !ok || !strings.EqualFold(scheme, "Bearer") {
			return access.Principal{}, false
		}
		return g.access.Token(strings.TrimSpace(tok))
	}
	if p, ok := g.signin.Session(r); ok {
		return access.Principal{Person: true, Name: p.User, Groups: p.Groups}, true
	}
	return access.Principal{}, false
}

// need wraps an API handler: the caller must hold one of roles in the project.
func (g *guard) need(h http.HandlerFunc, roles ...access.Role) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p, ok := g.who(r)
		if !ok {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"sign in","login":"/auth/login"}`))
			return
		}
		have := g.access.Roles(p, g.project)
		allowed := false
		for _, need := range roles {
			allowed = allowed || have[need]
		}
		if !allowed {
			http.Error(w, "not allowed", http.StatusForbidden)
			return
		}
		// A change made with a session cookie must come from this site's own
		// page, so another site cannot act with the cookie.
		if p.Person && r.Method != http.MethodGet && r.Method != http.MethodHead && !g.sameOrigin(r) {
			http.Error(w, "changes must come from this site", http.StatusForbidden)
			return
		}
		h(w, r.WithContext(context.WithValue(r.Context(), principalKey{}, p)))
	}
}

func (g *guard) sameOrigin(r *http.Request) bool {
	if o := r.Header.Get("Origin"); o != "" {
		return o == g.origin
	}
	return r.Header.Get("Sec-Fetch-Site") == "same-origin"
}

// page serves the journey view to signed-in people with a role in the project.
func (g *guard) page(h http.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if g.signin == nil {
			http.Error(w, "Sign-in is not configured for this Hopwake (HOPWAKE_OIDC_ISSUER).", http.StatusUnauthorized)
			return
		}
		person, ok := g.signin.Session(r)
		if !ok {
			// Browsers never send the part after #, which names the view
			// (#/device/…): a small page adds it before going to sign in.
			next := "/auth/login?next=" + url.QueryEscape(r.URL.RequestURI())
			serveSmall(w, http.StatusUnauthorized, g.signInHTML(next))
			return
		}
		if len(g.access.Roles(access.Principal{Person: true, Name: person.User, Groups: person.Groups}, g.project)) == 0 {
			serveSmall(w, http.StatusForbidden, notAllowedHTML(person.User, g.project))
			log.Printf("sign-in: %s has no role in %s", person.User, g.project)
			return
		}
		h.ServeHTTP(w, r)
	}
}

// me says who is signed in and what they may do, for the page.
func (g *guard) me(w http.ResponseWriter, r *http.Request) {
	p, ok := g.who(r)
	if !ok {
		http.Error(w, "sign in", http.StatusUnauthorized)
		return
	}
	var roles []string
	for role := range g.access.Roles(p, g.project) {
		roles = append(roles, string(role))
	}
	sort.Strings(roles)
	writeJSON(w, map[string]any{"user": p.Name, "person": p.Person, "project": g.project, "roles": roles})
}

// principal is the caller a guarded handler serves.
func principal(r *http.Request) (access.Principal, bool) {
	p, ok := r.Context().Value(principalKey{}).(access.Principal)
	return p, ok
}
