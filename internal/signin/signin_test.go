package signin

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"
)

// provider is a small OIDC provider: discovery, keys, an authorize step that
// remembers the nonce and PKCE challenge, and a token endpoint that checks the
// verifier before it signs an ID token.
type provider struct {
	srv      *httptest.Server
	key      *rsa.PrivateKey
	mu       sync.Mutex
	nonce    string
	chal     string
	email    string
	verified bool
	extra    map[string]any // claims to add; a nil value removes one
}

func newProvider(t *testing.T) *provider {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	p := &provider{key: key, email: "owner@example.org", verified: true}
	mux := http.NewServeMux()
	p.srv = httptest.NewServer(mux)
	iss := p.srv.URL
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"issuer": iss, "authorization_endpoint": iss + "/authorize", "token_endpoint": iss + "/token",
			"jwks_uri": iss + "/keys", "id_token_signing_alg_values_supported": []string{"RS256"}})
	})
	mux.HandleFunc("/keys", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "k1", Algorithm: "RS256", Use: "sig"}}})
	})
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		sum := sha256.Sum256([]byte(r.Form.Get("code_verifier")))
		p.mu.Lock()
		ok := r.Form.Get("code") == "good-code" && base64.RawURLEncoding.EncodeToString(sum[:]) == p.chal
		claims := map[string]any{"iss": iss, "sub": "u1", "aud": "hopwake", "exp": time.Now().Add(time.Hour).Unix(), "iat": time.Now().Unix(),
			"nonce": p.nonce, "email": p.email, "email_verified": p.verified, "groups": []string{"ops"}}
		for k, v := range p.extra {
			if v == nil {
				delete(claims, k)
			} else {
				claims[k] = v
			}
		}
		p.mu.Unlock()
		if !ok {
			http.Error(w, `{"error":"invalid_grant"}`, http.StatusBadRequest)
			return
		}
		signer, _ := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, (&jose.SignerOptions{}).WithHeader("kid", "k1"))
		b, _ := json.Marshal(claims)
		jws, _ := signer.Sign(b)
		idt, _ := jws.CompactSerialize()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "a", "token_type": "Bearer", "id_token": idt, "expires_in": 3600})
	})
	t.Cleanup(p.srv.Close)
	return p
}

// authorize stands in for the person signing in at the provider: it keeps the
// nonce and challenge from the redirect and returns the callback URL.
func (p *provider) authorize(t *testing.T, location string) string {
	t.Helper()
	u, err := url.Parse(location)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	if q.Get("code_challenge_method") != "S256" || q.Get("code_challenge") == "" {
		t.Fatalf("no PKCE in %s", location)
	}
	p.mu.Lock()
	p.nonce, p.chal = q.Get("nonce"), q.Get("code_challenge")
	p.mu.Unlock()
	return "/auth/callback?code=good-code&state=" + url.QueryEscape(q.Get("state"))
}

func signin(t *testing.T, p *provider) (*Signin, *http.ServeMux) {
	t.Helper()
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	s, err := New(context.Background(), Config{Issuer: p.srv.URL, ClientID: "hopwake", ClientSecret: "s", PublicURL: "http://localhost:8090",
		SessionKey: key, UserClaim: "email", GroupsClaim: "groups"})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	s.Routes(mux)
	return s, mux
}

// flow runs a sign-in and returns the callback's response.
func flow(t *testing.T, mux *http.ServeMux, p *provider, next string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("GET", "/auth/login?next="+url.QueryEscape(next), nil))
	if rec.Code != http.StatusFound {
		t.Fatalf("login: %d", rec.Code)
	}
	cb := httptest.NewRequest("GET", p.authorize(t, rec.Header().Get("Location")), nil)
	for _, c := range rec.Result().Cookies() {
		cb.AddCookie(c)
	}
	out := httptest.NewRecorder()
	mux.ServeHTTP(out, cb)
	return out
}

func sessionOf(rec *httptest.ResponseRecorder) *http.Request {
	r := httptest.NewRequest("GET", "/api/fleet", nil)
	for _, c := range rec.Result().Cookies() {
		if c.Name == sessionCookie && c.MaxAge > 0 {
			r.AddCookie(c)
		}
	}
	return r
}

func TestSignInEndToEnd(t *testing.T) {
	p := newProvider(t)
	s, mux := signin(t, p)
	rec := flow(t, mux, p, "/#/device/dev-1")
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != "/#/device/dev-1" {
		t.Fatalf("callback: %d %s %s", rec.Code, rec.Header().Get("Location"), rec.Body)
	}
	person, ok := s.Session(sessionOf(rec))
	if !ok || person.User != "owner@example.org" || len(person.Groups) != 1 || person.Groups[0] != "ops" {
		t.Fatalf("session: %+v %v", person, ok)
	}
	// A cookie changed by one character, or moved to another name, opens nothing.
	r := sessionOf(rec)
	c, _ := r.Cookie(sessionCookie)
	bad := httptest.NewRequest("GET", "/", nil)
	// Change a character in the middle, always to a different one (a fixed
	// replacement would leave a cookie that already holds it unchanged).
	v := []byte(c.Value)
	if i := len(v) / 2; v[i] == 'A' {
		v[i] = 'B'
	} else {
		v[i] = 'A'
	}
	bad.AddCookie(&http.Cookie{Name: sessionCookie, Value: string(v)})
	if _, ok := s.Session(bad); ok {
		t.Error("tampered cookie accepted")
	}
	moved := httptest.NewRequest("GET", "/", nil)
	moved.AddCookie(&http.Cookie{Name: loginCookie, Value: c.Value})
	var pend pending
	if s.readCookie(moved, loginCookie, &pend) == nil {
		t.Error("a session cookie opened as a login cookie")
	}
}

// Two sign-ins started together, as from two tabs or several requests asked
// to sign in at once, each finish: neither overwrites the other's state.
func TestParallelSignInsBothFinish(t *testing.T) {
	p := newProvider(t)
	_, mux := signin(t, p)
	start := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest("GET", "/auth/login?next=%2F", nil))
		if rec.Code != http.StatusFound {
			t.Fatalf("login: %d", rec.Code)
		}
		return rec
	}
	first, second := start(), start()
	// The browser keeps one cookie per name, the later replacing the
	// earlier; the provider answers the first sign-in.
	jar := map[string]*http.Cookie{}
	for _, rec := range []*httptest.ResponseRecorder{first, second} {
		for _, c := range rec.Result().Cookies() {
			jar[c.Name] = c
		}
	}
	cb := httptest.NewRequest("GET", p.authorize(t, first.Header().Get("Location")), nil)
	for _, c := range jar {
		cb.AddCookie(c)
	}
	out := httptest.NewRecorder()
	mux.ServeHTTP(out, cb)
	if out.Code >= 400 {
		t.Fatalf("first sign-in refused: %d %s", out.Code, out.Body.String())
	}
	found := false
	for _, c := range out.Result().Cookies() {
		if c.Name == sessionCookie && c.MaxAge > 0 {
			found = true
		}
	}
	if !found {
		t.Fatal("no session after the first of two sign-ins")
	}
}

func TestSignInRefusals(t *testing.T) {
	p := newProvider(t)
	_, mux := signin(t, p)

	p.verified = false
	if rec := flow(t, mux, p, "/"); rec.Code != http.StatusForbidden {
		t.Errorf("unverified e-mail: %d", rec.Code)
	}
	p.verified = true

	// The callback without the login cookie, or with another state, fails.
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("GET", "/auth/callback?code=good-code&state=x", nil))
	if rec.Code != http.StatusBadRequest {
		t.Errorf("no login cookie: %d", rec.Code)
	}
	login := httptest.NewRecorder()
	mux.ServeHTTP(login, httptest.NewRequest("GET", "/auth/login", nil))
	p.authorize(t, login.Header().Get("Location"))
	cb := httptest.NewRequest("GET", "/auth/callback?code=good-code&state=someone-elses", nil)
	for _, c := range login.Result().Cookies() {
		cb.AddCookie(c)
	}
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, cb)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("other state: %d", rec.Code)
	}
}

func TestRedirectAfterSignInStaysOnSite(t *testing.T) {
	for in, want := range map[string]string{"/#/fleet": "/#/fleet", "https://evil.example": "/", "//evil.example": "/", "/\\evil": "/", "": "/"} {
		if got := safeNext(in); got != want {
			t.Errorf("%q: %q", in, got)
		}
	}
}

func TestBackchannelRewritesOnlyIssuerCalls(t *testing.T) {
	var seen []string
	rt := rewrite{from: "http://localhost:5556/dex", to: "http://dex:5556/dex", next: roundTrip(func(r *http.Request) (*http.Response, error) {
		seen = append(seen, r.URL.String())
		return &http.Response{StatusCode: 200, Body: http.NoBody, Request: r}, nil
	})}
	for _, u := range []string{"http://localhost:5556/dex/keys", "https://example.org/other"} {
		r, _ := http.NewRequest("GET", u, nil)
		_, _ = rt.RoundTrip(r)
	}
	if strings.Join(seen, " ") != "http://dex:5556/dex/keys https://example.org/other" {
		t.Errorf("%v", seen)
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
