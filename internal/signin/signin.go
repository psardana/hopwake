// Package signin signs people in through any OpenID Connect provider
// (ADR 0032): the authorization code flow with PKCE, then a session cookie,
// signed and encrypted with a key of the service's own.
//
// Settings, from the environment:
//
//	HOPWAKE_OIDC_ISSUER        the provider's issuer URL, as browsers reach it
//	HOPWAKE_OIDC_CLIENT_ID     this service's client ID at the provider
//	HOPWAKE_OIDC_CLIENT_SECRET its secret
//	HOPWAKE_PUBLIC_URL         where browsers reach this service; the redirect
//	                           URL is <it>/auth/callback
//	HOPWAKE_SESSION_KEY        32 random bytes, base64, to seal session cookies
//	HOPWAKE_OIDC_USER_CLAIM    the claim that names a person (default email,
//	                           which must then be verified)
//	HOPWAKE_OIDC_GROUPS_CLAIM  the claim holding groups (default groups)
//	HOPWAKE_OIDC_GROUPS        how groups are found: claim, entra or google
//	                           (see groups.go)
//	HOPWAKE_GOOGLE_GROUPS_KEY  for google: a service account key with the
//	                           Groups Reader role
//	HOPWAKE_OIDC_SCOPES        extra scopes besides openid, email and profile
//	HOPWAKE_OIDC_BACKCHANNEL   another base URL for the issuer, for this
//	                           service's own calls (discovery, keys, tokens),
//	                           when it cannot reach the issuer the way browsers
//	                           do, as with a provider in the same Compose file
package signin

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

// SessionLength is how long a sign-in lasts; then the person signs in again.
const SessionLength = 8 * time.Hour

const (
	sessionCookie = "hopwake_session"
	loginCookie   = "hopwake_login"
)

// Person is who a session belongs to.
type Person struct {
	User    string    `json:"u"`
	Groups  []string  `json:"g,omitempty"`
	Expires time.Time `json:"e"`
}

// Config is what sign-in needs.
type Config struct {
	Issuer, ClientID, ClientSecret string
	PublicURL                      string
	SessionKey                     []byte
	UserClaim, GroupsClaim         string
	Scopes                         []string
	Backchannel                    string

	// Groups (ADR 0036).
	GroupsFrom       string // claim, entra or google
	GraphURL         string // Microsoft Graph, for Entra overage
	CloudIdentityURL string // Cloud Identity, for Google
	GoogleKey        []byte // the Groups Reader service account's key
	// KeepGroup says whether a group matters (some project names it); only
	// those are kept in the session. Nil keeps every group.
	KeepGroup func(group string) bool
}

// FromEnv reads the settings; ok is false when no issuer is set, so the
// service runs with machine tokens only.
func FromEnv() (Config, bool, error) {
	c := Config{
		Issuer:       os.Getenv("HOPWAKE_OIDC_ISSUER"),
		ClientID:     os.Getenv("HOPWAKE_OIDC_CLIENT_ID"),
		ClientSecret: os.Getenv("HOPWAKE_OIDC_CLIENT_SECRET"),
		PublicURL:    strings.TrimRight(os.Getenv("HOPWAKE_PUBLIC_URL"), "/"),
		UserClaim:    envOr("HOPWAKE_OIDC_USER_CLAIM", "email"),
		GroupsClaim:  envOr("HOPWAKE_OIDC_GROUPS_CLAIM", "groups"),
		Backchannel:  strings.TrimRight(os.Getenv("HOPWAKE_OIDC_BACKCHANNEL"), "/"),
	}
	for _, s := range strings.Fields(strings.ReplaceAll(os.Getenv("HOPWAKE_OIDC_SCOPES"), ",", " ")) {
		c.Scopes = append(c.Scopes, s)
	}
	if c.Issuer == "" {
		return c, false, nil
	}
	if err := groupSettings(&c); err != nil {
		return c, false, err
	}
	if c.ClientID == "" || c.ClientSecret == "" || c.PublicURL == "" {
		return c, false, errors.New("sign-in needs HOPWAKE_OIDC_CLIENT_ID, HOPWAKE_OIDC_CLIENT_SECRET and HOPWAKE_PUBLIC_URL with HOPWAKE_OIDC_ISSUER")
	}
	key, err := base64.StdEncoding.DecodeString(os.Getenv("HOPWAKE_SESSION_KEY"))
	if err != nil || len(key) != 32 {
		return c, false, errors.New("HOPWAKE_SESSION_KEY must be 32 random bytes in base64 (openssl rand -base64 32)")
	}
	c.SessionKey = key
	return c, true, nil
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

// Signin handles the sign-in routes and reads sessions.
type Signin struct {
	cfg      Config
	oauth    oauth2.Config
	verifier *oidc.IDTokenVerifier
	client   *http.Client
	aead     cipher.AEAD
	secure   bool
}

// New discovers the provider, retrying until ctx ends, since a provider in
// the same deployment may start after this service.
func New(ctx context.Context, cfg Config) (*Signin, error) {
	block, err := aes.NewCipher(cfg.SessionKey)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	client := &http.Client{Timeout: 10 * time.Second}
	if cfg.Backchannel != "" {
		client.Transport = rewrite{from: cfg.Issuer, to: cfg.Backchannel, next: http.DefaultTransport}
	}
	pctx := oidc.ClientContext(ctx, client)
	var provider *oidc.Provider
	for {
		if provider, err = oidc.NewProvider(pctx, cfg.Issuer); err == nil {
			break
		}
		log.Printf("sign-in: provider %s: %v", cfg.Issuer, err)
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(3 * time.Second):
		}
	}
	s := &Signin{
		cfg: cfg, client: client, aead: aead,
		verifier: provider.Verifier(&oidc.Config{ClientID: cfg.ClientID}),
		secure:   strings.HasPrefix(cfg.PublicURL, "https://"),
		oauth: oauth2.Config{
			ClientID: cfg.ClientID, ClientSecret: cfg.ClientSecret,
			Endpoint:    provider.Endpoint(),
			RedirectURL: cfg.PublicURL + "/auth/callback",
			Scopes:      append([]string{oidc.ScopeOpenID, "email", "profile"}, cfg.Scopes...),
		},
	}
	return s, nil
}

// rewrite sends this service's own calls to the issuer through another base
// URL, keeping the issuer that tokens and browsers know.
type rewrite struct {
	from, to string
	next     http.RoundTripper
}

func (t rewrite) RoundTrip(r *http.Request) (*http.Response, error) {
	if u := r.URL.String(); strings.HasPrefix(u, t.from) {
		nu, err := url.Parse(t.to + strings.TrimPrefix(u, t.from))
		if err != nil {
			return nil, err
		}
		r = r.Clone(r.Context())
		r.URL, r.Host = nu, nu.Host
	}
	return t.next.RoundTrip(r)
}

// Routes adds /auth/login, /auth/callback and /auth/logout to mux.
func (s *Signin) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /auth/login", s.login)
	mux.HandleFunc("GET /auth/callback", s.callback)
	mux.HandleFunc("POST /auth/logout", s.logout)
	mux.HandleFunc("GET /auth/logout", s.logout)
}

type pending struct {
	State, Nonce, Verifier, Next string
	Expires                      time.Time
}

func (s *Signin) login(w http.ResponseWriter, r *http.Request) {
	p := pending{State: random(), Nonce: random(), Verifier: oauth2.GenerateVerifier(), Next: safeNext(r.URL.Query().Get("next")), Expires: time.Now().Add(10 * time.Minute)}
	// Each sign-in keeps its own cookie, named by its state, so two that run
	// at once (two tabs, or several requests asked to sign in together)
	// cannot overwrite each other's.
	if err := s.setCookie(w, pendingCookie(p.State), p, 10*time.Minute); err != nil {
		http.Error(w, "sign-in failed", http.StatusInternalServerError)
		return
	}
	http.Redirect(w, r, s.oauth.AuthCodeURL(p.State, oidc.Nonce(p.Nonce), oauth2.S256ChallengeOption(p.Verifier)), http.StatusFound)
}

func (s *Signin) callback(w http.ResponseWriter, r *http.Request) {
	var p pending
	state := r.URL.Query().Get("state")
	name := pendingCookie(state)
	if err := s.readCookie(r, name, &p); err != nil || time.Now().After(p.Expires) {
		http.Error(w, "sign-in expired; start again at /auth/login", http.StatusBadRequest)
		return
	}
	http.SetCookie(w, &http.Cookie{Name: name, Path: "/", MaxAge: -1, HttpOnly: true, Secure: s.secure, SameSite: http.SameSiteLaxMode})
	if e := r.URL.Query().Get("error"); e != "" {
		http.Error(w, "the provider refused the sign-in: "+e, http.StatusForbidden)
		return
	}
	if r.URL.Query().Get("state") != p.State {
		http.Error(w, "sign-in state does not match", http.StatusBadRequest)
		return
	}
	ctx := oidc.ClientContext(r.Context(), s.client)
	tok, err := s.oauth.Exchange(ctx, r.URL.Query().Get("code"), oauth2.VerifierOption(p.Verifier))
	if err != nil {
		log.Printf("sign-in: code exchange: %v", err)
		http.Error(w, "sign-in failed", http.StatusBadGateway)
		return
	}
	raw, _ := tok.Extra("id_token").(string)
	id, err := s.verifier.Verify(ctx, raw)
	if err != nil || id.Nonce != p.Nonce {
		log.Printf("sign-in: ID token: %v (nonce matches: %v)", err, err == nil && id.Nonce == p.Nonce)
		http.Error(w, "sign-in failed", http.StatusForbidden)
		return
	}
	person, claims, err := s.person(id)
	if err != nil {
		log.Printf("sign-in: %v", err)
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	// A directory that fails costs the person their groups, never the
	// sign-in: entries naming them directly still work (ADR 0036).
	if person.Groups, err = s.groups(ctx, claims, person.User, tok); err != nil {
		log.Printf("sign-in: groups of %s: %v", person.User, err)
	}
	if err := s.setCookie(w, sessionCookie, person, SessionLength); err != nil {
		http.Error(w, "sign-in failed", http.StatusInternalServerError)
		return
	}
	log.Printf("sign-in: %s", person.User)
	http.Redirect(w, r, p.Next, http.StatusFound)
}

// person reads the user from an ID token's claims; groups are found after.
func (s *Signin) person(id *oidc.IDToken) (Person, map[string]any, error) {
	var claims map[string]any
	if err := id.Claims(&claims); err != nil {
		return Person{}, nil, err
	}
	user, _ := claims[s.cfg.UserClaim].(string)
	if user == "" {
		return Person{}, nil, fmt.Errorf("the provider sent no %s claim", s.cfg.UserClaim)
	}
	if s.cfg.UserClaim == "email" {
		// An e-mail only names a person once the provider has verified it.
		if v, _ := claims["email_verified"].(bool); !v {
			return Person{}, nil, errors.New("the provider has not verified this e-mail address")
		}
	}
	return Person{User: user, Expires: time.Now().Add(SessionLength)}, claims, nil
}

func (s *Signin) logout(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{Name: sessionCookie, Path: "/", MaxAge: -1, HttpOnly: true, Secure: s.secure, SameSite: http.SameSiteLaxMode})
	http.Redirect(w, r, "/auth/signed-out", http.StatusFound)
}

// Session returns the signed-in person, if the request carries a valid,
// unexpired session.
func (s *Signin) Session(r *http.Request) (Person, bool) {
	var p Person
	if s == nil || s.readCookie(r, sessionCookie, &p) != nil || time.Now().After(p.Expires) || p.User == "" {
		return Person{}, false
	}
	return p, true
}

// Secure says whether cookies are sent only over HTTPS.
func (s *Signin) Secure() bool { return s.secure }

// PublicURL is where browsers reach the service.
func (s *Signin) PublicURL() string { return s.cfg.PublicURL }

func (s *Signin) setCookie(w http.ResponseWriter, name string, v any, life time.Duration) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	nonce := make([]byte, s.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return err
	}
	sealed := s.aead.Seal(nonce, nonce, b, []byte(name))
	http.SetCookie(w, &http.Cookie{Name: name, Value: base64.RawURLEncoding.EncodeToString(sealed), Path: "/",
		MaxAge: int(life.Seconds()), HttpOnly: true, Secure: s.secure, SameSite: http.SameSiteLaxMode})
	return nil
}

func (s *Signin) readCookie(r *http.Request, name string, v any) error {
	c, err := r.Cookie(name)
	if err != nil {
		return err
	}
	b, err := base64.RawURLEncoding.DecodeString(c.Value)
	if err != nil || len(b) < s.aead.NonceSize() {
		return errors.New("bad cookie")
	}
	plain, err := s.aead.Open(nil, b[:s.aead.NonceSize()], b[s.aead.NonceSize():], []byte(name))
	if err != nil {
		return err
	}
	return json.Unmarshal(plain, v)
}

// pendingCookie names the cookie of one sign-in in progress by its state:
// the first 12 characters, which the state's own base64url alphabet keeps
// valid in a cookie name. The cookie still holds the whole state, compared
// at the callback.
func pendingCookie(state string) string {
	key := state
	if len(key) > 12 {
		key = key[:12]
	}
	ok := len(key) == 12
	for _, c := range key {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			ok = false
		}
	}
	if !ok {
		return loginCookie
	}
	return loginCookie + "_" + key
}

func random() string {
	b := make([]byte, 24)
	_, _ = rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

// safeNext keeps a redirect after sign-in on this site: a path, never a
// URL elsewhere.
func safeNext(next string) string {
	if !strings.HasPrefix(next, "/") || strings.HasPrefix(next, "//") || strings.HasPrefix(next, "/\\") {
		return "/"
	}
	return next
}

// SessionsOnly reads and issues sessions without a provider: for tests of
// what sessions open, and for tools that check them.
func SessionsOnly(key []byte, publicURL string) (*Signin, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &Signin{cfg: Config{PublicURL: publicURL}, aead: aead, secure: strings.HasPrefix(publicURL, "https://")}, nil
}

// Issue sets a session cookie for p.
func (s *Signin) Issue(w http.ResponseWriter, p Person) error {
	if p.Expires.IsZero() {
		p.Expires = time.Now().Add(SessionLength)
	}
	return s.setCookie(w, sessionCookie, p, SessionLength)
}
