package signin

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	jose "github.com/go-jose/go-jose/v4"
)

// signinWith is signin with group settings.
func signinWith(t *testing.T, p *provider, set func(*Config)) (*Signin, *http.ServeMux) {
	t.Helper()
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	cfg := Config{Issuer: p.srv.URL, ClientID: "hopwake", ClientSecret: "s", PublicURL: "http://localhost:8090",
		SessionKey: key, UserClaim: "email", GroupsClaim: "groups", GroupsFrom: GroupsFromClaim}
	set(&cfg)
	s, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	s.Routes(mux)
	return s, mux
}

// sessionGroups signs in and returns the groups kept in the session.
func sessionGroups(t *testing.T, s *Signin, mux *http.ServeMux, p *provider) []string {
	t.Helper()
	rec := flow(t, mux, p, "/")
	if rec.Code != http.StatusFound {
		t.Fatalf("callback: %d %s", rec.Code, rec.Body)
	}
	r := httptest.NewRequest("GET", "/", nil)
	for _, c := range rec.Result().Cookies() {
		if c.Name == sessionCookie {
			r.AddCookie(c)
		}
	}
	person, ok := s.Session(r)
	if !ok {
		t.Fatal("no session")
	}
	return person.Groups
}

func keep(names ...string) func(string) bool {
	return func(g string) bool {
		for _, n := range names {
			if strings.EqualFold(n, g) {
				return true
			}
		}
		return false
	}
}

const (
	opsID   = "6f1c4e2a-0b7d-4c55-9a51-3e2f8d1c7b90"
	otherID = "0a9e3d1f-5c2b-4e77-8f10-2b6c9d4e1a35"
)

func TestEntraGroupsFromTheToken(t *testing.T) {
	p := newProvider(t)
	p.extra = map[string]any{"groups": []string{strings.ToUpper(opsID), otherID}}
	s, mux := signinWith(t, p, func(c *Config) { c.GroupsFrom, c.KeepGroup = GroupsFromEntra, keep(opsID) })
	// Only the groups some project names are kept, in lower case.
	if got := sessionGroups(t, s, mux, p); !reflect.DeepEqual(got, []string{opsID}) {
		t.Fatalf("groups %v", got)
	}
}

func TestEntraOverageAsksGraph(t *testing.T) {
	calls := 0
	graph := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		// The person's own access token, from the same sign-in.
		if r.Method != "POST" || r.URL.Path != "/v1.0/me/getMemberGroups" || r.Header.Get("Authorization") != "Bearer a" || body["securityEnabledOnly"] != false {
			http.Error(w, "no", http.StatusForbidden)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"value": []string{otherID, opsID, "11111111-2222-3333-4444-555555555555"}})
	}))
	defer graph.Close()
	p := newProvider(t)
	// Past 200 groups Entra leaves the list out and points elsewhere.
	p.extra = map[string]any{"groups": nil, "_claim_names": map[string]string{"groups": "src1"},
		"_claim_sources": map[string]any{"src1": map[string]string{"endpoint": "https://graph.windows.net/x/users/u1/getMemberObjects"}}}
	s, mux := signinWith(t, p, func(c *Config) {
		c.GroupsFrom, c.GraphURL, c.KeepGroup = GroupsFromEntra, graph.URL, keep(opsID, otherID)
	})
	if got := sessionGroups(t, s, mux, p); !reflect.DeepEqual(got, []string{otherID, opsID}) || calls != 1 {
		t.Fatalf("groups %v after %d calls", got, calls)
	}
}

func TestADirectoryThatRefusesCostsGroupsNotTheSignIn(t *testing.T) {
	graph := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":{"code":"Authorization_RequestDenied"}}`, http.StatusForbidden)
	}))
	defer graph.Close()
	p := newProvider(t)
	p.extra = map[string]any{"groups": nil, "_claim_names": map[string]string{"groups": "src1"},
		"_claim_sources": map[string]any{"src1": map[string]string{"endpoint": "https://graph.windows.net/x/users/u1/getMemberObjects"}}}
	s, mux := signinWith(t, p, func(c *Config) { c.GroupsFrom, c.GraphURL, c.KeepGroup = GroupsFromEntra, graph.URL, keep(opsID) })
	if got := sessionGroups(t, s, mux, p); len(got) != 0 {
		t.Fatalf("groups %v", got)
	}
}

func TestGoogleGroupsFromCloudIdentity(t *testing.T) {
	key, _ := rsa.GenerateKey(rand.Reader, 2048)
	der, _ := x509.MarshalPKCS8PrivateKey(key)
	pemKey := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	defer srv.Close()
	// The token endpoint takes the service account's signed assertion.
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		jws, err := jose.ParseSigned(r.Form.Get("assertion"), []jose.SignatureAlgorithm{jose.RS256})
		if err != nil {
			http.Error(w, "bad assertion", 400)
			return
		}
		b, err := jws.Verify(&key.PublicKey)
		var c map[string]any
		if err != nil || json.Unmarshal(b, &c) != nil || c["iss"] != "groups-reader@hopwake-test.example.com" ||
			c["scope"] != "https://www.googleapis.com/auth/cloud-identity.groups.readonly" {
			http.Error(w, "bad assertion", 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"sa-token","token_type":"Bearer","expires_in":3600}`))
	})
	pages := 0
	mux.HandleFunc("GET /v1/groups/-/memberships:searchTransitiveGroups", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("query")
		if r.Header.Get("Authorization") != "Bearer sa-token" || !strings.Contains(q, "member_key_id == 'owner@example.org'") {
			http.Error(w, "no", http.StatusForbidden)
			return
		}
		pages++
		if r.URL.Query().Get("pageToken") == "" {
			_, _ = w.Write([]byte(`{"memberships":[{"groupKey":{"id":"all-staff@example.org"}}],"nextPageToken":"p2"}`))
			return
		}
		_, _ = w.Write([]byte(`{"memberships":[{"groupKey":{"id":"Ops@example.org"}}]}`))
	})
	saKey, _ := json.Marshal(map[string]string{"type": "service_account", "client_email": "groups-reader@hopwake-test.example.com",
		"private_key": pemKey, "private_key_id": "k1", "token_uri": srv.URL + "/token"})
	p := newProvider(t)
	p.extra = map[string]any{"groups": nil} // Google sends none
	s, m := signinWith(t, p, func(c *Config) {
		c.GroupsFrom, c.GoogleKey, c.CloudIdentityURL, c.KeepGroup = GroupsFromGoogle, saKey, srv.URL, keep("ops@example.org")
	})
	if got := sessionGroups(t, s, m, p); !reflect.DeepEqual(got, []string{"ops@example.org"}) || pages != 2 {
		t.Fatalf("groups %v after %d pages", got, pages)
	}
}

func TestGroupSettings(t *testing.T) {
	for _, c := range []struct {
		from, key string
		ok        bool
	}{{"", "", true}, {"entra", "", true}, {"google", "", false}, {"google", "{}", true}, {"ldap", "", false}} {
		t.Setenv("HOPWAKE_OIDC_GROUPS", c.from)
		t.Setenv("HOPWAKE_GOOGLE_GROUPS_KEY", c.key)
		var cfg Config
		if err := groupSettings(&cfg); (err == nil) != c.ok {
			t.Errorf("%q with key %q: %v", c.from, c.key, err)
		}
	}
}
