package signin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/jwt"
)

// How a person's groups are found at sign-in (ADR 0036), from
// HOPWAKE_OIDC_GROUPS:
//
//	claim   the ID token's groups claim (HOPWAKE_OIDC_GROUPS_CLAIM); the default
//	entra   the groups claim, or Microsoft Graph when the token says the list
//	        was too long for it (overage)
//	google  Cloud Identity, as a service account with the Groups Reader role
//	        (HOPWAKE_GOOGLE_GROUPS_KEY holds its key)
const (
	GroupsFromClaim  = "claim"
	GroupsFromEntra  = "entra"
	GroupsFromGoogle = "google"
)

const (
	defaultGraph         = "https://graph.microsoft.com"
	defaultCloudIdentity = "https://cloudidentity.googleapis.com"
	groupsReadonly       = "https://www.googleapis.com/auth/cloud-identity.groups.readonly"
)

// groupSettings reads the group settings from the environment.
func groupSettings(c *Config) error {
	c.GroupsFrom = envOr("HOPWAKE_OIDC_GROUPS", GroupsFromClaim)
	c.GraphURL = strings.TrimRight(envOr("HOPWAKE_GRAPH_URL", defaultGraph), "/")
	c.CloudIdentityURL = strings.TrimRight(envOr("HOPWAKE_CLOUD_IDENTITY_URL", defaultCloudIdentity), "/")
	switch c.GroupsFrom {
	case GroupsFromClaim, GroupsFromEntra:
	case GroupsFromGoogle:
		key := os.Getenv("HOPWAKE_GOOGLE_GROUPS_KEY")
		if key == "" {
			return errors.New("HOPWAKE_OIDC_GROUPS=google needs HOPWAKE_GOOGLE_GROUPS_KEY, a service account key with the Groups Reader role")
		}
		c.GoogleKey = []byte(key)
	default:
		return fmt.Errorf("HOPWAKE_OIDC_GROUPS is %q; want claim, entra or google", c.GroupsFrom)
	}
	return nil
}

// groups finds the person's groups and keeps those the access file names.
// A directory that fails is logged by the caller, and the person signs in
// with the groups found so far (none): user entries still work.
func (s *Signin) groups(ctx context.Context, claims map[string]any, user string, tok *oauth2.Token) ([]string, error) {
	var found []string
	var err error
	switch s.cfg.GroupsFrom {
	case GroupsFromEntra:
		if overage(claims, s.cfg.GroupsClaim) {
			found, err = s.graphGroups(ctx, tok)
		} else {
			found = claimGroups(claims, s.cfg.GroupsClaim)
		}
	case GroupsFromGoogle:
		found, err = s.googleGroups(ctx, user)
	default:
		found = claimGroups(claims, s.cfg.GroupsClaim)
	}
	var kept []string
	seen := map[string]bool{}
	for _, g := range found {
		g = strings.ToLower(strings.TrimSpace(g))
		if g == "" || seen[g] || (s.cfg.KeepGroup != nil && !s.cfg.KeepGroup(g)) {
			continue
		}
		seen[g] = true
		kept = append(kept, g)
	}
	return kept, err
}

func claimGroups(claims map[string]any, name string) []string {
	var out []string
	if gs, ok := claims[name].([]any); ok {
		for _, g := range gs {
			if g, ok := g.(string); ok {
				out = append(out, g)
			}
		}
	}
	return out
}

// overage reports whether Entra left the groups out of the token because
// there were too many: _claim_names then names the groups claim.
func overage(claims map[string]any, name string) bool {
	names, ok := claims["_claim_names"].(map[string]any)
	if !ok {
		return false
	}
	_, ok = names[name]
	return ok
}

// graphGroups asks Microsoft Graph for every group the person is in, with
// the access token of the same sign-in (delegated GroupMember.Read.All).
func (s *Signin) graphGroups(ctx context.Context, tok *oauth2.Token) ([]string, error) {
	if tok == nil || tok.AccessToken == "" {
		return nil, errors.New("entra: too many groups for the token, and no access token to ask Graph with")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.GraphURL+"/v1.0/me/getMemberGroups", bytes.NewReader([]byte(`{"securityEnabledOnly":false}`)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tok.AccessToken)
	req.Header.Set("Content-Type", "application/json")
	var body struct {
		Value []string `json:"value"`
	}
	if err := s.getJSON(req, &body); err != nil {
		return nil, fmt.Errorf("entra: Graph getMemberGroups: %w", err)
	}
	return body.Value, nil
}

// googleGroups asks Cloud Identity for the groups the person belongs to,
// directly or through other groups, by e-mail.
func (s *Signin) googleGroups(ctx context.Context, user string) ([]string, error) {
	if strings.ContainsAny(user, `'"\`) || !strings.Contains(user, "@") {
		return nil, fmt.Errorf("google: %q is not an e-mail to look groups up by", user)
	}
	var key struct {
		Email      string `json:"client_email"`
		PrivateKey string `json:"private_key"`
		KeyID      string `json:"private_key_id"`
		TokenURI   string `json:"token_uri"`
	}
	if err := json.Unmarshal(s.cfg.GoogleKey, &key); err != nil || key.Email == "" || key.PrivateKey == "" {
		return nil, errors.New("google: HOPWAKE_GOOGLE_GROUPS_KEY is not a service account key")
	}
	if key.TokenURI == "" {
		key.TokenURI = "https://oauth2.googleapis.com/token"
	}
	conf := &jwt.Config{Email: key.Email, PrivateKey: []byte(key.PrivateKey), PrivateKeyID: key.KeyID, TokenURL: key.TokenURI, Scopes: []string{groupsReadonly}}
	client := conf.Client(context.WithValue(ctx, oauth2.HTTPClient, s.client))
	client.Timeout = s.client.Timeout
	query := "member_key_id == '" + user + "' && 'cloudidentity.googleapis.com/groups.discussion_forum' in labels"
	var out []string
	page := ""
	for i := 0; i < 50; i++ { // at most 50 pages of 500 groups
		q := url.Values{"query": {query}, "pageSize": {"500"}}
		if page != "" {
			q.Set("pageToken", page)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.cfg.CloudIdentityURL+"/v1/groups/-/memberships:searchTransitiveGroups?"+q.Encode(), nil)
		if err != nil {
			return nil, err
		}
		var body struct {
			Memberships []struct {
				GroupKey struct {
					ID string `json:"id"`
				} `json:"groupKey"`
			} `json:"memberships"`
			NextPageToken string `json:"nextPageToken"`
		}
		resp, err := client.Do(req)
		if err != nil {
			return out, fmt.Errorf("google: Cloud Identity: %w", err)
		}
		if err := decodeJSON(resp, &body); err != nil {
			return out, fmt.Errorf("google: Cloud Identity searchTransitiveGroups: %w", err)
		}
		for _, m := range body.Memberships {
			out = append(out, m.GroupKey.ID)
		}
		if page = body.NextPageToken; page == "" {
			break
		}
	}
	return out, nil
}

func (s *Signin) getJSON(req *http.Request, v any) error {
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	return decodeJSON(resp, v)
}

func decodeJSON(resp *http.Response, v any) error {
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("answered %s", resp.Status)
	}
	return json.Unmarshal(b, v)
}
