// Package access says who may do what in which project (ADR 0032). It reads
// the access file: per project, which people (by the user claim of their
// OIDC sign-in, usually a verified e-mail) and groups are viewers or
// watchers, and which machine tokens hold which roles. Nothing is allowed
// that the file does not grant.
//
//	projects:
//	  azure-iothub:
//	    viewers:  [group:hopwake-viewers, user:owner@example.org]
//	    watchers: [user:owner@example.org]
//	tokens:
//	  - {name: tap-azure, projects: [azure-iothub], roles: [writer, tap], sha256: "<64 hex>"}
package access

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"os"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

// Role is a right in one project.
type Role string

const (
	Viewer  Role = "viewer"  // read the page and every read API
	Watcher Role = "watcher" // also turn payload capture on and off
	Writer  Role = "writer"  // machines: send hop events and spans
	Tap     Role = "tap"     // machines: read the watch list and aliases
)

var knownRoles = map[Role]bool{Viewer: true, Watcher: true, Writer: true, Tap: true}

// File is a loaded access file.
type File struct {
	Projects map[string]Project `yaml:"projects"`
	Tokens   []Token            `yaml:"tokens"`
}

// Project lists who may read a project and who may also watch devices in it.
// Entries are "user:<value of the user claim>" or "group:<group name>".
type Project struct {
	Viewers  []string `yaml:"viewers"`
	Watchers []string `yaml:"watchers"`
}

// Token is a machine credential. Only its SHA-256 is kept. Production
// tokens name one project; a test file may let one token reach several.
type Token struct {
	Name     string   `yaml:"name"`
	Projects []string `yaml:"projects"`
	Roles    []Role   `yaml:"roles"`
	SHA256   string   `yaml:"sha256"`
	sum      []byte
}

// Principal is who is asking: a signed-in person or a machine token.
type Principal struct {
	Person bool
	Name   string   // the user claim for a person, the token's name for a machine
	Groups []string // a person's groups, when the provider sends them
	token  *Token
}

var (
	projectName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)
	hexSum      = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// Load reads and checks an access file.
func Load(path string) (*File, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(b)
}

// Parse checks an access file's content.
func Parse(b []byte) (*File, error) {
	var f File
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("access file: %w", err)
	}
	for name, p := range f.Projects {
		if !projectName.MatchString(name) {
			return nil, fmt.Errorf("access file: project %q: use lower-case letters, digits, '.', '_' and '-'", name)
		}
		for _, e := range append(append([]string{}, p.Viewers...), p.Watchers...) {
			if kind, v, ok := strings.Cut(e, ":"); !ok || (kind != "user" && kind != "group") || strings.TrimSpace(v) == "" {
				return nil, fmt.Errorf("access file: project %s: %q is neither user:<name> nor group:<name>", name, e)
			}
		}
	}
	names := map[string]bool{}
	for i := range f.Tokens {
		t := &f.Tokens[i]
		switch {
		case t.Name == "":
			return nil, fmt.Errorf("access file: token %d has no name", i+1)
		case names[t.Name]:
			return nil, fmt.Errorf("access file: token %s appears twice", t.Name)
		case len(t.Projects) == 0:
			return nil, fmt.Errorf("access file: token %s names no project", t.Name)
		case len(t.Roles) == 0:
			return nil, fmt.Errorf("access file: token %s has no role", t.Name)
		case !hexSum.MatchString(t.SHA256):
			return nil, fmt.Errorf("access file: token %s: sha256 must be 64 lower-case hex digits", t.Name)
		}
		names[t.Name] = true
		for _, p := range t.Projects {
			if _, ok := f.Projects[p]; !ok {
				return nil, fmt.Errorf("access file: token %s names project %s, which the file does not define", t.Name, p)
			}
		}
		for _, r := range t.Roles {
			if !knownRoles[r] {
				return nil, fmt.Errorf("access file: token %s: unknown role %q", t.Name, r)
			}
		}
		t.sum, _ = hex.DecodeString(t.SHA256)
	}
	return &f, nil
}

// Token returns the machine whose token this is. Every token is compared, in
// constant time, so the answer's timing says nothing about near misses.
func (f *File) Token(secret string) (Principal, bool) {
	if secret == "" {
		return Principal{}, false
	}
	sum := sha256.Sum256([]byte(secret))
	var found *Token
	for i := range f.Tokens {
		if subtle.ConstantTimeCompare(sum[:], f.Tokens[i].sum) == 1 {
			found = &f.Tokens[i]
		}
	}
	if found == nil {
		return Principal{}, false
	}
	return Principal{Name: found.Name, token: found}, true
}

// Roles returns what p may do in project; nothing for a project the file
// does not define. A watcher is also a viewer.
func (f *File) Roles(p Principal, project string) map[Role]bool {
	out := map[Role]bool{}
	proj, ok := f.Projects[project]
	if !ok {
		return out
	}
	if !p.Person {
		if p.token == nil {
			return out
		}
		for _, name := range p.token.Projects {
			if name == project {
				for _, r := range p.token.Roles {
					out[r] = true
				}
			}
		}
		return out
	}
	if p.matches(proj.Watchers) {
		out[Watcher], out[Viewer] = true, true
	}
	if p.matches(proj.Viewers) {
		out[Viewer] = true
	}
	return out
}

// Visible lists the projects in which p holds any role.
func (f *File) Visible(p Principal) []string {
	var out []string
	for name := range f.Projects {
		if len(f.Roles(p, name)) > 0 {
			out = append(out, name)
		}
	}
	return out
}

func (p Principal) matches(entries []string) bool {
	for _, e := range entries {
		kind, v, _ := strings.Cut(e, ":")
		switch kind {
		case "user":
			if p.Name != "" && strings.EqualFold(v, p.Name) {
				return true
			}
		case "group":
			// Entra object IDs and Google group addresses alike ignore case.
			for _, g := range p.Groups {
				if strings.EqualFold(g, v) {
					return true
				}
			}
		}
	}
	return false
}

// NamesGroup reports whether any project names the group, so sign-in keeps
// only the groups that can matter (ADR 0036).
func (f *File) NamesGroup(group string) bool {
	for _, p := range f.Projects {
		for _, e := range append(append([]string{}, p.Viewers...), p.Watchers...) {
			if kind, v, _ := strings.Cut(e, ":"); kind == "group" && strings.EqualFold(v, group) {
				return true
			}
		}
	}
	return false
}

// Sum is the SHA-256 an access file keeps for a token.
func Sum(secret string) string {
	s := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(s[:])
}
