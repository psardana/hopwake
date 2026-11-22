package main

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/psardana/hopwake/internal/access"
	"github.com/psardana/hopwake/internal/fleet"
	"github.com/psardana/hopwake/internal/journey"
)

// A project is one tenant's pipeline: its rules (which name the tenant) and,
// optionally, the devices that should report. One journey service serves
// several, each under /p/<name>/, each scoped to its own tenant in every
// query.
type projectSpec struct {
	Name  string `yaml:"name"`
	Rules string `yaml:"rules"`
	Fleet string `yaml:"fleet"`
}

// loadProjects reads a projects file:
//
//	projects:
//	  - {name: azure-iothub, rules: azure/rules.yaml, fleet: azure/fleet.txt}
//
// Paths are relative to the file. Each project's name must be its rules
// file's tenant.
func loadProjects(path string) ([]projectSpec, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var f struct {
		Projects []projectSpec `yaml:"projects"`
	}
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("projects file: %w", err)
	}
	if len(f.Projects) == 0 {
		return nil, fmt.Errorf("projects file %s lists no project", path)
	}
	seen := map[string]bool{}
	dir := filepath.Dir(path)
	for i := range f.Projects {
		p := &f.Projects[i]
		if p.Name == "" || p.Rules == "" {
			return nil, fmt.Errorf("projects file: project %d needs a name and rules", i+1)
		}
		if seen[p.Name] {
			return nil, fmt.Errorf("projects file: %s appears twice", p.Name)
		}
		seen[p.Name] = true
		if !filepath.IsAbs(p.Rules) {
			p.Rules = filepath.Join(dir, p.Rules)
		}
		if p.Fleet != "" && !filepath.IsAbs(p.Fleet) {
			p.Fleet = filepath.Join(dir, p.Fleet)
		}
	}
	return f.Projects, nil
}

// project is a loaded project.
type project struct {
	name     string
	rules    *journey.Config
	expected []string
	groups   map[string]map[string]string // from the fleet file: group name → device → group
}

func (spec projectSpec) load() (project, error) {
	rules, err := journey.LoadConfig(spec.Rules)
	if err != nil {
		return project{}, err
	}
	if spec.Name != "" && spec.Name != rules.Tenant {
		return project{}, fmt.Errorf("project %s: its rules name tenant %s; the project's name must be its tenant", spec.Name, rules.Tenant)
	}
	for _, rt := range rules.AllRoutes() {
		if len(rt.Steps) < 2 {
			return project{}, fmt.Errorf("project %s: route %s needs at least two hops", rules.Tenant, rt.Name)
		}
	}
	if len(rules.AllRoutes()) == 0 {
		return project{}, fmt.Errorf("project %s: the rules file needs a route: route, or routes by message type", rules.Tenant)
	}
	p := project{name: rules.Tenant, rules: rules}
	if spec.Fleet != "" {
		list, err := fleet.Load(spec.Fleet)
		if err != nil {
			return project{}, err
		}
		p.expected, p.groups = list.Devices, list.Groups
		// A group only the fleet file names is judged like one the rules
		// name, with the default alert_when.
		var names []string
		for name := range list.Groups {
			known := false
			for _, g := range rules.Groups {
				known = known || g.Name == name
			}
			if !known {
				names = append(names, name)
			}
		}
		sort.Strings(names)
		for _, name := range names {
			rules.Groups = append(rules.Groups, journey.Group{Name: name})
		}
	}
	return p, nil
}

// projects lists the projects the caller may see, for the page's switcher.
func (g *guard) projects(names []string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p, ok := g.who(r)
		if !ok {
			http.Error(w, "sign in", http.StatusUnauthorized)
			return
		}
		out := []string{}
		for _, n := range names {
			if len(g.access.Roles(p, n)) > 0 {
				out = append(out, n)
			}
		}
		sort.Strings(out)
		writeJSON(w, out)
	}
}

// picker is the start page when one journey service serves several
// projects: an overview of each project the person may see, drawn by
// web/projects.html from each project's fleet.
func (g *guard) picker(names []string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		person, ok := g.signin.Session(r)
		if !ok {
			serveSmall(w, http.StatusUnauthorized, g.signInHTML("/auth/login?next=%2F"))
			return
		}
		p := access.Principal{Person: true, Name: person.User, Groups: person.Groups}
		var visible []string
		for _, n := range names {
			if len(g.access.Roles(p, n)) > 0 {
				visible = append(visible, n)
			}
		}
		sort.Strings(visible)
		if len(visible) == 1 {
			http.Redirect(w, r, "/p/"+visible[0]+"/", http.StatusFound)
			return
		}
		if len(visible) == 0 {
			serveSmall(w, http.StatusForbidden, notAllowedHTML(person.User, ""))
			return
		}
		page, err := webFiles.ReadFile("web/projects.html")
		if err != nil {
			http.Error(w, "no overview page", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		_, _ = w.Write(page)
	}
}
