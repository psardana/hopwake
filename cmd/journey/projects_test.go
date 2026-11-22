package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/psardana/hopwake/internal/access"
)

func TestProjectsFile(t *testing.T) {
	dir := t.TempDir()
	rules := "tenant: north\nsources:\n  - {kind: kafka, match: a, device_field: d, seq_field: s}\n  - {kind: kafka, match: b, device_field: d, seq_field: s}\nroute: [kafka:a, kafka:b]\n"
	for name, body := range map[string]string{"north/rules.yaml": rules, "north/fleet.txt": "dev-1\ndev-2\n"} {
		_ = os.MkdirAll(filepath.Join(dir, filepath.Dir(name)), 0o700)
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write := func(body string) string {
		p := filepath.Join(dir, "projects.yaml")
		_ = os.WriteFile(p, []byte(body), 0o600)
		return p
	}
	specs, err := loadProjects(write("projects:\n  - {name: north, rules: north/rules.yaml, fleet: north/fleet.txt}\n"))
	if err != nil {
		t.Fatal(err)
	}
	p, err := specs[0].load()
	if err != nil || p.name != "north" || len(p.expected) != 2 {
		t.Fatalf("%+v %v", p, err)
	}
	// A project's name must be its tenant, so a project never reads another's events.
	specs, _ = loadProjects(write("projects:\n  - {name: south, rules: north/rules.yaml}\n"))
	if _, err := specs[0].load(); err == nil {
		t.Error("a project named apart from its tenant loaded")
	}
	for _, bad := range []string{"projects: []\n", "projects:\n  - {name: north}\n", "projects:\n  - {name: a, rules: x}\n  - {name: a, rules: y}\n", "colour: red\n"} {
		if _, err := loadProjects(write(bad)); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestEachProjectHasItsOwnGuard(t *testing.T) {
	g, s := testGuard(t)
	north, south := g.forProject("north"), g.forProject("south")
	ok := func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) }
	call := func(h http.HandlerFunc, auth string) int {
		r := httptest.NewRequest("GET", "/api/watches", nil)
		r.Header.Set("Authorization", auth)
		rec := httptest.NewRecorder()
		h(rec, r)
		return rec.Code
	}
	if c := call(north.need(ok, access.Tap), "Bearer tap-north-secret"); c != 204 {
		t.Errorf("north's tap in north: %d", c)
	}
	if c := call(south.need(ok, access.Tap), "Bearer tap-north-secret"); c != 403 {
		t.Errorf("north's tap in south: %d", c)
	}
	// The list of projects shows only those the person may see.
	r := httptest.NewRequest("GET", "/api/projects", nil)
	r.AddCookie(cookieFor(t, s, "owner@example.org"))
	rec := httptest.NewRecorder()
	g.projects([]string{"north", "south"})(rec, r)
	var list []string
	_ = json.Unmarshal(rec.Body.Bytes(), &list)
	if len(list) != 1 || list[0] != "north" {
		t.Errorf("owner sees %v", list)
	}
	r = httptest.NewRequest("GET", "/api/projects", nil)
	r.AddCookie(cookieFor(t, s, "viewer@example.org"))
	rec = httptest.NewRecorder()
	g.projects([]string{"north", "south"})(rec, r)
	_ = json.Unmarshal(rec.Body.Bytes(), &list)
	if len(list) != 2 {
		t.Errorf("viewer sees %v", list)
	}
}

// The routes register without clashing with one project and with several,
// and requests reach the right project's mount.
func TestMuxServesEachProject(t *testing.T) {
	g, _ := testGuard(t)
	mk := func(p project) *server { return &server{rules: p.rules} }
	load := func(tenant string) project {
		spec := projectSpec{Rules: filepath.Join(t.TempDir(), "rules.yaml")}
		_ = os.WriteFile(spec.Rules, []byte("tenant: "+tenant+"\nsources:\n  - {kind: kafka, match: a, device_field: d, seq_field: s}\n  - {kind: kafka, match: b, device_field: d, seq_field: s}\nroute: [kafka:a, kafka:b]\n"), 0o600)
		p, err := spec.load()
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	static := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})
	for _, ps := range [][]project{{load("north")}, {load("north"), load("south")}} {
		mux := newMux(g, ps, mk, static)
		for path, want := range map[string]int{"/p/north/api/fleet": 401, "/p/nowhere/api/fleet": 404} {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
			if want == 404 && len(ps) == 1 {
				continue // one project also answers at the root, so unknown paths reach it
			}
			if rec.Code != want {
				t.Errorf("%d projects, %s: %d, want %d", len(ps), path, rec.Code, want)
			}
		}
		// The tap token of north reads north's watch list through its mount, and not south's.
		rec := httptest.NewRecorder()
		r := httptest.NewRequest("GET", "/p/south/api/watches", nil)
		r.Header.Set("Authorization", "Bearer tap-north-secret")
		mux.ServeHTTP(rec, r)
		if len(ps) == 2 && rec.Code != 403 {
			t.Errorf("north's tap at south: %d", rec.Code)
		}
	}
}

// The rules an outside team starts from, in the install bundle and the Helm
// chart's defaults, load as the journey service loads a project.
func TestShippedExampleRulesLoadAsAProject(t *testing.T) {
	if _, err := (projectSpec{Rules: "../../deploy/bundle/config/rules.yaml"}).load(); err != nil {
		t.Errorf("bundle: %v", err)
	}
	b, err := os.ReadFile("../../deploy/helm/hopwake/values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		Config struct {
			Rules string `yaml:"rules"`
		} `yaml:"config"`
	}
	if err := yaml.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	f := filepath.Join(t.TempDir(), "rules.yaml")
	if err := os.WriteFile(f, []byte(v.Config.Rules), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := (projectSpec{Rules: f}).load(); err != nil {
		t.Errorf("chart defaults: %v", err)
	}
}

// The fleet file can give devices their groups; a group only it names is
// judged like one the rules name.
func TestFleetFileGivesGroups(t *testing.T) {
	dir := t.TempDir()
	f := filepath.Join(dir, "fleet.txt")
	if err := os.WriteFile(f, []byte("dev-01 site=S-1\ndev-02 site=S-1\ndev-03\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	p, err := (projectSpec{Rules: "../../deploy/bundle/config/rules.yaml", Fleet: f}).load()
	if err != nil {
		t.Fatal(err)
	}
	if len(p.expected) != 3 || p.groups["site"]["dev-02"] != "S-1" {
		t.Fatalf("%v %v", p.expected, p.groups)
	}
	if g := p.rules.Groups[len(p.rules.Groups)-1]; g.Name != "site" || g.When().MinDevices != 20 {
		t.Fatalf("groups: %+v", p.rules.Groups)
	}
	s := &server{fleetGroups: p.groups}
	sg := newSightings()
	sg.setGroup("site", sg.dev("dev-01"), "S-9")
	if s.groupOf(sg, "site", "dev-01") != "S-1" || s.groupOf(sg, "site", "dev-03") != "" {
		t.Fatal("the fleet file's group stands over the one seen")
	}
}
