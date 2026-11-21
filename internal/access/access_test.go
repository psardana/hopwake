package access

import (
	"strings"
	"testing"
)

func file(t *testing.T) *File {
	t.Helper()
	f, err := Parse([]byte(`
projects:
  north:
    viewers:  [group:ops, user:viewer@example.org]
    watchers: [user:Owner@example.org]
  south:
    viewers: [group:south-team]
tokens:
  - {name: tap-north, projects: [north], roles: [writer, tap], sha256: "` + Sum("north-secret") + `"}
`))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestPeopleGetTheRolesTheFileGrants(t *testing.T) {
	f := file(t)
	owner := Principal{Person: true, Name: "owner@example.org"}
	if r := f.Roles(owner, "north"); !r[Watcher] || !r[Viewer] {
		t.Errorf("owner in north: %v (e-mail matches without regard to case)", r)
	}
	if r := f.Roles(owner, "south"); len(r) != 0 {
		t.Errorf("owner in south: %v", r)
	}
	if r := f.Roles(Principal{Person: true, Name: "x@example.org", Groups: []string{"ops"}}, "north"); !r[Viewer] || r[Watcher] {
		t.Errorf("group member: %v", r)
	}
	if r := f.Roles(Principal{Person: true, Name: "stranger@example.org"}, "north"); len(r) != 0 {
		t.Errorf("stranger: %v", r)
	}
	if r := f.Roles(owner, "nowhere"); len(r) != 0 {
		t.Errorf("a project the file does not define: %v", r)
	}
	if v := f.Visible(owner); len(v) != 1 || v[0] != "north" {
		t.Errorf("visible: %v", v)
	}
}

func TestTokensReachOnlyTheirProjects(t *testing.T) {
	f := file(t)
	p, ok := f.Token("north-secret")
	if !ok || p.Name != "tap-north" || p.Person {
		t.Fatalf("token: %+v %v", p, ok)
	}
	if r := f.Roles(p, "north"); !r[Writer] || !r[Tap] || r[Viewer] {
		t.Errorf("north: %v", r)
	}
	if r := f.Roles(p, "south"); len(r) != 0 {
		t.Errorf("south: %v", r)
	}
	for _, bad := range []string{"", "north-secre", "North-secret"} {
		if _, ok := f.Token(bad); ok {
			t.Errorf("%q accepted", bad)
		}
	}
	// A person whose name equals a token's name gets nothing from the token.
	if r := f.Roles(Principal{Person: true, Name: "tap-north"}, "north"); len(r) != 0 {
		t.Errorf("person named like a token: %v", r)
	}
}

func TestBadFilesAreRefused(t *testing.T) {
	sum := Sum("s")
	for name, y := range map[string]string{
		"unknown key":       "projects: {a: {viewers: []}}\ncolour: red\n",
		"bad entry":         "projects: {a: {viewers: [owner@example.org]}}\n",
		"bad project name":  "projects: {A B: {}}\n",
		"token, no project": "projects: {a: {}}\ntokens: [{name: t, roles: [tap], sha256: " + sum + "}]\n",
		"token, unknown":    "projects: {a: {}}\ntokens: [{name: t, projects: [b], roles: [tap], sha256: " + sum + "}]\n",
		"token, bad role":   "projects: {a: {}}\ntokens: [{name: t, projects: [a], roles: [admin], sha256: " + sum + "}]\n",
		"token, bad sum":    "projects: {a: {}}\ntokens: [{name: t, projects: [a], roles: [tap], sha256: abc}]\n",
		"token twice":       "projects: {a: {}}\ntokens: [{name: t, projects: [a], roles: [tap], sha256: " + sum + "}, {name: t, projects: [a], roles: [tap], sha256: " + sum + "}]\n",
	} {
		if _, err := Parse([]byte(y)); err == nil || !strings.Contains(err.Error(), "access file") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// The test access file the local Compose setup ships must load, and its
// test tokens must open what the scripts and taps need.
func TestShippedTestFileLoads(t *testing.T) {
	f, err := Load("../../deploy/access.dev.yaml")
	if err != nil {
		t.Fatal(err)
	}
	checks, ok := f.Token("hopwake-dev-checks")
	if !ok || !f.Roles(checks, "aws")[Watcher] {
		t.Fatalf("checks token: %v %v", ok, f.Roles(checks, "aws"))
	}
	tap, ok := f.Token("hopwake-dev-tap")
	if !ok || !f.Roles(tap, "registry")[Tap] || f.Roles(tap, "registry")[Viewer] {
		t.Fatalf("tap token: %v %v", ok, f.Roles(tap, "registry"))
	}
}

func TestGroupsMatchWithoutCaseAndOnlyNamedOnesAreKept(t *testing.T) {
	f := file(t)
	// Entra object IDs and Google group addresses ignore case (ADR 0036).
	if r := f.Roles(Principal{Person: true, Name: "x@example.org", Groups: []string{"South-Team"}}, "south"); !r[Viewer] {
		t.Errorf("South-Team in south: %v", r)
	}
	for g, want := range map[string]bool{"ops": true, "OPS": true, "south-team": true, "staff": false, "": false} {
		if f.NamesGroup(g) != want {
			t.Errorf("NamesGroup(%q) = %v", g, !want)
		}
	}
}

func TestBundleExampleLoads(t *testing.T) {
	if _, err := Load("../../deploy/bundle/config/access.yaml"); err != nil {
		t.Fatal(err)
	}
}
