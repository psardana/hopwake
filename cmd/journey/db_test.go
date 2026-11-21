package main

// Tests of the journey service's queries against a real ClickHouse (HW-107).
// Most of the service's logic lives in SQL, which unit tests without a
// database cannot reach. These tests start a throwaway ClickHouse in Docker
// (or use HOPWAKE_TEST_CLICKHOUSE, host:port, user and password hopwake),
// give each test a database of its own with the collector's span table and
// Hopwake's schema, write spans the way taps and hooks do, and check what the
// service answers.
//
// They run when HOPWAKE_DB_TESTS is set: "1" runs them where Docker is
// available, "require" fails without it (scripts/ci.sh). Without it they skip.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/psardana/hopwake/internal/alias"
	"github.com/psardana/hopwake/internal/journey"
)

const testClickHouseImage = "clickhouse/clickhouse-server:24.8" // as deploy/compose.yaml

var (
	dbOnce      sync.Once
	dbAddr      string
	dbErr       error
	dbContainer string
)

func TestMain(m *testing.M) {
	code := m.Run()
	if dbContainer != "" {
		_ = exec.Command("docker", "rm", "-f", dbContainer).Run()
	}
	os.Exit(code)
}

// clickHouse returns the address of a ClickHouse for the tests, starting one
// the first time; it skips the test when database tests are off.
func clickHouse(t *testing.T) string {
	t.Helper()
	mode := os.Getenv("HOPWAKE_DB_TESTS")
	if mode == "" {
		t.Skip("database test: set HOPWAKE_DB_TESTS=1 (scripts/ci.sh does)")
	}
	dbOnce.Do(func() {
		if a := os.Getenv("HOPWAKE_TEST_CLICKHOUSE"); a != "" {
			dbAddr = a
			return
		}
		out, err := exec.Command("docker", "run", "-d", "--rm", "-p", "127.0.0.1::9000",
			"-e", "CLICKHOUSE_USER=hopwake", "-e", "CLICKHOUSE_PASSWORD=hopwake",
			"-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1", testClickHouseImage).CombinedOutput()
		if err != nil {
			dbErr = fmt.Errorf("docker run: %v: %s", err, out)
			return
		}
		dbContainer = strings.TrimSpace(string(out))
		port, err := exec.Command("docker", "port", dbContainer, "9000/tcp").Output()
		if err != nil {
			dbErr = fmt.Errorf("docker port: %v", err)
			return
		}
		dbAddr = strings.TrimSpace(strings.SplitN(string(port), "\n", 2)[0])
		deadline := time.Now().Add(60 * time.Second)
		for {
			db, err := open(dbAddr, "default")
			if err == nil {
				err = db.Ping(context.Background())
				db.Close()
			}
			if err == nil {
				return
			}
			if time.Now().After(deadline) {
				dbErr = fmt.Errorf("ClickHouse did not start: %v", err)
				return
			}
			time.Sleep(500 * time.Millisecond)
		}
	})
	if dbErr != nil {
		if mode == "require" {
			t.Fatal(dbErr)
		}
		t.Skip(dbErr)
	}
	return dbAddr
}

func open(addr, database string) (driver.Conn, error) {
	return clickhouse.Open(&clickhouse.Options{Addr: []string{addr},
		Auth: clickhouse.Auth{Database: database, Username: "hopwake", Password: "hopwake"}})
}

// testStore is a fresh database with the collector's span table and the
// journey service's schema, as a deployment has them.
func testStore(t *testing.T) driver.Conn {
	t.Helper()
	addr := clickHouse(t)
	ctx := context.Background()
	admin, err := open(addr, "default")
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	name := "t_" + hex.EncodeToString(b)
	if err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if a, err := open(addr, "default"); err == nil {
			_ = a.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name)
			a.Close()
		}
	})
	db, err := open(addr, name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ddl, err := os.ReadFile("testdata/otel_traces.sql")
	if err != nil {
		t.Fatal(err)
	}
	var stmt []string
	for _, l := range strings.Split(string(ddl), "\n") {
		switch {
		case strings.HasPrefix(l, "--"):
		case strings.TrimSpace(l) == ";":
			if err := db.Exec(ctx, strings.Join(stmt, "\n")); err != nil {
				t.Fatalf("span tables: %v", err)
			}
			stmt = nil
		default:
			stmt = append(stmt, l)
		}
	}
	if err := ensureSchema(ctx, db, retention{keep: 30 * 24 * time.Hour, raw: 24 * time.Hour, payloads: 24 * time.Hour}); err != nil {
		t.Fatalf("schema: %v", err)
	}
	return db
}

// hopSpan is one hop event as a tap or hook sends it.
type hopSpan struct {
	tenant, device, hop, op string
	at                      time.Time
	alias, messageType      string
	payload                 string // a watched device's payload sample
}

// write puts spans into the span table, as the collector does; the
// service's views turn them into hop events.
func write(t *testing.T, db driver.Conn, spans ...hopSpan) {
	t.Helper()
	ctx := context.Background()
	batch, err := db.PrepareBatch(ctx, "INSERT INTO otel_traces (Timestamp, TraceId, SpanId, SpanName, SpanKind, ServiceName, SpanAttributes)")
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range spans {
		k := journey.Key{Tenant: s.tenant, Device: s.device, Type: s.messageType, Time: journey.FormatTime(s.at, time.Second)}
		attrs := map[string]string{
			"hopwake.schema": "hop/v1", "hopwake.tenant": s.tenant, "hopwake.device.id": s.device,
			"hopwake.seq": "0", "hopwake.journey.id": k.ID(), "hopwake.hop": s.hop, "hopwake.op": s.op,
			"hopwake.correlation": "derived", "messaging.system": "hook",
		}
		if s.alias != "" {
			attrs["hopwake.device.alias"] = s.alias
		}
		if s.messageType != "" {
			attrs["hopwake.message.type"] = s.messageType
		}
		if s.payload != "" {
			attrs["hopwake.payload"] = s.payload
		}
		sid := make([]byte, 8)
		_, _ = rand.Read(sid)
		if err := batch.Append(s.at, k.ID(), hex.EncodeToString(sid), "hop "+s.hop, "Consumer", s.hop, attrs); err != nil {
			t.Fatal(err)
		}
	}
	if err := batch.Send(); err != nil {
		t.Fatal(err)
	}
}

func projectServer(db driver.Conn, tenant string) *server {
	return &server{db: db, rules: &journey.Config{Tenant: tenant, Redact: []string{"owner.email"}}, grace: 15 * time.Second, span: time.Minute, maxWindow: 30 * 24 * time.Hour}
}

// aliasesOf is a project's alias list as "kind:value=device", sorted.
func aliasesOf(t *testing.T, s *server) []string {
	t.Helper()
	v, err := s.aliasList(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, p := range v.([]alias.Pair) {
		out = append(out, p.Kind+":"+p.Value+"="+p.Device)
	}
	sort.Strings(out)
	return out
}

func TestDBAliasListNamesTheNewestDeviceWithinItsProject(t *testing.T) {
	db := testStore(t)
	t0 := time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC)
	const stored, typ = "hook:lvc.stored", "energy.measurement"
	write(t, db,
		hopSpan{tenant: "north", device: "EMS0000030", hop: stored, op: "store", at: t0, alias: "systemId:100030", messageType: typ},
		// The system moves to another device: the newest teaching wins.
		hopSpan{tenant: "north", device: "EMS0000031", hop: stored, op: "store", at: t0.Add(5 * time.Minute), alias: "systemId:100030", messageType: typ},
		hopSpan{tenant: "north", device: "EMS0000040", hop: stored, op: "store", at: t0.Add(time.Minute), alias: "systemId:100040", messageType: typ},
		// A mark without an alias teaches nothing.
		hopSpan{tenant: "north", device: "EMS0000041", hop: "mqtt:fleet/+/telemetry", op: "receive", at: t0.Add(2 * time.Minute), messageType: typ},
		// Another project uses the same system ID for its own device, later still.
		hopSpan{tenant: "south", device: "EMS0000099", hop: stored, op: "store", at: t0.Add(6 * time.Minute), alias: "systemId:100030", messageType: typ},
	)
	if got, want := aliasesOf(t, projectServer(db, "north")), []string{"systemId:100030=EMS0000031", "systemId:100040=EMS0000040"}; !slices.Equal(got, want) {
		t.Errorf("north: %v, want %v", got, want)
	}
	if got, want := aliasesOf(t, projectServer(db, "south")), []string{"systemId:100030=EMS0000099"}; !slices.Equal(got, want) {
		t.Errorf("south: %v, want %v", got, want)
	}
	if got := aliasesOf(t, projectServer(db, "east")); len(got) != 0 {
		t.Errorf("a project with no teaching marks: %v", got)
	}
}

func TestDBPolledListsAreCachedAndAWatchShowsAtOnce(t *testing.T) {
	db := testStore(t)
	north, south := projectServer(db, "north"), projectServer(db, "south")
	north.lists.ttl = 300 * time.Millisecond
	t0 := time.Now().Add(-time.Minute)
	write(t, db, hopSpan{tenant: "north", device: "EMS0000030", hop: "hook:lvc.stored", op: "store", at: t0, alias: "systemId:100030"})
	get := func(s *server, path string, h func(*server) http.HandlerFunc) string {
		t.Helper()
		rec := httptest.NewRecorder()
		h(s)(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code != 200 {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body)
		}
		return rec.Body.String()
	}
	aliases := func(s *server) http.HandlerFunc {
		return s.aliases
	}
	capture := func(s *server) http.HandlerFunc {
		return s.capture
	}
	first := get(north, "/api/aliases", aliases)
	if !strings.Contains(first, `"100030"`) {
		t.Fatalf("aliases: %s", first)
	}
	// A pair taught now is not seen until the cached list expires.
	write(t, db, hopSpan{tenant: "north", device: "EMS0000050", hop: "hook:lvc.stored", op: "store", at: time.Now(), alias: "systemId:100050"})
	if again := get(north, "/api/aliases", aliases); again != first {
		t.Errorf("within the cache's time the list changed: %s", again)
	}
	time.Sleep(350 * time.Millisecond)
	if later := get(north, "/api/aliases", aliases); !strings.Contains(later, `"100050"`) {
		t.Errorf("after the cache's time the new pair is missing: %s", later)
	}
	// A watch shows in the capture list at once, cache or not, and only in its project.
	if c := get(north, "/api/capture", capture); !strings.Contains(c, `"watches":[]`) || !strings.Contains(c, `"owner.email"`) {
		t.Fatalf("capture before the watch: %s", c)
	}
	get(south, "/api/capture", capture)
	req := httptest.NewRequest("POST", "/api/devices/EMS0000030/watch", strings.NewReader(`{"minutes":5}`))
	req.SetPathValue("device", "EMS0000030")
	rec := httptest.NewRecorder()
	north.watch(rec, req)
	if rec.Code != 200 {
		t.Fatalf("watch: %d %s", rec.Code, rec.Body)
	}
	if c := get(north, "/api/capture", capture); !strings.Contains(c, `"EMS0000030"`) {
		t.Errorf("north's capture right after the watch: %s", c)
	}
	south.lists.clear("capture")
	if c := get(south, "/api/capture", capture); strings.Contains(c, "EMS0000030") {
		t.Errorf("south's capture shows north's watch: %s", c)
	}
}

func TestDBConversionsNeedMoreThanOneDevice(t *testing.T) {
	db := testStore(t)
	s := projectServer(db, "north")
	rt := journey.TypedRoute{Name: "r"}
	t0 := time.Now().Add(-10 * time.Minute)
	reading := func(device string, i int) []hopSpan {
		wh := 100.0 + float64(i)*7.3
		at := t0.Add(time.Duration(i) * time.Second)
		return []hopSpan{
			{tenant: "north", device: device, hop: "kafka:in", op: "receive", at: at, payload: fmt.Sprintf(`{"id":%d,"energy_wh":%g}`, i, wh)},
			{tenant: "north", device: device, hop: "kafka:out", op: "receive", at: at.Add(time.Millisecond), payload: fmt.Sprintf(`{"id":%d,"energy_kwh":%g}`, i, wh/1000)},
		}
	}
	var spans []hopSpan
	for i := 0; i < 25; i++ {
		spans = append(spans, reading("d1", i)...)
	}
	write(t, db, spans...)
	e, err := s.edge(context.Background(), rt, "kafka:in", "kafka:out", "svc", t0.Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range e.Relations {
		if r.Out == "energy_kwh" {
			t.Fatalf("a conversion proposed from one device: %+v", r)
		}
	}
	if e.Devices != 1 || !slices.Equal(e.Held, []string{"energy_kwh"}) {
		t.Fatalf("one device: devices %d, held %v, relations %+v", e.Devices, e.Held, e.Relations)
	}
	// A second device makes the conversion worth proposing.
	spans = nil
	for i := 0; i < 25; i++ {
		spans = append(spans, reading("d2", 100+i)...)
	}
	write(t, db, spans...)
	e, err = s.edge(context.Background(), rt, "kafka:in", "kafka:out", "svc", t0.Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, r := range e.Relations {
		found = found || (r.Out == "energy_kwh" && r.Expr == "energy_wh * 0.001")
	}
	if !found || len(e.Held) != 0 {
		t.Fatalf("two devices: held %v, relations %+v", e.Held, e.Relations)
	}
}

func TestDBSilencesAreKeptPerProjectAndEnd(t *testing.T) {
	db := testStore(t)
	north, south := projectServer(db, "north"), projectServer(db, "south")
	post := func(s *server, body string) silence {
		t.Helper()
		rec := httptest.NewRecorder()
		s.silence(rec, httptest.NewRequest("POST", "/api/silences", strings.NewReader(body)))
		if rec.Code != 200 {
			t.Fatalf("%s: %d %s", body, rec.Code, rec.Body)
		}
		var sl silence
		_ = json.Unmarshal(rec.Body.Bytes(), &sl)
		return sl
	}
	now := time.Now()
	a := post(north, `{"devices":"EMS00000*","minutes":60,"note":"firmware rollout"}`)
	post(north, `{"devices":"EMS0000099","channel":"status","minutes":120,"from":"`+now.Add(2*time.Hour).UTC().Format(time.RFC3339)+`"}`)
	if a.Until.Sub(a.From) != time.Hour || a.Devices != "EMS00000*" {
		t.Fatalf("%+v", a)
	}
	list, err := north.activeSilences(context.Background(), now)
	if err != nil || len(list) != 2 {
		t.Fatalf("north: %v %+v", err, list)
	}
	if l, _ := south.activeSilences(context.Background(), now); len(l) != 0 {
		t.Fatalf("south sees north's silences: %+v", l)
	}
	// Ending one leaves the other.
	req := httptest.NewRequest("DELETE", "/api/silences/"+a.ID, nil)
	req.SetPathValue("id", a.ID)
	rec := httptest.NewRecorder()
	north.unsilence(rec, req)
	if rec.Code != 204 {
		t.Fatalf("end: %d", rec.Code)
	}
	if l, _ := north.activeSilences(context.Background(), now); len(l) != 1 || l[0].Devices != "EMS0000099" {
		t.Fatalf("after ending one: %+v", l)
	}
	// A pattern that is not one is refused.
	rec = httptest.NewRecorder()
	north.silence(rec, httptest.NewRequest("POST", "/api/silences", strings.NewReader(`{"devices":"EMS[0"}`)))
	if rec.Code != 400 {
		t.Fatalf("bad pattern: %d", rec.Code)
	}
}
