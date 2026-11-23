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
	"net/url"
	"os"
	"os/exec"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/psardana/hopwake/internal/alias"
	"github.com/psardana/hopwake/internal/journey"
	"github.com/psardana/hopwake/internal/verdict"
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
	seq                     uint64 // numbered readings: the ID comes from it, not the time
	reason                  string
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
		if s.seq > 0 {
			k = journey.Key{Tenant: s.tenant, Device: s.device, Seq: s.seq}
		}
		attrs := map[string]string{
			"hopwake.schema": "hop/v1", "hopwake.tenant": s.tenant, "hopwake.device.id": s.device,
			"hopwake.seq": strconv.FormatUint(s.seq, 10), "hopwake.journey.id": k.ID(), "hopwake.hop": s.hop, "hopwake.op": s.op,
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
		if s.reason != "" {
			attrs["hopwake.reason"] = s.reason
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
	const stored, typ = "hook:latest.stored", "telemetry.measurement"
	write(t, db,
		hopSpan{tenant: "north", device: "SN00000030", hop: stored, op: "store", at: t0, alias: "assetId:100030", messageType: typ},
		// The system moves to another device: the newest teaching wins.
		hopSpan{tenant: "north", device: "SN00000031", hop: stored, op: "store", at: t0.Add(5 * time.Minute), alias: "assetId:100030", messageType: typ},
		hopSpan{tenant: "north", device: "SN00000040", hop: stored, op: "store", at: t0.Add(time.Minute), alias: "assetId:100040", messageType: typ},
		// A mark without an alias teaches nothing.
		hopSpan{tenant: "north", device: "SN00000041", hop: "mqtt:fleet/+/telemetry", op: "receive", at: t0.Add(2 * time.Minute), messageType: typ},
		// Another project uses the same asset ID for its own device, later still.
		hopSpan{tenant: "south", device: "SN00000099", hop: stored, op: "store", at: t0.Add(6 * time.Minute), alias: "assetId:100030", messageType: typ},
	)
	if got, want := aliasesOf(t, projectServer(db, "north")), []string{"assetId:100030=SN00000031", "assetId:100040=SN00000040"}; !slices.Equal(got, want) {
		t.Errorf("north: %v, want %v", got, want)
	}
	if got, want := aliasesOf(t, projectServer(db, "south")), []string{"assetId:100030=SN00000099"}; !slices.Equal(got, want) {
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
	write(t, db, hopSpan{tenant: "north", device: "SN00000030", hop: "hook:latest.stored", op: "store", at: t0, alias: "assetId:100030"})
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
	write(t, db, hopSpan{tenant: "north", device: "SN00000050", hop: "hook:latest.stored", op: "store", at: time.Now(), alias: "assetId:100050"})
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
	req := httptest.NewRequest("POST", "/api/devices/SN00000030/watch", strings.NewReader(`{"minutes":5}`))
	req.SetPathValue("device", "SN00000030")
	rec := httptest.NewRecorder()
	north.watch(rec, req)
	if rec.Code != 200 {
		t.Fatalf("watch: %d %s", rec.Code, rec.Body)
	}
	if c := get(north, "/api/capture", capture); !strings.Contains(c, `"SN00000030"`) {
		t.Errorf("north's capture right after the watch: %s", c)
	}
	south.lists.clear("capture")
	if c := get(south, "/api/capture", capture); strings.Contains(c, "SN00000030") {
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
	a := post(north, `{"devices":"SN000000*","minutes":60,"note":"firmware rollout"}`)
	post(north, `{"devices":"SN00000099","channel":"status","minutes":120,"from":"`+now.Add(2*time.Hour).UTC().Format(time.RFC3339)+`"}`)
	if a.Until.Sub(a.From) != time.Hour || a.Devices != "SN000000*" {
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
	if l, _ := north.activeSilences(context.Background(), now); len(l) != 1 || l[0].Devices != "SN00000099" {
		t.Fatalf("after ending one: %+v", l)
	}
	// A pattern that is not one is refused.
	rec = httptest.NewRecorder()
	north.silence(rec, httptest.NewRequest("POST", "/api/silences", strings.NewReader(`{"devices":"SN[0"}`)))
	if rec.Code != 400 {
		t.Fatalf("bad pattern: %d", rec.Code)
	}
}

// A device that counted again from the start gives a journey ID again; the
// journey view shows one reading, the newest or the one asked for, with its
// payloads, and says when the others were.
func TestDBJourneyShowsOneReadingWhenAnIDComesBack(t *testing.T) {
	db := testStore(t)
	s := projectServer(db, "north")
	s.rules.Route = []journey.Step{{Hop: "kafka:in"}, {Hop: "kafka:out", Via: "svc"}, {Hop: "hook:store.stored", Via: "store"}}
	day1 := time.Now().Add(-26 * time.Hour).Truncate(time.Second)
	day2 := day1.Add(24 * time.Hour)
	ms := time.Millisecond
	write(t, db,
		hopSpan{tenant: "north", device: "dev-1", hop: "kafka:in", op: "receive", at: day1, seq: 7},
		hopSpan{tenant: "north", device: "dev-1", hop: "kafka:out", op: "receive", at: day1.Add(5 * ms), seq: 7},
		hopSpan{tenant: "north", device: "dev-1", hop: "hook:store.stored", op: "store", at: day1.Add(9 * ms), seq: 7},
		// A day later the device restarted and counts 7 again; the reading stops at svc.
		hopSpan{tenant: "north", device: "dev-1", hop: "kafka:in", op: "receive", at: day2, seq: 7, payload: `{"seq":7}`},
	)
	id := journey.Key{Tenant: "north", Device: "dev-1", Seq: 7}.ID()
	type other struct {
		First, Last time.Time
		Hops        int
	}
	get := func(query string) ([]readingHop, []other) {
		t.Helper()
		rec := httptest.NewRecorder()
		r := httptest.NewRequest("GET", "/api/journeys/"+id+query, nil)
		r.SetPathValue("id", id)
		s.journey(rec, r)
		if rec.Code != 200 {
			t.Fatalf("%s: %d %s", query, rec.Code, rec.Body)
		}
		var body struct {
			Hops   []readingHop `json:"hops"`
			Others []other      `json:"others"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return body.Hops, body.Others
	}
	hops, others := get("")
	if len(hops) != 1 || hops[0].Hop != "kafka:in" || !hops[0].At.Equal(day2) || hops[0].Payload != `{"seq":7}` {
		t.Fatalf("newest reading: %+v", hops)
	}
	if len(others) != 1 || !others[0].First.Equal(day1) || others[0].Hops != 3 {
		t.Fatalf("others: %+v", others)
	}
	hops, others = get("?at=" + url.QueryEscape(day1.Add(ms).Format(time.RFC3339Nano)))
	if len(hops) != 3 || hops[2].Hop != "hook:store.stored" || len(others) != 1 || !others[0].First.Equal(day2) {
		t.Fatalf("the reading a day earlier: %+v, others %+v", hops, others)
	}
}

// twoHops is a project whose readings go kafka:in → kafka:out through svc.
func twoHops(db driver.Conn, tenant string) *server {
	s := projectServer(db, tenant)
	s.rules.Route = []journey.Step{{Hop: "kafka:in"}, {Hop: "kafka:out", Via: "svc"}}
	return s
}

// fleetStates is the fleet page's verdicts as device → state[@stopped after].
func fleetStates(t *testing.T, s *server) map[string]string {
	t.Helper()
	v, err := s.fleetView(context.Background(), 15*time.Minute, false)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, d := range v["devices"].([]fleetDevice) {
		out[d.Device] = string(d.State)
		if d.StoppedAfter != "" {
			out[d.Device] += "@" + d.StoppedAfter
		}
	}
	return out
}

func TestDBFleetJudgesEachDeviceWithinItsProject(t *testing.T) {
	db := testStore(t)
	north, south := twoHops(db, "north"), twoHops(db, "south")
	north.expected = []string{"ok-1", "stops-1", "never-1"}
	t0 := time.Now().Add(-75 * time.Second)
	var spans []hopSpan
	for i := uint64(1); i <= 5; i++ {
		at := t0.Add(time.Duration(i) * 10 * time.Second)
		spans = append(spans,
			hopSpan{tenant: "north", device: "ok-1", hop: "kafka:in", op: "receive", at: at, seq: i},
			hopSpan{tenant: "north", device: "ok-1", hop: "kafka:out", op: "receive", at: at.Add(20 * time.Millisecond), seq: i},
			hopSpan{tenant: "north", device: "stops-1", hop: "kafka:in", op: "receive", at: at, seq: i},
			// The same name in another project reaches every hop there.
			hopSpan{tenant: "south", device: "stops-1", hop: "kafka:in", op: "receive", at: at, seq: i},
			hopSpan{tenant: "south", device: "stops-1", hop: "kafka:out", op: "receive", at: at.Add(20 * time.Millisecond), seq: i},
		)
	}
	write(t, db, spans...)
	// On one core, and split over several as a large fleet is.
	defer func(n int) { judgeChunk = n }(judgeChunk)
	for _, chunk := range []int{judgeChunk, 1} {
		judgeChunk = chunk
		north.sights = fleetCache{}
		got := fleetStates(t, north)
		want := map[string]string{"ok-1": "ok", "stops-1": "stopped@kafka:in", "never-1": "unknown"}
		for d, w := range want {
			if got[d] != w {
				t.Errorf("north, %d devices a worker, %s: %q, want %q", chunk, d, got[d], w)
			}
		}
		if len(got) != len(want) {
			t.Errorf("north lists %v", got)
		}
	}
	if got := fleetStates(t, south); len(got) != 1 || got["stops-1"] != "ok" {
		t.Errorf("south: %v", got)
	}
}

// The fleet keeps its sightings between rounds and reads only what arrived
// since; a large fleet lists only devices with trouble and counts the rest.
func TestDBFleetRoundsReadWhatArrivedSince(t *testing.T) {
	db := testStore(t)
	s := twoHops(db, "rounds")
	t0 := time.Now().Add(-75 * time.Second)
	var spans []hopSpan
	for i := uint64(1); i <= 5; i++ {
		at := t0.Add(time.Duration(i) * 10 * time.Second)
		spans = append(spans,
			hopSpan{tenant: "rounds", device: "a", hop: "kafka:in", op: "receive", at: at, seq: i},
			hopSpan{tenant: "rounds", device: "a", hop: "kafka:out", op: "receive", at: at.Add(20 * time.Millisecond), seq: i},
			hopSpan{tenant: "rounds", device: "b", hop: "kafka:in", op: "receive", at: at, seq: i})
	}
	write(t, db, spans...)
	if got := fleetStates(t, s); got["a"] != "ok" || got["b"] != "stopped@kafka:in" || len(got) != 2 {
		t.Fatalf("first round: %v", got)
	}
	// b's readings now arrive at the second hop, and c appears: both are
	// read by the next round, from what was inserted since the first.
	var more []hopSpan
	for i := uint64(1); i <= 5; i++ {
		at := t0.Add(time.Duration(i) * 10 * time.Second)
		more = append(more,
			hopSpan{tenant: "rounds", device: "b", hop: "kafka:out", op: "receive", at: at.Add(20 * time.Millisecond), seq: i},
			hopSpan{tenant: "rounds", device: "c", hop: "kafka:in", op: "receive", at: at, seq: i})
	}
	write(t, db, more...)
	if got := fleetStates(t, s); got["b"] != "ok" || got["c"] != "stopped@kafka:in" || len(got) != 3 {
		t.Fatalf("second round: %v", got)
	}
	t.Setenv("HOPWAKE_FLEET_LIST_MAX", "2")
	v, err := s.fleetView(context.Background(), 15*time.Minute, false)
	if err != nil {
		t.Fatal(err)
	}
	if ds := v["devices"].([]fleetDevice); len(ds) != 1 || ds[0].Device != "c" || v["devices_total"] != 3 || v["healthy_not_listed"] != 2 {
		t.Fatalf("large fleet: %d listed, %v total, %v healthy", len(ds), v["devices_total"], v["healthy_not_listed"])
	}
}

func TestDBDevicePageSaysWhereReadingsStop(t *testing.T) {
	db := testStore(t)
	s := twoHops(db, "north")
	t0 := time.Now().Add(-75 * time.Second)
	for i := uint64(1); i <= 4; i++ {
		write(t, db, hopSpan{tenant: "north", device: "stops-1", hop: "kafka:in", op: "receive", at: t0.Add(time.Duration(i) * 10 * time.Second), seq: i})
	}
	get := func(device string) (int, verdict.Verdict) {
		t.Helper()
		rec := httptest.NewRecorder()
		r := httptest.NewRequest("GET", "/api/devices/"+device, nil)
		r.SetPathValue("device", device)
		s.device(rec, r)
		var body struct {
			Verdict verdict.Verdict `json:"verdict"`
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &body)
		return rec.Code, body.Verdict
	}
	code, v := get("stops-1")
	if code != 200 || v.State != verdict.Stopped || v.StoppedAfter != "kafka:in" || !strings.Contains(v.Sentence, "readings stop at svc") {
		t.Fatalf("%d %+v", code, v)
	}
	// Another project's device is not this project's.
	write(t, db, hopSpan{tenant: "south", device: "south-1", hop: "kafka:in", op: "receive", at: t0, seq: 1})
	if _, v := get("south-1"); v.State == verdict.Stopped || v.State == verdict.OK {
		t.Fatalf("south's device judged in north: %+v", v)
	}
}

// Readings that arrive at the next hop but cannot be numbered there, such as
// a value a gateway now forwards in another encoding: the fleet and the
// device page say so, and why, apart from readings the hop never had.
func TestDBUnnumberedReadingsAreToldApart(t *testing.T) {
	db := testStore(t)
	s := twoHops(db, "north")
	why := `"value" holds an object, not a sequence number`
	t0 := time.Now().Add(-75 * time.Second)
	for i := uint64(1); i <= 4; i++ {
		at := t0.Add(time.Duration(i) * 10 * time.Second)
		write(t, db,
			hopSpan{tenant: "north", device: "reencoded", hop: "kafka:in", op: "receive", at: at, seq: i},
			hopSpan{tenant: "north", device: "reencoded", hop: journey.UnnumberedHop("kafka:out"), op: "error", at: at.Add(20 * time.Millisecond), reason: why},
			hopSpan{tenant: "north", device: "dropped", hop: "kafka:in", op: "receive", at: at, seq: i})
	}
	v, err := s.fleetView(context.Background(), 15*time.Minute, false)
	if err != nil {
		t.Fatal(err)
	}
	byDevice := map[string]fleetDevice{}
	for _, d := range v["devices"].([]fleetDevice) {
		byDevice[d.Device] = d
	}
	re, dr := byDevice["reencoded"], byDevice["dropped"]
	if re.State != verdict.Stopped || re.StoppedAfter != "kafka:in" || len(re.Channels) != 1 || !re.Channels[0].Unnumbered || re.Channels[0].Broken != "kafka:out" || re.Channels[0].BrokenReason != why {
		t.Fatalf("re-encoded: %+v", re)
	}
	if dr.State != verdict.Stopped || dr.Channels != nil {
		t.Fatalf("dropped: %+v", dr)
	}
	rec := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/api/devices/reencoded", nil)
	r.SetPathValue("device", "reencoded")
	s.device(rec, r)
	var body struct {
		Verdict verdict.Verdict `json:"verdict"`
		Hops    []hopStat       `json:"hops"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	if body.Verdict.State != verdict.Stopped || body.Verdict.Unnumbered != 4 || body.Verdict.UnnumberedAt != "kafka:out" || !strings.Contains(body.Verdict.Sentence, "could not be numbered there: "+why) {
		t.Fatalf("%d %+v", rec.Code, body.Verdict)
	}
	for _, h := range body.Hops {
		if h.Hop == "kafka:out" && (h.Invalid != 4 || h.Count != 0 || h.InvalidReason != why) {
			t.Fatalf("kafka:out counts unnumbered readings as seen: %+v", h)
		}
		if strings.Contains(h.Hop, "#") {
			t.Fatalf("a side hop on the device page: %+v", h)
		}
	}
}

func TestDBATapThatStopsWatchingIsBlindNotALoss(t *testing.T) {
	db := testStore(t)
	s := twoHops(db, "north")
	now := time.Now()
	from := now.Add(-10 * time.Minute)
	beat := func(tenant, hop string, at time.Time, connected bool) {
		t.Helper()
		batch, err := db.PrepareBatch(context.Background(), "INSERT INTO otel_traces (Timestamp, TraceId, SpanId, SpanName, SpanKind, ServiceName, SpanAttributes)")
		if err != nil {
			t.Fatal(err)
		}
		attrs := map[string]string{"hopwake.schema": "tap/v1", "hopwake.tenant": tenant, "hopwake.hop": hop,
			"hopwake.tap.id": "tap-1", "hopwake.tap.connected": strconv.FormatBool(connected), "hopwake.tap.every_ms": "5000"}
		if err := batch.Append(at, "00000000000000000000000000000000", "0000000000000001", "tap health", "Internal", "tap", attrs); err != nil {
			t.Fatal(err)
		}
		if err := batch.Send(); err != nil {
			t.Fatal(err)
		}
	}
	// kafka:in is watched throughout; kafka:out loses its connection five minutes ago.
	for at := from; at.Before(now); at = at.Add(5 * time.Second) {
		beat("north", "kafka:in", at, true)
		beat("north", "kafka:out", at, at.Before(now.Add(-5*time.Minute)))
		beat("south", "kafka:in", at, false) // another project's tap says nothing about this one
	}
	blind, err := s.blindness(context.Background(), from, now)
	if err != nil {
		t.Fatal(err)
	}
	out := blind["kafka:out"]
	if len(blind) != 1 || out == nil || !out.Away || out.From.Before(now.Add(-6*time.Minute)) {
		t.Fatalf("blind hops: %+v", blind)
	}
}

func TestDBStartShowsWhatHasArrived(t *testing.T) {
	db := testStore(t)
	s := twoHops(db, "north")
	s.rules.Sources = []journey.Source{{Name: "the broker", Kind: "kafka", Match: "in"}}
	type startBody struct {
		Hops        []startHop `json:"hops"`
		DevicesSeen uint64     `json:"devices_seen"`
		Newest      *struct {
			Device string `json:"device"`
		} `json:"newest"`
	}
	get := func() startBody {
		t.Helper()
		rec := httptest.NewRecorder()
		s.start(rec, httptest.NewRequest("GET", "/api/start", nil))
		if rec.Code != 200 {
			t.Fatalf("%d %s", rec.Code, rec.Body)
		}
		var b startBody
		if err := json.Unmarshal(rec.Body.Bytes(), &b); err != nil {
			t.Fatal(err)
		}
		return b
	}
	b := get()
	if b.DevicesSeen != 0 || b.Newest != nil || len(b.Hops) != 2 || b.Hops[0].Source != "the broker" || b.Hops[0].LastSeen != nil || b.Hops[0].TapBeat != nil {
		t.Fatalf("an empty project: %+v", b)
	}
	// A tap starts reporting, then the first reading reaches the first hop.
	now := time.Now()
	batch, err := db.PrepareBatch(context.Background(), "INSERT INTO otel_traces (Timestamp, TraceId, SpanId, SpanName, SpanKind, ServiceName, SpanAttributes)")
	if err != nil {
		t.Fatal(err)
	}
	attrs := map[string]string{"hopwake.schema": "tap/v1", "hopwake.tenant": "north", "hopwake.hop": "kafka:in", "hopwake.tap.id": "tap-1", "hopwake.tap.connected": "true", "hopwake.tap.every_ms": "5000"}
	if err := batch.Append(now, "00000000000000000000000000000000", "0000000000000001", "tap health", "Internal", "tap", attrs); err != nil {
		t.Fatal(err)
	}
	if err := batch.Send(); err != nil {
		t.Fatal(err)
	}
	write(t, db, hopSpan{tenant: "north", device: "first-1", hop: "kafka:in", op: "receive", at: now, seq: 1})
	b = get()
	in := b.Hops[0]
	if b.DevicesSeen != 1 || b.Newest == nil || b.Newest.Device != "first-1" || in.LastSeen == nil || in.TapBeat == nil || !in.Connected || b.Hops[1].LastSeen != nil {
		t.Fatalf("after the first reading: %+v, hops %+v", b, b.Hops)
	}
}

// The storage estimate reads the tables' sizes and what the last hour added,
// and what sampling would need.
func TestDBStorageEstimate(t *testing.T) {
	db := testStore(t)
	s := twoHops(db, "storage")
	var spans []hopSpan
	for i := uint64(1); i <= 20; i++ {
		spans = append(spans, hopSpan{tenant: "storage", device: "a", hop: "kafka:in", op: "receive", at: time.Now().Add(-time.Duration(i) * time.Second), seq: i})
	}
	write(t, db, spans...)
	v, err := s.storageEstimate(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(v.Tables) != 5 || v.PerDay == 0 || len(v.Options) != 3 || v.Options[0].N != 1 || v.Options[2].Steady > v.Options[0].Steady {
		t.Fatalf("estimate: %+v", v)
	}
}
