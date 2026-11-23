// Command journey serves device journeys from the hop events in ClickHouse:
// what each recent reading of a device reached, and a verdict on where its
// data stops.
package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"maps"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/psardana/hopwake/internal/access"
	"github.com/psardana/hopwake/internal/alias"
	"github.com/psardana/hopwake/internal/journey"
	"github.com/psardana/hopwake/internal/shape"
	"github.com/psardana/hopwake/internal/verdict"
)

// The device-ordered store: one row per hop event, filled from the raw spans
// the collector writes, ordered so that one device's history is one range.
var schema = []string{
	`CREATE TABLE IF NOT EXISTS hop_events (
		tenant LowCardinality(String),
		device String,
		ts DateTime64(9),
		journey_id String,
		seq UInt64,
		hop LowCardinality(String),
		op LowCardinality(String),
		correlation LowCardinality(String),
		bytes UInt32,
		schema_fp LowCardinality(String),
		reason String,
		message_type LowCardinality(String),
		alias String,
		child String,
		schema_ref String
	) ENGINE = MergeTree
	PARTITION BY toDate(ts)
	ORDER BY (tenant, device, ts)
	TTL toDateTime(ts) + INTERVAL 30 DAY
	SETTINGS ttl_only_drop_parts = 1`,
	// Stores created by hop/v0 lack the shape column.
	`ALTER TABLE hop_events ADD COLUMN IF NOT EXISTS schema_fp LowCardinality(String)`,
	`ALTER TABLE hop_events ADD COLUMN IF NOT EXISTS reason String`,
	`ALTER TABLE hop_events ADD COLUMN IF NOT EXISTS message_type LowCardinality(String)`,
	`ALTER TABLE hop_events ADD COLUMN IF NOT EXISTS alias String`,
	`ALTER TABLE hop_events ADD COLUMN IF NOT EXISTS child String`,
	`ALTER TABLE hop_events ADD COLUMN IF NOT EXISTS schema_ref String`,
	// The view is replaced on every start so that it always matches this code.
	`DROP VIEW IF EXISTS hop_events_mv`,
	`CREATE MATERIALIZED VIEW hop_events_mv TO hop_events AS
	SELECT
		SpanAttributes['hopwake.tenant'] AS tenant,
		SpanAttributes['hopwake.device.id'] AS device,
		Timestamp AS ts,
		TraceId AS journey_id,
		toUInt64OrZero(SpanAttributes['hopwake.seq']) AS seq,
		SpanAttributes['hopwake.hop'] AS hop,
		SpanAttributes['hopwake.op'] AS op,
		SpanAttributes['hopwake.correlation'] AS correlation,
		toUInt32OrZero(SpanAttributes['hopwake.payload.bytes']) AS bytes,
		SpanAttributes['hopwake.schema.fp'] AS schema_fp,
		SpanAttributes['hopwake.reason'] AS reason,
		SpanAttributes['hopwake.message.type'] AS message_type,
		SpanAttributes['hopwake.device.alias'] AS alias,
		SpanAttributes['hopwake.device.child'] AS child,
		SpanAttributes['hopwake.schema.ref'] AS schema_ref
	FROM otel_traces
	WHERE SpanAttributes['hopwake.schema'] IN ('hop/v0', 'hop/v1')`,
	// One row per shape per hop and tap start: the fields arrive with the first
	// event of a shape. Read with min(first_seen) per shape.
	`CREATE TABLE IF NOT EXISTS shapes (
		tenant LowCardinality(String),
		hop LowCardinality(String),
		fingerprint String,
		fields String,
		first_seen DateTime64(9)
	) ENGINE = MergeTree
	ORDER BY (tenant, hop, fingerprint)`,
	`DROP VIEW IF EXISTS shapes_mv`,
	`CREATE MATERIALIZED VIEW shapes_mv TO shapes AS
	SELECT
		SpanAttributes['hopwake.tenant'] AS tenant,
		SpanAttributes['hopwake.hop'] AS hop,
		SpanAttributes['hopwake.schema.fp'] AS fingerprint,
		SpanAttributes['hopwake.shape.fields'] AS fields,
		Timestamp AS first_seen
	FROM otel_traces
	WHERE SpanAttributes['hopwake.shape.fields'] != ''`,
	// The tap's own health per hop, every few seconds.
	`CREATE TABLE IF NOT EXISTS tap_health (
		tenant LowCardinality(String),
		hop LowCardinality(String),
		ts DateTime64(9),
		tap String,
		connected UInt8,
		seen UInt32,
		missed UInt32,
		delay_ms UInt32,
		every_ms UInt32,
		sample UInt32
	) ENGINE = MergeTree
	PARTITION BY toDate(ts)
	ORDER BY (tenant, hop, ts)
	TTL toDateTime(ts) + INTERVAL 30 DAY
	SETTINGS ttl_only_drop_parts = 1`,
	// One reading in how many the tap sends hop events for; 0 from taps
	// that do not say.
	`ALTER TABLE tap_health ADD COLUMN IF NOT EXISTS sample UInt32`,
	`DROP VIEW IF EXISTS tap_health_mv`,
	`CREATE MATERIALIZED VIEW tap_health_mv TO tap_health AS
	SELECT
		SpanAttributes['hopwake.tenant'] AS tenant,
		SpanAttributes['hopwake.hop'] AS hop,
		Timestamp AS ts,
		SpanAttributes['hopwake.tap.id'] AS tap,
		SpanAttributes['hopwake.tap.connected'] = 'true' AS connected,
		toUInt32OrZero(SpanAttributes['hopwake.tap.seen']) AS seen,
		toUInt32OrZero(SpanAttributes['hopwake.tap.missed']) AS missed,
		toUInt32OrZero(SpanAttributes['hopwake.tap.delay_ms']) AS delay_ms,
		toUInt32OrZero(SpanAttributes['hopwake.tap.every_ms']) AS every_ms,
		toUInt32OrZero(SpanAttributes['hopwake.tap.sample']) AS sample
	FROM otel_traces
	WHERE SpanAttributes['hopwake.schema'] = 'tap/v1'`,
	// Watch mode: who watched which device until when. Every change is a new
	// row, so the table is also the log; the newest row per device counts.
	`CREATE TABLE IF NOT EXISTS watches (
		tenant LowCardinality(String),
		device String,
		until DateTime64(3),
		by String,
		note String,
		at DateTime64(3)
	) ENGINE = MergeTree
	ORDER BY (tenant, device, at)`,
	// Alerts: every device's stop or recovery that was told, by
	// group, so a restarted service neither repeats nor forgets one.
	`CREATE TABLE IF NOT EXISTS alerts (
		tenant LowCardinality(String),
		group_key String,
		device String,
		event LowCardinality(String),
		title String,
		sent UInt8,
		at DateTime64(3)
	) ENGINE = MergeTree
	ORDER BY (tenant, group_key, device, at)
	TTL toDateTime(at) + INTERVAL 30 DAY`,
	// Payloads of watched devices, as the tap sent them (already redacted).
	`CREATE TABLE IF NOT EXISTS payload_samples (
		tenant LowCardinality(String),
		device String,
		ts DateTime64(9),
		journey_id String,
		seq UInt64,
		hop LowCardinality(String),
		payload String,
		message_type LowCardinality(String)
	) ENGINE = MergeTree
	ORDER BY (tenant, device, ts)
	TTL toDateTime(ts) + INTERVAL 24 HOUR`,
	// Mappings are proposed per channel, so a sample keeps its message type.
	`ALTER TABLE payload_samples ADD COLUMN IF NOT EXISTS message_type LowCardinality(String)`,
	`DROP VIEW IF EXISTS payload_samples_mv`,
	`CREATE MATERIALIZED VIEW payload_samples_mv TO payload_samples AS
	SELECT
		SpanAttributes['hopwake.tenant'] AS tenant,
		SpanAttributes['hopwake.device.id'] AS device,
		Timestamp AS ts,
		TraceId AS journey_id,
		toUInt64OrZero(SpanAttributes['hopwake.seq']) AS seq,
		SpanAttributes['hopwake.hop'] AS hop,
		SpanAttributes['hopwake.payload'] AS payload,
		SpanAttributes['hopwake.message.type'] AS message_type
	FROM otel_traces
	WHERE SpanAttributes['hopwake.payload'] != ''`,
	// Silences of alerts (HW-111); every change is a row, the newest counts.
	`CREATE TABLE IF NOT EXISTS silences (
		tenant LowCardinality(String),
		id String,
		devices String,
		channel String,
		start DateTime64(3),
		until DateTime64(3),
		by String,
		note String,
		removed UInt8,
		at DateTime64(3)
	) ENGINE = MergeTree
	ORDER BY (tenant, id, at)
	TTL toDateTime(at) + INTERVAL 90 DAY`,
	// Aggregated outputs and how to find the readings behind them.
	`CREATE TABLE IF NOT EXISTS window_records (
		tenant LowCardinality(String),
		hop LowCardinality(String),
		ts DateTime64(9),
		op LowCardinality(String),
		group_key String,
		window_start DateTime64(3),
		window_end DateTime64(3),
		input_hop LowCardinality(String),
		inputs UInt32,
		device_count UInt32,
		devices Array(String),
		device_digest String,
		output String
	) ENGINE = MergeTree
	ORDER BY (tenant, group_key, window_start)
	TTL toDateTime(ts) + INTERVAL 30 DAY`,
	`DROP VIEW IF EXISTS window_records_mv`,
	`CREATE MATERIALIZED VIEW window_records_mv TO window_records AS
	SELECT
		SpanAttributes['hopwake.tenant'] AS tenant,
		SpanAttributes['hopwake.hop'] AS hop,
		Timestamp AS ts,
		SpanAttributes['hopwake.window.op'] AS op,
		SpanAttributes['hopwake.window.key'] AS group_key,
		parseDateTime64BestEffort(SpanAttributes['hopwake.window.start'], 3) AS window_start,
		parseDateTime64BestEffort(SpanAttributes['hopwake.window.end'], 3) AS window_end,
		SpanAttributes['hopwake.window.input_hop'] AS input_hop,
		toUInt32OrZero(SpanAttributes['hopwake.window.inputs']) AS inputs,
		toUInt32OrZero(SpanAttributes['hopwake.window.device_count']) AS device_count,
		arrayFilter(x -> x != '', splitByChar(',', SpanAttributes['hopwake.window.devices'])) AS devices,
		SpanAttributes['hopwake.window.device_digest'] AS device_digest,
		SpanAttributes['hopwake.window.output'] AS output
	FROM otel_traces
	WHERE SpanAttributes['hopwake.schema'] = 'window/v1'`,
	// The last time each hop saw each device, per day: what the fleet view
	// needs over long windows, without reading every hop event of them.
	`CREATE TABLE IF NOT EXISTS hop_last_seen (
		tenant LowCardinality(String),
		day Date,
		device String,
		hop LowCardinality(String),
		message_type LowCardinality(String),
		child String,
		last SimpleAggregateFunction(max, DateTime64(9)),
		n SimpleAggregateFunction(sum, UInt64),
		inserted SimpleAggregateFunction(max, DateTime64(3))
	) ENGINE = AggregatingMergeTree
	PARTITION BY day
	ORDER BY (tenant, day, device, hop, message_type, child)
	TTL day + INTERVAL 30 DAY
	SETTINGS ttl_only_drop_parts = 1`,
	// Stores from before device kinds lack the child; a new column may join
	// the end of the sorting key.
	`ALTER TABLE hop_last_seen ADD COLUMN IF NOT EXISTS child String AFTER message_type, MODIFY ORDER BY (tenant, day, device, hop, message_type, child)`,
	// When each row was inserted, so the fleet reads only what arrived since
	// its last round (sightings.go). Rows from before read as 1970: old.
	`ALTER TABLE hop_last_seen ADD COLUMN IF NOT EXISTS inserted SimpleAggregateFunction(max, DateTime64(3))`,
	`ALTER TABLE hop_last_seen ADD INDEX IF NOT EXISTS inserted_minmax inserted TYPE minmax GRANULARITY 1`,
	`DROP VIEW IF EXISTS hop_last_seen_mv`,
	`CREATE MATERIALIZED VIEW hop_last_seen_mv TO hop_last_seen AS
	SELECT
		SpanAttributes['hopwake.tenant'] AS tenant,
		toDate(Timestamp) AS day,
		SpanAttributes['hopwake.device.id'] AS device,
		-- A hook's drop marks are no sighting of the reading at its hop: they
		-- are kept apart, as the hop's refusals (journey.DroppedHop).
		if(SpanAttributes['hopwake.op'] = 'drop' AND startsWith(SpanAttributes['hopwake.hop'], 'hook:'),
			concat(SpanAttributes['hopwake.hop'], '#dropped'), SpanAttributes['hopwake.hop']) AS hop,
		SpanAttributes['hopwake.message.type'] AS message_type,
		SpanAttributes['hopwake.device.child'] AS child,
		Timestamp AS last,
		toUInt64(1) AS n,
		now64(3) AS inserted
	FROM otel_traces
	WHERE SpanAttributes['hopwake.schema'] IN ('hop/v0', 'hop/v1')`,
	// The group each device was last seen in, per group name (rules: groups),
	// such as its plant: what the fleet by group and group alerts read.
	`CREATE TABLE IF NOT EXISTS device_groups (
		tenant LowCardinality(String),
		device String,
		name LowCardinality(String),
		value String,
		last DateTime64(9),
		inserted DateTime64(3)
	) ENGINE = ReplacingMergeTree(last)
	ORDER BY (tenant, name, device)
	TTL toDateTime(last) + INTERVAL 30 DAY`,
	`ALTER TABLE device_groups ADD COLUMN IF NOT EXISTS inserted DateTime64(3)`,
	`ALTER TABLE device_groups ADD INDEX IF NOT EXISTS inserted_minmax inserted TYPE minmax GRANULARITY 1`,
	`DROP VIEW IF EXISTS device_groups_mv`,
	`CREATE MATERIALIZED VIEW device_groups_mv TO device_groups AS
	SELECT
		SpanAttributes['hopwake.tenant'] AS tenant,
		SpanAttributes['hopwake.device.id'] AS device,
		substring(k, 15) AS name,
		SpanAttributes[k] AS value,
		Timestamp AS last,
		now64(3) AS inserted
	FROM otel_traces
	ARRAY JOIN arrayFilter(x -> startsWith(x, 'hopwake.group.'), mapKeys(SpanAttributes)) AS k
	WHERE SpanAttributes['hopwake.schema'] IN ('hop/v0', 'hop/v1') AND SpanAttributes[k] != ''`,
	// Every message per device, hop and five minutes, sampled or not.
	`CREATE TABLE IF NOT EXISTS device_counters (
		tenant LowCardinality(String),
		device String,
		hop LowCardinality(String),
		bucket DateTime,
		n SimpleAggregateFunction(sum, UInt64),
		errors SimpleAggregateFunction(sum, UInt64),
		last_seen SimpleAggregateFunction(max, DateTime64(3)),
		inserted SimpleAggregateFunction(max, DateTime64(3))
	) ENGINE = AggregatingMergeTree
	ORDER BY (tenant, device, hop, bucket)
	TTL bucket + INTERVAL 30 DAY`,
	`ALTER TABLE device_counters ADD COLUMN IF NOT EXISTS inserted SimpleAggregateFunction(max, DateTime64(3))`,
	`ALTER TABLE device_counters ADD INDEX IF NOT EXISTS inserted_minmax inserted TYPE minmax GRANULARITY 1`,
	`DROP VIEW IF EXISTS device_counters_mv`,
	`CREATE MATERIALIZED VIEW device_counters_mv TO device_counters AS
	SELECT
		SpanAttributes['hopwake.tenant'] AS tenant,
		c.1 AS device,
		SpanAttributes['hopwake.hop'] AS hop,
		toStartOfFiveMinutes(Timestamp) AS bucket,
		toUInt64(c.2) AS n,
		toUInt64(c.3) AS errors,
		fromUnixTimestamp64Milli(toInt64(c.4)) AS last_seen,
		now64(3) AS inserted
	FROM otel_traces
	ARRAY JOIN arrayZip(
		splitByChar(',', SpanAttributes['hopwake.counts.devices']),
		arrayMap(x -> toUInt64OrZero(x), splitByChar(',', SpanAttributes['hopwake.counts.n'])),
		arrayMap(x -> toUInt64OrZero(x), splitByChar(',', SpanAttributes['hopwake.counts.errors'])),
		arrayMap(x -> toInt64OrZero(x), splitByChar(',', SpanAttributes['hopwake.counts.last_ms']))) AS c
	WHERE SpanAttributes['hopwake.schema'] = 'counts/v1'`,
}

//go:embed web
var webFiles embed.FS

// A device ID: letters, digits and ._:- in parts joined by "/", as
// Sparkplug B names devices (group/edge/device); at most 128 characters.
var validID = regexp.MustCompile(`^[A-Za-z0-9._:-]+(/[A-Za-z0-9._:-]+)*$`)

func validDevice(s string) bool { return len(s) <= 128 && validID.MatchString(s) }

type server struct {
	maxWindow time.Duration // the longest window offered: the retention
	db        driver.Conn
	rules     *journey.Config
	grace     time.Duration
	expected  []string // devices that should report; empty when no fleet file is given
	// The groups the fleet file gives devices (group name → device → group),
	// which stand over the groups seen in their readings.
	fleetGroups map[string]map[string]string
	span        time.Duration // the longest a reading may take across all hops
	lists       listCache     // the lists taps and hooks poll, cached briefly
	sights      fleetCache    // the fleet's sightings, kept between rounds
	store       storageCache  // the disk estimate, kept a few minutes
	rawKeep     time.Duration // how long raw spans are kept
}

func main() {
	rulesPath := flag.String("rules", env("JOURNEY_RULES", "reference/journey-rules.yaml"), "journey ID rules with the expected route")
	addr := flag.String("clickhouse", env("JOURNEY_CLICKHOUSE", "localhost:9000"), "ClickHouse native address")
	listen := flag.String("listen", env("JOURNEY_LISTEN", ":8090"), "HTTP address")
	grace := flag.Duration("grace", 15*time.Second, "how long a reading may take before it is judged")
	span := flag.Duration("journey-span", 60*time.Second, "events with the same journey ID further apart than this are different readings (a device reboot restarts its sequence)")
	fleetPath := flag.String("fleet", env("JOURNEY_FLEET", ""), "file listing the devices that should report, one per line (optional)")
	keepFlag := flag.String("retention", env("HOPWAKE_RETENTION", "30d"), "how long hop events, counters and tap health are kept, and the longest window the view offers: 30d, 72h, …")
	rawFlag := flag.String("raw-retention", env("HOPWAKE_RAW_RETENTION", "1d"), "how long the raw spans are kept; only the views that copy them into hop events read them, so a day is enough")
	projectsPath := flag.String("projects", env("JOURNEY_PROJECTS", ""), "projects file: several projects (tenants) in one service, each with its rules and fleet; without it, one project from -rules and -fleet")
	accessPath := flag.String("access", env("HOPWAKE_ACCESS", ""), "access file: who may read and watch which project, and the machine tokens; required")
	payloadFlag := flag.String("payload-retention", env("HOPWAKE_PAYLOAD_RETENTION", "24h"), "how long payloads captured in watch mode are kept")
	flag.Parse()
	keep, err := parseRetention(*keepFlag)
	if err != nil {
		log.Fatalf("retention: %v", err)
	}
	raw, err := parseRetention(*rawFlag)
	if err != nil {
		log.Fatalf("raw-retention: %v", err)
	}
	payloads, err := parseRetention(*payloadFlag)
	if err != nil {
		log.Fatalf("payload-retention: %v", err)
	}

	specs := []projectSpec{{Rules: *rulesPath, Fleet: *fleetPath}}
	if *projectsPath != "" {
		if specs, err = loadProjects(*projectsPath); err != nil {
			log.Fatal(err)
		}
	}
	var projects []project
	for _, spec := range specs {
		p, err := spec.load()
		if err != nil {
			log.Fatal(err)
		}
		projects = append(projects, p)
	}
	ret := retention{keep: keep, raw: raw, payloads: payloads}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{*addr},
		Auth: clickhouse.Auth{
			Database: env("JOURNEY_DB", "hopwake"),
			Username: env("JOURNEY_USER", "hopwake"),
			Password: env("JOURNEY_PASSWORD", "hopwake"),
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := ensureSchema(ctx, db, ret); err != nil {
		log.Fatal(err)
	}
	log.Printf("keeping hop events %s, raw spans %s, watched payloads %s", ret.keep, ret.raw, ret.payloads)

	g, err := newGuard(ctx, *accessPath)
	if err != nil {
		log.Fatal(err)
	}
	web, _ := fs.Sub(webFiles, "web")
	mux := newMux(g, projects, func(p project) *server {
		// A reading kept at a hop that holds readings stays one reading
		// however long it waited there.
		srv := &server{db: db, rules: p.rules, grace: *grace, expected: p.expected, fleetGroups: p.groups, span: *span + p.rules.LongestHold(), maxWindow: ret.keep, rawKeep: ret.raw}
		if p.rules.Alerts != nil {
			// A channel that cannot be set up (a missing variable) turns this
			// project's alerts off and says so; the view keeps serving.
			if err := startAlerter(ctx, srv, os.Getenv("HOPWAKE_PUBLIC_URL"), os.Getenv); err != nil {
				log.Printf("project %s: alerts are OFF: %v", p.name, err)
			}
		}
		return srv
	}, http.FileServerFS(web))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := db.Ping(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, map[string]bool{"ok": true})
	})
	srv := &http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(c)
	}()
	log.Printf("journey service on %s, %d project(s)", *listen, len(projects))
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

// ensureSchema waits for the collector's span table, then adds the
// device-ordered table and the view that fills it.
func ensureSchema(ctx context.Context, db driver.Conn, ret retention) error {
	for i := 0; ; i++ {
		var n uint64
		err := db.QueryRow(ctx, `SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'otel_traces'`).Scan(&n)
		if err == nil && n == 1 {
			break
		}
		if i%10 == 0 {
			log.Printf("waiting for otel_traces (the collector creates it): %v", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	for _, q := range append(append([]string{}, schema...), ret.statements()...) {
		if err := db.Exec(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

type hopStat struct {
	Hop      string    `json:"hop"`
	Count    uint64    `json:"count"`
	LastSeen time.Time `json:"last_seen"`
	// Readings that broke the hop's declared schema, and the latest reason.
	Invalid       uint64 `json:"invalid"`
	InvalidReason string `json:"invalid_reason,omitempty"`
	// From counters, which cover every message whether sampled or not, in
	// five-minute buckets from the start of the window.
	Counted       uint64 `json:"counted"`
	CountedErrors uint64 `json:"counted_errors"`
}

func (s *server) device(w http.ResponseWriter, r *http.Request) {
	device := r.PathValue("device")
	if !validDevice(device) {
		http.Error(w, "bad device id", http.StatusBadRequest)
		return
	}
	window := 15 * time.Minute
	if q := r.URL.Query().Get("window"); q != "" {
		d, err := time.ParseDuration(q)
		if err != nil || d <= 0 || d > s.maxWindow {
			http.Error(w, "bad window", http.StatusBadRequest)
			return
		}
		window = d
	}
	ctx := r.Context()
	tenant := s.rules.Tenant
	now := time.Now()
	from := now.Add(-window)

	// A device behind a gateway has no hop events of its own: its readings
	// are the gateway's, tagged with it. Read those.
	parent := ""
	if err := s.db.QueryRow(ctx, `SELECT device FROM hop_last_seen WHERE tenant = ? AND child = ? ORDER BY day DESC LIMIT 1`, tenant, device).Scan(&parent); err != nil {
		parent = ""
	}
	evDevice, childCond, childArgs := device, "", []any{}
	if parent != "" {
		evDevice, childCond, childArgs = parent, " AND child = ?", []any{device}
	}

	rows, err := s.db.Query(ctx, `
		SELECT journey_id, seq, hop, ts, op, reason, message_type
		FROM hop_events
		WHERE tenant = ? AND device = ? AND ts >= ?`+childCond+`
		ORDER BY ts DESC
		LIMIT 20000`, append([]any{tenant, evDevice, from}, childArgs...)...)
	if err != nil {
		httpError(w, err)
		return
	}
	var events []verdict.Event
	for rows.Next() {
		var e verdict.Event
		if err := rows.Scan(&e.JourneyID, &e.Seq, &e.Hop, &e.At, &e.Op, &e.Reason, &e.Type); err != nil {
			httpError(w, err)
			return
		}
		events = append(events, e)
	}
	if err := rows.Err(); err != nil {
		httpError(w, err)
		return
	}
	js := verdict.Assemble(events, s.span)
	if len(js) > 500 {
		js = js[:500]
	}

	var lastSeen *verdict.HopTime
	if len(js) == 0 {
		var hopName string
		var at time.Time
		err := s.db.QueryRow(ctx, `SELECT argMax(hop, ts), max(ts) FROM hop_events WHERE tenant = ? AND device = ?`+childCond, append([]any{tenant, evDevice}, childArgs...)...).Scan(&hopName, &at)
		if err == nil && hopName != "" {
			lastSeen = &verdict.HopTime{Hop: hopName, At: at}
		}
	}

	// Per hop and message type, so each route counts only its own types.
	type typedStat struct {
		hopStat
		msgType string
	}
	var typedStats []typedStat
	srows, err := s.db.Query(ctx, `
		SELECT hop, message_type, count(), max(ts), countIf(op = 'error'), argMaxIf(reason, ts, op = 'error') FROM hop_events
		WHERE tenant = ? AND device = ? AND ts >= ?`+childCond+`
		GROUP BY hop, message_type`, append([]any{tenant, evDevice, from}, childArgs...)...)
	if err != nil {
		httpError(w, err)
		return
	}
	for srows.Next() {
		var h typedStat
		if err := srows.Scan(&h.Hop, &h.msgType, &h.Count, &h.LastSeen, &h.Invalid, &h.InvalidReason); err != nil {
			httpError(w, err)
			return
		}
		typedStats = append(typedStats, h)
	}

	// Counters cover every message, so they show how much the hop events
	// above were sampled.
	crows, err := s.db.Query(ctx, `
		SELECT hop, sum(n), sum(errors) FROM device_counters
		WHERE tenant = ? AND device = ? AND bucket >= toStartOfFiveMinutes(?)
		GROUP BY hop`, tenant, device, from)
	if err != nil {
		httpError(w, err)
		return
	}
	counted := map[string][2]uint64{}
	for crows.Next() {
		var h string
		var n, e uint64
		if err := crows.Scan(&h, &n, &e); err != nil {
			httpError(w, err)
			return
		}
		counted[h] = [2]uint64{n, e}
	}

	shapes, err := s.shapeHistory(ctx, tenant, device, from)
	if err != nil {
		httpError(w, err)
		return
	}

	fed, missed, err := s.deviceWindows(ctx, device, from)
	if err != nil {
		httpError(w, err)
		return
	}
	found, err := s.findings(ctx, device, from)
	if err != nil {
		httpError(w, err)
		return
	}
	var watching *watchState
	if ws, err := s.activeWatches(ctx, device); err != nil {
		httpError(w, err)
		return
	} else if len(ws) > 0 {
		watching = &ws[0]
	}

	blind, err := s.blindness(ctx, from, now)
	if err != nil {
		httpError(w, err)
		return
	}
	// One verdict per route: a reading is judged on the routes its message
	// type follows. The page shows one route at a time, by default the first
	// with a problem.
	type routeView struct {
		Name     string          `json:"name"`
		Types    []string        `json:"types,omitempty"`
		Hops     []string        `json:"hops"`
		Readings int             `json:"readings"`
		Seen     map[string]int  `json:"seen_types,omitempty"` // readings per message type
		Expected bool            `json:"expected,omitempty"`   // the device's kind expects readings here
		Verdict  verdict.Verdict `json:"verdict"`
		Children []fleetDevice   `json:"children,omitempty"` // devices behind this gateway on this channel
		Color    string          `json:"color,omitempty"`
	}
	kind := s.rules.KindOf(device)
	ever, err := s.everByType(ctx, device)
	if err != nil {
		httpError(w, err)
		return
	}
	routes := s.rules.AllRoutes()
	var kids []fleetDevice
	if parent != "" {
		// A child is judged only on its gateway's channels that carry
		// children, at their cadence, and is expected on each.
		pk := s.rules.KindOf(parent)
		known, err := s.knownChildren(ctx, parent, from)
		if err != nil {
			httpError(w, err)
			return
		}
		ever = map[string]map[string]time.Time{}
		if cs := known[[2]string{parent, device}]; cs != nil {
			ever[device] = cs.ever
		}
		childKind := journey.Profile{Name: "", Role: "child", SilentAfter: pk.SilentAfter, Channels: map[string]journey.Channel{}}
		var only []journey.TypedRoute
		for _, rt := range routes {
			if spec := pk.ChildChannel(rt.Name); spec != nil {
				only = append(only, rt)
				ch := pk.Channels[rt.Name]
				ch.Optional, ch.Child = false, nil
				childKind.Channels[rt.Name] = ch
				childKind.Name = spec.Profile
			}
		}
		if len(only) > 0 {
			routes = only
		}
		kind = &childKind
	} else if len(s.rules.KindOf(device).Channels) > 0 {
		if kids, err = s.children(ctx, device, from, now, nil, nil); err != nil {
			httpError(w, err)
			return
		}
	}
	var views []routeView
	subsets := map[string][]verdict.Journey{}
	for _, rt := range routes {
		var sub []verdict.Journey
		for _, j := range js {
			for _, r := range s.rules.RoutesFor(j.Type) {
				if r.Name == rt.Name {
					sub = append(sub, j)
					break
				}
			}
		}
		subsets[rt.Name] = sub
		seen := map[string]int{}
		for _, j := range sub {
			if j.Type != "" {
				seen[j.Type]++
			}
		}
		view := routeView{Name: rt.Name, Color: rt.Color, Types: rt.Types, Hops: rt.Hops(), Readings: len(sub), Seen: seen, Verdict: s.judge(device, rt, sub, now, lastSeen, blind)}
		if want, ok := kind.Channels[rt.Name]; ok {
			lastEver := s.lastOnRoute(ever[device], rt)
			view.Expected = !want.Optional || !lastEver.IsZero()
			if view.Expected && len(sub) == 0 {
				// Nothing on this channel in the window: silent since its last
				// reading, or it never sent one.
				view.Verdict = verdict.Verdict{State: verdict.Silent, Sentence: device + ": no readings on this channel, ever."}
				if !lastEver.IsZero() {
					view.Verdict.Since = &lastEver
					view.Verdict.Sentence = silentSince(device, lastEver, now)
				}
			} else if view.Expected && view.Verdict.State == verdict.OK {
				view.Verdict = quietSince(device, view.Verdict, sub, now, want.Silence(kind.SilentAfter), blind[rt.Hops()[0]], s.grace)
			}
		} else if view.Verdict.State == verdict.OK {
			// A route the kind does not name is judged on what the device
			// sent on it, with the kind's silence allowed, as the fleet does.
			view.Verdict = quietSince(device, view.Verdict, sub, now, kind.SilentAfter, blind[rt.Hops()[0]], s.grace)
		}
		for _, k := range kids {
			for _, c := range k.Channels {
				if c.Route == rt.Name {
					view.Children = append(view.Children, k)
				}
			}
		}
		sort.Slice(view.Children, func(i, j int) bool { return view.Children[i].Device < view.Children[j].Device })
		views = append(views, view)
	}
	sel := -1
	if q := r.URL.Query().Get("route"); q != "" {
		for i, v := range views {
			if v.Name == q {
				sel = i
			}
		}
	}
	if sel < 0 {
		for i, v := range views {
			if (v.Readings > 0 || v.Expected) && v.Verdict.State != verdict.OK && sel < 0 {
				sel = i
			}
		}
	}
	if sel < 0 {
		for i, v := range views {
			if sel < 0 || v.Readings > views[sel].Readings {
				sel = i
			}
		}
	}
	shown := []routeView{}
	for _, v := range views {
		if v.Readings > 0 || v.Expected || len(views) == 1 {
			shown = append(shown, v)
		}
	}
	rt := routes[sel]
	v := views[sel].Verdict
	// Hop counts for the shown route: events whose type follows it. Counters
	// carry no type, so they stand only for the untyped route.
	byHop := map[string]*hopStat{}
	stats := []hopStat{}
	for _, t := range typedStats {
		// Readings a hop took in but the tap could not number count as
		// unreadable there, never as seen.
		if base, side := journey.NumberedHop(t.Hop); side {
			if h := byHop[base]; h != nil || slices.Contains(rt.Hops(), base) {
				if h == nil {
					h = &hopStat{Hop: base}
					byHop[base] = h
				}
				h.Invalid += t.Invalid
				if t.InvalidReason != "" {
					h.InvalidReason = t.InvalidReason
				}
			}
			continue
		}
		follows := len(rt.Types) == 0
		for _, r := range s.rules.RoutesFor(t.msgType) {
			if r.Name == rt.Name {
				follows = true
			}
		}
		if !follows {
			continue
		}
		h := byHop[t.Hop]
		if h == nil {
			h = &hopStat{Hop: t.Hop}
			byHop[t.Hop] = h
		}
		h.Count += t.Count
		h.Invalid += t.Invalid
		if t.LastSeen.After(h.LastSeen) {
			h.LastSeen = t.LastSeen
		}
		if t.InvalidReason != "" {
			h.InvalidReason = t.InvalidReason
		}
	}
	for _, h := range byHop {
		if len(rt.Types) == 0 {
			h.Counted, h.CountedErrors = counted[h.Hop][0], counted[h.Hop][1]
		}
		stats = append(stats, *h)
	}
	sort.Slice(stats, func(i, j int) bool { return stats[i].Hop < stats[j].Hop })
	js = subsets[rt.Name]
	if js == nil {
		js = []verdict.Journey{} // an empty list, not null, for the page
	}
	if len(js) > 50 {
		js = js[:50]
	}
	names, err := s.deviceAliases(ctx, device)
	if err != nil {
		httpError(w, err)
		return
	}
	writeJSON(w, map[string]any{
		"tenant":     tenant,
		"device":     device,
		"window":     window.String(),
		"route":      rt.Hops(),
		"route_name": rt.Name,
		"kind":       kind.Name,
		"parent":     parent,
		"routes":     shown,
		"optional":   rt.Optional(),
		"via":        viaOf(rt),
		"labels":     rt.Labels(),
		"color":      rt.Color,
		"aliases":    names,
		"tap":        blindList(blind),
		"watch":      watching,
		"findings":   found,
		"aggregates": map[string]any{"fed": fed, "missing": missed},
		"verdict":    v,
		"hops":       stats,
		"shapes":     shapes,
		"journeys":   js,
	})
}

type shapeSeen struct {
	Fingerprint string    `json:"fingerprint"`
	Fields      []string  `json:"fields,omitempty"`
	Count       uint64    `json:"count"`
	First       time.Time `json:"first"`
	Last        time.Time `json:"last"`
	Schema      string    `json:"schema,omitempty"` // the registry schema, for registry sources
}

type hopShapes struct {
	Hop      string        `json:"hop"`
	Current  shapeSeen     `json:"current"`
	Previous *shapeSeen    `json:"previous,omitempty"`
	Change   *shape.Change `json:"change,omitempty"`
}

// shapeHistory reports, per hop, the device's current payload shape and, when
// it changed in the window, the one before and what moved between them.
func (s *server) shapeHistory(ctx context.Context, tenant, device string, from time.Time) ([]hopShapes, error) {
	rows, err := s.db.Query(ctx, `
		SELECT hop, message_type, schema_fp, count(), min(ts), max(ts), anyLast(schema_ref) FROM hop_events
		WHERE tenant = ? AND device = ? AND ts >= ? AND schema_fp != ''
		GROUP BY hop, message_type, schema_fp
		ORDER BY hop, message_type, max(ts)`, tenant, device, from)
	if err != nil {
		return nil, err
	}
	// Each message type has its own shape: only a change within one type is
	// a change. Per hop, show the type that changed, else the newest.
	byType := map[string]map[string][]shapeSeen{}
	var fps []string
	for rows.Next() {
		var h, t string
		var x shapeSeen
		if err := rows.Scan(&h, &t, &x.Fingerprint, &x.Count, &x.First, &x.Last, &x.Schema); err != nil {
			return nil, err
		}
		if byType[h] == nil {
			byType[h] = map[string][]shapeSeen{}
		}
		byType[h][t] = append(byType[h][t], x)
		fps = append(fps, x.Fingerprint)
	}
	byHop := map[string][]shapeSeen{}
	for h, types := range byType {
		for _, seen := range types {
			cur, best := seen[len(seen)-1], byHop[h]
			switch {
			case best == nil,
				len(seen) > 1 && len(best) == 1,
				(len(seen) > 1) == (len(best) > 1) && cur.Last.After(best[len(best)-1].Last):
				byHop[h] = seen
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	fields := map[string]string{}
	if len(fps) > 0 {
		frows, err := s.db.Query(ctx, `SELECT fingerprint, any(fields) FROM shapes WHERE tenant = ? AND fingerprint IN ? GROUP BY fingerprint`, tenant, fps)
		if err != nil {
			return nil, err
		}
		for frows.Next() {
			var fp, f string
			if err := frows.Scan(&fp, &f); err != nil {
				return nil, err
			}
			fields[fp] = f
		}
	}
	withFields := func(x shapeSeen) shapeSeen {
		if f, ok := fields[x.Fingerprint]; ok {
			x.Fields = strings.Fields(f)
		}
		return x
	}
	out := []hopShapes{}
	for _, h := range s.allHops() {
		seen := byHop[h]
		if len(seen) == 0 {
			continue
		}
		// Rows are ordered by when each shape was last seen: the last one is current.
		hs := hopShapes{Hop: h, Current: withFields(seen[len(seen)-1])}
		if len(seen) > 1 {
			prev := withFields(seen[len(seen)-2])
			hs.Previous = &prev
			if fields[prev.Fingerprint] != "" && fields[hs.Current.Fingerprint] != "" {
				c := shape.Diff(shape.Parse(fields[prev.Fingerprint]), shape.Parse(fields[hs.Current.Fingerprint]))
				hs.Change = &c
			}
		}
		out = append(out, hs)
	}
	return out, nil
}

type fleetDevice struct {
	Device       string               `json:"device"`
	State        verdict.State        `json:"state"`
	StoppedAfter string               `json:"stopped_after,omitempty"`
	StoppedAt    string               `json:"stopped_at,omitempty"`
	Route        string               `json:"route,omitempty"`    // the route the state is about
	Rejected     bool                 `json:"rejected,omitempty"` // the service after StoppedAfter is rejecting its readings
	LastSeen     map[string]time.Time `json:"last_seen"`
	LastEver     *time.Time           `json:"last_ever,omitempty"` // for expected devices not seen in the window
	Expected     bool                 `json:"expected"`
	ShapeChanged bool                 `json:"shape_changed"`          // more than one payload shape at a hop in the window
	Invalid      uint64               `json:"invalid,omitempty"`      // hop events that broke a declared schema in the window
	WrongValues  int                  `json:"wrong_values,omitempty"` // watched readings that broke a confirmed mapping
	WrongValue   *finding             `json:"wrong_value,omitempty"`  // the first such mapping, for alerts
	Watched      bool                 `json:"watched,omitempty"`
	Channels     []channelState       `json:"channels,omitempty"`      // one per route the device's readings follow
	Kind         string               `json:"kind,omitempty"`          // the device's profile, unless base
	Parent       string               `json:"parent,omitempty"`        // for a device behind a gateway: the gateway
	BehindSilent bool                 `json:"behind_silent,omitempty"` // its gateway is silent too, which explains it
	Groups       map[string]string    `json:"groups,omitempty"`        // the groups it was last seen in, by name (rules: groups)
	GroupEvent   string               `json:"group_event,omitempty"`   // name:value of a group whose devices fail together, this one among them
	GroupSize    int                  `json:"-"`                       // how many devices that group has
}

// channelState is a device's verdict on one route: its channel. A device
// healthy on one channel can be stopped on another.
type channelState struct {
	Route        string        `json:"route"`
	State        verdict.State `json:"state"`
	StoppedAfter string        `json:"stopped_after,omitempty"`
	StoppedAt    string        `json:"stopped_at,omitempty"`
	Rejected     bool          `json:"rejected,omitempty"`
	Broken       string        `json:"broken,omitempty"`        // readings stop because they break the schema at this hop
	BrokenReason string        `json:"broken_reason,omitempty"` // the latest reason
	Unnumbered   bool          `json:"unnumbered,omitempty"`    // Broken: readings arrive there but cannot be numbered
	Last         time.Time     `json:"last"`                    // the latest sighting at any of the route's hops
}

// shapeWindow bounds the fleet's search for shape changes: over a long
// window it would read every hop event, and a change older than a day is
// no longer news on the fleet page (a device's own page still shows it).
const shapeWindow = 24 * time.Hour

// fleet judges every device seen in the window from the last time each hop
// saw it. Problems come first.
func (s *server) fleet(w http.ResponseWriter, r *http.Request) {
	window := 15 * time.Minute
	if q := r.URL.Query().Get("window"); q != "" {
		d, err := time.ParseDuration(q)
		if err != nil || d <= 0 || d > s.maxWindow {
			http.Error(w, "bad window", http.StatusBadRequest)
			return
		}
		window = d
	}

	out, err := s.fleetView(r.Context(), window, r.URL.Query().Get("all") != "")
	if err != nil {
		httpError(w, err)
		return
	}
	writeJSON(w, out)
}

// fleetListMax is how many devices the fleet API lists before it lists only
// those with trouble (HOPWAKE_FLEET_LIST_MAX, 20,000 unless set).
func fleetListMax() int {
	if n, err := strconv.Atoi(os.Getenv("HOPWAKE_FLEET_LIST_MAX")); err == nil && n > 0 {
		return n
	}
	return 20_000
}

// fleetView judges every device seen in the window, as the fleet page and
// the alerter see it. Its "devices" entry is a []fleetDevice. A fleet larger
// than fleetListMax lists only its devices with trouble and counts the
// healthy ones ("devices_total", "healthy_not_listed"), unless listAll: a list
// of millions helps no page and no alert, and costs gigabytes to hold.
// judgeChunk is the fewest devices a round gives each core to judge: below
// it, starting another worker costs more than it saves.
var judgeChunk = 50_000

// slowRound is how long a round of verdicts may take before the journey
// service logs each of its steps (HOPWAKE_SLOW_ROUND, 10 s).
func slowRound() time.Duration {
	if d, err := time.ParseDuration(os.Getenv("HOPWAKE_SLOW_ROUND")); err == nil && d >= 0 {
		return d
	}
	return 10 * time.Second
}

func (s *server) fleetView(ctx context.Context, window time.Duration, listAll bool) (map[string]any, error) {
	now := time.Now()
	// How long each step of a round takes, logged when the round is slow.
	var steps []string
	mark := time.Now()
	step := func(name string) {
		steps = append(steps, fmt.Sprintf("%s %.1fs", name, time.Since(mark).Seconds()))
		mark = time.Now()
	}
	defer func() {
		if d := time.Since(now); d > slowRound() {
			log.Printf("project %s: a round of verdicts over %s took %.1fs: %s", s.rules.Tenant, window, d.Seconds(), strings.Join(steps, ", "))
		}
	}()
	// Payload shape changes: one scan of the window's hop events, read
	// while the sightings are brought up to date.
	type shapeResult struct {
		changes []shapeChange
		err     error
	}
	shapesDone := make(chan shapeResult, 1)
	go func() {
		c, err := s.shapeChanges(ctx, now.Add(-min(window, shapeWindow)))
		shapesDone <- shapeResult{c, err}
	}()
	sg, done, err := s.sightingsFor(ctx, window, now)
	if err != nil {
		<-shapesDone
		return nil, err
	}
	defer done()
	step("sightings")
	from := now.Add(-window).UnixNano()
	inWindow := func(d int32) bool {
		for _, x := range sg.by[d] {
			if x.at >= from {
				return true
			}
		}
		return false
	}
	judged := 0
	for d := range sg.by {
		if inWindow(int32(d)) {
			judged++
		}
	}
	listed := listAll || judged+len(s.expected) <= fleetListMax()
	// A device's sightings in the window: by type and hop, and by hop of any
	// type. The inner maps are reused from device to device: over millions of
	// devices, allocation is most of a round's work.
	typedAll := func(d int32, typed map[string]map[string]time.Time, all map[string]time.Time, spare *[]map[string]time.Time) {
		for _, x := range sg.by[d] {
			if x.at < from {
				continue
			}
			hopName, msgType, at := sg.hops.names[x.hop], sg.types.names[x.typ], time.Unix(0, x.at).UTC()
			if at.After(all[hopName]) {
				all[hopName] = at
			}
			if msgType == counterType {
				// Counters mix every type: they can stand for the untyped route
				// only, never for one typed route.
				if len(s.rules.Route) == 0 {
					continue
				}
				msgType = ""
			}
			if typed[msgType] == nil {
				if n := len(*spare); n > 0 {
					typed[msgType], *spare = (*spare)[n-1], (*spare)[:n-1]
				} else {
					typed[msgType] = map[string]time.Time{}
				}
			}
			if at.After(typed[msgType][hopName]) {
				typed[msgType][hopName] = at
			}
		}
	}
	step("count")
	shapes := <-shapesDone
	if shapes.err != nil {
		return nil, shapes.err
	}
	changed := map[string]bool{}
	for _, c := range shapes.changes {
		changed[c.Device] = true
	}
	// Schema breaks per device and hop: a stop right after a hop where the
	// device's readings break the schema is that break, not the next service.
	type schemaBreak struct {
		last   time.Time
		reason string
	}
	invalid := map[string]uint64{}
	breaks := map[string]map[string]schemaBreak{}
	step("shape changes")
	irows, err := s.db.Query(ctx, `
		SELECT device, hop, count(), max(ts), argMax(reason, ts) FROM hop_events
		WHERE tenant = ? AND ts >= ? AND op = 'error'
		GROUP BY device, hop`, s.rules.Tenant, now.Add(-window))
	if err != nil {
		return nil, err
	}
	for irows.Next() {
		var d, h, reason string
		var n uint64
		var at time.Time
		if err := irows.Scan(&d, &h, &n, &at, &reason); err != nil {
			return nil, err
		}
		invalid[d] += n
		if breaks[d] == nil {
			breaks[d] = map[string]schemaBreak{}
		}
		breaks[d][h] = schemaBreak{last: at, reason: reason}
	}

	order := map[verdict.State]int{verdict.Stopped: 0, verdict.Silent: 1, verdict.Unsure: 2, verdict.Held: 3, verdict.Unknown: 4, verdict.OK: 5}
	expected := map[string]bool{}
	for _, d := range s.expected {
		expected[d] = true
	}
	out := make([]fleetDevice, 0, 1024)
	step("schema breaks")
	blind, err := s.blindness(ctx, now.Add(-window), now)
	if err != nil {
		return nil, err
	}
	// Only watched devices have payloads, so only they can break a mapping.
	wrong, watchedNow, firstWrong := map[string]int{}, map[string]bool{}, map[string]*finding{}
	ws, err := s.activeWatches(ctx, "")
	if err != nil {
		return nil, err
	}
	for _, wd := range ws {
		watchedNow[wd.Device] = true
		fs, err := s.findings(ctx, wd.Device, now.Add(-window))
		if err != nil {
			return nil, err
		}
		for _, f := range fs {
			wrong[wd.Device] += f.Broken
			if f.Broken > 0 && firstWrong[wd.Device] == nil {
				ff := f
				firstWrong[wd.Device] = &ff
			}
		}
	}
	// When each device last sent each type, over the whole retention: an
	// expected channel with nothing in the window is silent since then. Read
	// only when some device needs it, which a fleet whose devices all sent in
	// the window never does: over millions of devices it is the largest read.
	var ever map[string]map[string]time.Time
	var everErr error
	var everOnce sync.Once
	everOf := func(device string) map[string]time.Time {
		everOnce.Do(func() { ever, everErr = s.everByType(ctx, "") })
		return ever[device]
	}
	step("blind taps, watches")
	routes := s.rules.AllRoutes()
	// Devices are judged on every core: each worker takes a range of them
	// with maps of its own, and their results are put together in order.
	type worker struct {
		out      []fleetDevice
		unrouted unroutedCount
		healthy  int
		okBy     map[string]map[string]int // group name → group → healthy devices not listed
	}
	judgeOne := func(d int32, wk *worker, all map[string]time.Time, typed map[string]map[string]time.Time, seen map[string]time.Time, spare *[]map[string]time.Time) (fleetDevice, bool) {
		if !inWindow(d) {
			return fleetDevice{}, false
		}
		device := sg.names[d]
		clear(all)
		for t, m := range typed {
			clear(m)
			*spare = append(*spare, m)
			delete(typed, t)
		}
		typedAll(d, typed, all, spare)
		wk.unrouted.add(s.rules, typed)
		// Judge each route on the readings whose types follow it, and show
		// the worst. The device's kind says which routes it is expected on
		// and how often.
		kind := s.rules.KindOf(device)
		best := fleetDevice{Device: device, State: verdict.Unknown}
		var channels []channelState
		for _, rt := range routes {
			want, expectedHere := kind.Channels[rt.Name]
			if want.Child != nil {
				// Readings on this channel are about the devices behind the
				// gateway; each is judged on its own below.
				continue
			}
			silentAfter := want.Silence(kind.SilentAfter)
			clear(seen)
			for msgType, hops := range typed {
				follows := false
				for _, r := range s.rules.RoutesFor(msgType) {
					if r.Name == rt.Name {
						follows = true
					}
				}
				if !follows {
					continue
				}
				for h, at := range hops {
					if at.After(seen[h]) {
						seen[h] = at
					}
				}
			}
			if len(seen) == 0 {
				// Expected here and quiet the whole window: silent on this
				// channel, unless it is optional and the device never used it.
				lastEver := s.lastOnRoute(everOf(device), rt)
				if !expectedHere || (want.Optional && lastEver.IsZero()) {
					continue
				}
				channels = append(channels, channelState{Route: rt.Name, State: verdict.Silent, Last: lastEver})
				if best.State == verdict.Unknown || order[verdict.Silent] < order[best.State] {
					best = fleetDevice{Device: device, State: verdict.Silent, Route: rt.Name}
				}
				continue
			}
			fd := s.quick(device, rt, seen, now, blind, silentAfter)
			ch := channelState{Route: rt.Name, State: fd.State, StoppedAfter: fd.StoppedAfter, StoppedAt: fd.StoppedAt, Rejected: fd.Rejected}
			if b, ok := breaks[device][fd.StoppedAfter]; ok && fd.State == verdict.Stopped && !b.last.Before(seen[fd.StoppedAfter].Add(-s.grace)) {
				ch.Broken, ch.BrokenReason = fd.StoppedAfter, b.reason
			}
			// Readings that arrive at the next hop but cannot be numbered
			// there: the stop is at that hop, and this is why.
			if next := nextHop(rt.Hops(), fd.StoppedAfter); next != "" && fd.State == verdict.Stopped && ch.Broken == "" {
				if b, ok := breaks[device][journey.UnnumberedHop(next)]; ok && !b.last.Before(seen[fd.StoppedAfter].Add(-s.grace)) {
					ch.Broken, ch.BrokenReason, ch.Unnumbered = next, b.reason, true
				}
			}
			for _, at := range seen {
				if at.After(ch.Last) {
					ch.Last = at
				}
			}
			channels = append(channels, ch)
			if best.State == verdict.Unknown || order[fd.State] < order[best.State] {
				best = fd
			}
		}
		best.Expected, best.ShapeChanged, best.Invalid = expected[device], changed[device], invalid[device]
		best.WrongValues, best.WrongValue, best.Watched, best.Channels = wrong[device], firstWrong[device], watchedNow[device], channels
		if kind.Name != journey.Base.Name {
			best.Kind = kind.Name
		}
		if len(channels) == 1 && channels[0].Route == best.Route && channels[0].State == best.State && channels[0].Broken == "" {
			best.Channels = nil // one channel says no more than the device does
		}
		if !listed && best.State == verdict.OK && best.WrongValues == 0 {
			wk.healthy++
			for _, g := range s.rules.Groups {
				if v := s.groupOf(sg, g.Name, device); v != "" {
					if wk.okBy[g.Name] == nil {
						wk.okBy[g.Name] = map[string]int{}
					}
					wk.okBy[g.Name][v]++
				}
			}
			return fleetDevice{}, false
		}
		best.LastSeen = maps.Clone(all)
		return best, true
	}
	workers := make([]worker, max(1, min(runtime.GOMAXPROCS(0), len(sg.by)/judgeChunk)))
	var wg sync.WaitGroup
	for wi := range workers {
		wg.Add(1)
		go func(wk *worker, lo, hi int) {
			defer wg.Done()
			wk.okBy = map[string]map[string]int{}
			all, typed, seen := map[string]time.Time{}, map[string]map[string]time.Time{}, map[string]time.Time{}
			var spare []map[string]time.Time
			for d := lo; d < hi; d++ {
				if fd, ok := judgeOne(int32(d), wk, all, typed, seen, &spare); ok {
					wk.out = append(wk.out, fd)
				}
			}
		}(&workers[wi], wi*len(sg.by)/len(workers), (wi+1)*len(sg.by)/len(workers))
	}
	wg.Wait()
	var unrouted unroutedCount
	healthy := 0
	okBy := map[string]map[string]int{}
	for i := range workers {
		wk := &workers[i]
		out = append(out, wk.out...)
		unrouted.merge(&wk.unrouted)
		healthy += wk.healthy
		for name, by := range wk.okBy {
			if okBy[name] == nil {
				okBy[name] = map[string]int{}
			}
			for v, n := range by {
				okBy[name][v] += n
			}
		}
	}
	if everErr != nil {
		return nil, everErr
	}

	// Expected devices with nothing in the window: silent if ever seen, else never seen.
	var missing []string
	for _, d := range s.expected {
		if i, ok := sg.index[d]; !ok || !inWindow(i) {
			missing = append(missing, d)
		}
	}
	if len(missing) > 0 {
		ever := map[string]time.Time{}
		mrows, err := s.db.Query(ctx, `
			SELECT device, max(ts) FROM hop_events
			WHERE tenant = ? AND device IN ? GROUP BY device`, s.rules.Tenant, missing)
		if err != nil {
			return nil, err
		}
		for mrows.Next() {
			var d string
			var at time.Time
			if err := mrows.Scan(&d, &at); err != nil {
				return nil, err
			}
			ever[d] = at
		}
		for _, d := range missing {
			fd := fleetDevice{Device: d, State: verdict.Unknown, LastSeen: map[string]time.Time{}, Expected: true}
			if k := s.rules.KindOf(d); k.Name != journey.Base.Name {
				fd.Kind = k.Name
			}
			if at, ok := ever[d]; ok {
				fd.State, fd.LastEver = verdict.Silent, &at
			}
			out = append(out, fd)
		}
	}
	step("judging")
	kids, err := s.children(ctx, "", now.Add(-window), now, blind, out)
	if err != nil {
		return nil, err
	}
	out = append(out, kids...)
	sort.Slice(out, func(i, j int) bool {
		if order[out[i].State] != order[out[j].State] {
			return order[out[i].State] < order[out[j].State]
		}
		return out[i].Device < out[j].Device
	})
	type routeHops struct {
		Name     string            `json:"name"`
		Types    []string          `json:"types,omitempty"`
		Hops     []string          `json:"hops"`
		Via      map[string]string `json:"via"`
		Optional []string          `json:"optional"`
		Labels   map[string]string `json:"labels"`
		Color    string            `json:"color,omitempty"`
	}
	var rs []routeHops
	for _, rt := range s.rules.AllRoutes() {
		rs = append(rs, routeHops{Name: rt.Name, Types: rt.Types, Hops: rt.Hops(), Via: viaOf(rt), Optional: rt.Optional(), Labels: rt.Labels(), Color: rt.Color})
	}
	step("children")
	// The newest shape changes; past shapeWindow the window is searched
	// again in full.
	changes := shapes.changes
	if window > shapeWindow {
		if changes, err = s.shapeChanges(ctx, now.Add(-window)); err != nil {
			return nil, err
		}
	}
	changes = changes[:min(len(changes), 20)]
	step("recent changes")
	groups := judgeGroups(s.rules.Groups, out, func(name, device string) string { return s.groupOf(sg, name, device) }, okBy, func(fd fleetDevice) string {
		for _, rt := range s.rules.AllRoutes() {
			if rt.Name == fd.Route || fd.Route == "" {
				hs := rt.Hops()
				for i := 0; i+1 < len(hs); i++ {
					if hs[i] == fd.StoppedAfter {
						return hs[i+1]
					}
				}
			}
		}
		return ""
	})
	step("groups")
	view := map[string]any{"groups": groups, "tenant": s.rules.Tenant, "route": s.rules.Hops(), "routes": rs, "changes": changes, "optional": s.optional(), "via": s.via(), "tap": blindList(blind), "window": window.String(), "retention_hours": int(s.maxWindow.Hours()), "expected": len(s.expected), "kinds": s.kinds(), "unrouted": unrouted.list(), "devices": out}
	if !listed {
		view["devices_total"], view["healthy_not_listed"] = judged+len(missing), healthy
	}
	return view, nil
}

func (s *server) journey(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if len(id) != 32 || strings.Trim(id, "0123456789abcdef") != "" {
		http.Error(w, "bad journey id", http.StatusBadRequest)
		return
	}
	var at time.Time
	if v := r.URL.Query().Get("at"); v != "" {
		var err error
		if at, err = time.Parse(time.RFC3339Nano, v); err != nil {
			http.Error(w, "at: a time like 2026-11-21T13:58:14Z", http.StatusBadRequest)
			return
		}
	}
	rows, err := s.db.Query(r.Context(), `
		SELECT e.device, e.seq, e.hop, e.op, e.ts, e.bytes, e.reason, p.payload
		FROM hop_events AS e
		LEFT JOIN (SELECT hop, ts, payload FROM payload_samples WHERE tenant = ? AND journey_id = ?) AS p ON p.hop = e.hop AND p.ts = e.ts
		WHERE e.tenant = ? AND e.journey_id = ? ORDER BY e.ts`, s.rules.Tenant, id, s.rules.Tenant, id)
	if err != nil {
		httpError(w, err)
		return
	}
	var all []readingHop
	for rows.Next() {
		var x readingHop
		if err := rows.Scan(&x.Device, &x.Seq, &x.Hop, &x.Op, &x.At, &x.Bytes, &x.Reason, &x.Payload); err != nil {
			httpError(w, err)
			return
		}
		all = append(all, x)
	}
	// One ID can name several readings when a device counts again from the
	// start (readings.go): show one, the one under way at ?at= or the newest,
	// and say when the others were.
	type other struct {
		First time.Time `json:"first"`
		Last  time.Time `json:"last"`
		Hops  int       `json:"hops"`
	}
	out, others := []readingHop{}, []other{}
	if readings := splitReadings(all, s.span); len(readings) > 0 {
		pick := pickReading(readings, at)
		out = readings[pick]
		for i, rd := range readings {
			if i != pick {
				others = append(others, other{First: rd[0].At, Last: rd[len(rd)-1].At, Hops: len(rd)})
			}
		}
	}
	writeJSON(w, map[string]any{"journey_id": id, "route": s.rules.Hops(), "via": s.via(), "hops": out, "others": others})
}

// shapeChange is a payload shape that changed in the window: a device's
// readings of one message type took a new shape at a hop.
type shapeChange struct {
	Device string    `json:"device"`
	Hop    string    `json:"hop"`
	Type   string    `json:"type,omitempty"`
	At     time.Time `json:"at"`     // when the newest shape was first seen
	Shapes int       `json:"shapes"` // shapes seen in the window
}

// shapeChanges lists the newest payload shape changes since from, newest
// first, for the fleet's recent changes.
func (s *server) shapeChanges(ctx context.Context, from time.Time) ([]shapeChange, error) {
	rows, err := s.db.Query(ctx, `
		SELECT device, hop, message_type, max(first), count() AS shapes FROM (
			SELECT device, hop, message_type, schema_fp, min(ts) AS first FROM hop_events
			WHERE tenant = ? AND ts >= ? AND schema_fp != ''
			GROUP BY device, hop, message_type, schema_fp)
		GROUP BY device, hop, message_type HAVING shapes > 1
		ORDER BY max(first) DESC`, s.rules.Tenant, from)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []shapeChange{}
	for rows.Next() {
		var c shapeChange
		var n uint64
		if err := rows.Scan(&c.Device, &c.Hop, &c.Type, &c.At, &n); err != nil {
			return nil, err
		}
		c.Shapes = int(n)
		out = append(out, c)
	}
	return out, rows.Err()
}

// deviceAlias is another name a device goes by and the hops that carry it.
type deviceAlias struct {
	Kind  string   `json:"kind"`
	Value string   `json:"value"`
	Hops  []string `json:"hops"`
}

// deviceAliases lists the other names one device goes by.
func (s *server) deviceAliases(ctx context.Context, device string) ([]deviceAlias, error) {
	rows, err := s.db.Query(ctx, `
		SELECT alias, groupUniqArray(hop) FROM hop_events
		WHERE tenant = ? AND device = ? AND alias != ''
		GROUP BY alias ORDER BY alias`, s.rules.Tenant, device)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []deviceAlias{}
	for rows.Next() {
		var a string
		var hops []string
		if err := rows.Scan(&a, &hops); err != nil {
			return nil, err
		}
		if kind, value, ok := alias.Parse(a); ok {
			sort.Strings(hops)
			out = append(out, deviceAlias{Kind: kind, Value: value, Hops: hops})
		}
	}
	return out, rows.Err()
}

// aliases lists the other names devices go by, as learned at hops that
// know both: taps and hooks further down resolve them back to the device.
func (s *server) aliases(w http.ResponseWriter, r *http.Request) {
	s.serveList(w, r, "aliases", s.aliasList)
}

// aliasList is every alias pair learned from teaching marks, the newest
// device for each alias.
func (s *server) aliasList(ctx context.Context) (any, error) {
	rows, err := s.db.Query(ctx, `
		SELECT alias, argMax(device, ts) FROM hop_events
		WHERE tenant = ? AND alias != ''
		GROUP BY alias`, s.rules.Tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []alias.Pair{}
	for rows.Next() {
		var a, device string
		if err := rows.Scan(&a, &device); err != nil {
			return nil, err
		}
		if kind, value, ok := alias.Parse(a); ok {
			out = append(out, alias.Pair{Kind: kind, Value: value, Device: device})
		}
	}
	return out, rows.Err()
}

// silentSince says when a silent channel's last reading was: the time of day
// within the last day, the date too before that.
func silentSince(device string, last, now time.Time) string {
	last = last.UTC()
	at := last.Format("15:04:05 MST")
	if now.Sub(last) >= 24*time.Hour {
		at = last.Format("2 January 2006, 15:04 MST")
	}
	return device + ": no readings on this channel since " + at + "."
}

// judge works out one route's verdict for a device.
// quietSince turns a healthy verdict on an expected channel into silence when
// the channel's newest reading is older than its kind allows: every reading
// in the window arrived, and then nothing more came. js is newest first. The
// tap not watching the channel's first hop makes it unsure instead.
func quietSince(device string, v verdict.Verdict, js []verdict.Journey, now time.Time, silentAfter time.Duration, b *verdict.Blind, grace time.Duration) verdict.Verdict {
	if len(js) == 0 || silentAfter <= 0 {
		return v
	}
	last := js[0].First
	for _, h := range js[0].Hops {
		if h.At.After(last) {
			last = h.At
		}
	}
	if now.Sub(last) <= silentAfter {
		return v
	}
	q := verdict.Verdict{State: verdict.Silent, Since: &last, LastComplete: v.LastComplete, Median: v.Median,
		Sentence: silentSince(device, last, now)}
	q.Hold(device, b, now, grace)
	return q
}

func (s *server) judge(device string, rt journey.TypedRoute, js []verdict.Journey, now time.Time, lastSeen *verdict.HopTime, blind map[string]*verdict.Blind) verdict.Verdict {
	// A dead letter that rejects another route's hop, such as another
	// sink's, is no reason on this route.
	onRoute := map[string]bool{}
	for _, h := range rt.Hops() {
		onRoute[h] = true
	}
	rejects := s.rules.Rejecting()
	js = append([]verdict.Journey(nil), js...)
	for k := range js {
		if len(js[k].Rejections) == 0 {
			continue
		}
		js[k].Reason, js[k].RejectedAt = "", ""
		for _, r := range js[k].Rejections {
			if target, dl := rejects[r.Hop]; !dl || onRoute[target] {
				js[k].Reason, js[k].RejectedAt = r.Reason, r.Hop
				break
			}
		}
	}
	// A device that marks its own sends is judged from the device.
	reported := map[string]bool{}
	for _, j := range js {
		for _, h := range j.Hops {
			reported[h.Hop] = true
		}
	}
	judged := rt.JudgedHops(func(h string) bool { return reported[h] })
	v := verdict.Judge(device, judged, rt.Holds(), js, now, s.grace+s.rules.Late(rt), lastSeen)
	v.At(device, viaOf(rt)[v.NotReached])
	switch v.State {
	case verdict.Stopped:
		if v.NotReached != "" {
			v.Hold(device, blind[v.NotReached], now, s.grace)
		}
	case verdict.Silent:
		v.Hold(device, blind[judged[0]], now, s.grace)
	case verdict.OK:
		// Healthy on readings from before the tap went blind: nothing seen
		// since, so nothing to say until it is back.
		if b := blind[judged[0]]; b.Recent(now, s.grace) && len(js) > 0 && js[0].First.Before(b.From) {
			v.Wait(device, b)
		}
	}
	return v
}

// viaOf maps each hop of a route to the service that carries readings to it.
func viaOf(rt journey.TypedRoute) map[string]string {
	out := map[string]string{}
	for _, st := range rt.Steps {
		if st.Via != "" {
			out[st.Hop] = st.Via
		}
	}
	return out
}

// optional lists the route's optional hops.
func (s *server) optional() []string {
	out := []string{}
	for _, st := range s.rules.Route {
		if st.Optional {
			out = append(out, st.Hop)
		}
	}
	return out
}

// via maps each hop to the service that carries readings to it, where the
// route names one.
func (s *server) via() map[string]string {
	out := map[string]string{}
	for _, st := range s.rules.Route {
		if st.Via != "" {
			out[st.Hop] = st.Via
		}
	}
	return out
}

// blindness finds, per hop, when the tap was not fully watching it between
// from and now. Hops whose tap sends no health reports are left out.
func (s *server) blindness(ctx context.Context, from, now time.Time) (map[string]*verdict.Blind, error) {
	rows, err := s.db.Query(ctx, `
		SELECT hop, ts, connected, missed, delay_ms, every_ms FROM tap_health
		WHERE tenant = ? AND ts >= ?
		ORDER BY hop, ts`, s.rules.Tenant, from.Add(-time.Minute))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	beats := map[string][]verdict.Beat{}
	for rows.Next() {
		var hopName string
		var at time.Time
		var connected uint8
		var missed, delay, every uint32
		if err := rows.Scan(&hopName, &at, &connected, &missed, &delay, &every); err != nil {
			return nil, err
		}
		beats[hopName] = append(beats[hopName], verdict.Beat{At: at, Connected: connected == 1, Missed: int(missed),
			Delay: time.Duration(delay) * time.Millisecond, Every: time.Duration(every) * time.Millisecond})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := map[string]*verdict.Blind{}
	for h, b := range beats {
		if x := verdict.Blindness(h, b, from, now, s.grace/2); x != nil {
			out[h] = x
		}
	}
	return out, nil
}

func blindList(m map[string]*verdict.Blind) []*verdict.Blind {
	out := []*verdict.Blind{}
	for _, b := range m {
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Hop < out[j].Hop })
	return out
}

// quick judges one route of one device from its last sightings.
func (s *server) quick(device string, rt journey.TypedRoute, seen map[string]time.Time, now time.Time, blind map[string]*verdict.Blind, silentAfter time.Duration) fleetDevice {
	hops := rt.JudgedHops(func(h string) bool { _, ok := seen[h]; return ok })
	// A first hop that refuses readings itself, such as an ingest service's
	// hook: refusing them now, and none taken in since, is a stop there.
	if refused, ok := seen[journey.DroppedHop(hops[0])]; ok && now.Sub(refused) < silentAfter {
		if took, ok := seen[hops[0]]; !ok || refused.Sub(took) > s.grace {
			return fleetDevice{Device: device, State: verdict.Stopped, StoppedAt: viaOf(rt)[hops[0]], Rejected: true, Route: rt.Name}
		}
	}
	state, after := verdict.QuickHolds(hops, rt.Holds(), seen, now, s.grace+s.rules.Late(rt), silentAfter)
	// A stop just before a hop the tap was not watching, or silence while it
	// was not watching the first hop, may be the tap's own doing.
	depends, next := hops[0], ""
	if (state == verdict.Stopped || state == verdict.Held) && after != "" {
		for i := 0; i+1 < len(hops); i++ {
			if hops[i] == after {
				depends, next = hops[i+1], hops[i+1]
			}
		}
	}
	// The hop's last sighting of the device; a stop or silence that began
	// before the tap went blind stands.
	lastAt := seen[depends]
	if state == verdict.Silent {
		lastAt = seen[hops[0]]
	}
	if b := blind[depends]; (state == verdict.Stopped || state == verdict.Silent) && b.Recent(now, s.grace) && !b.Predates(lastAt, s.grace) {
		state = verdict.Unsure
	}
	fd := fleetDevice{Device: device, State: state, StoppedAfter: after, Route: rt.Name}
	if next != "" {
		fd.StoppedAt = viaOf(rt)[next]
		if state == verdict.Stopped {
			for refuser, target := range s.rules.Rejecting() {
				if t, ok := seen[refuser]; ok && target == next && !t.Before(seen[hops[0]].Add(-s.grace)) {
					fd.Rejected = true
				}
			}
		}
	}
	return fd
}

// nextHop is the hop after h on a route, or "".
func nextHop(hops []string, h string) string {
	for i := 0; i+1 < len(hops); i++ {
		if hops[i] == h {
			return hops[i+1]
		}
	}
	return ""
}

// allHops lists every route's hops once, in route order.
func (s *server) allHops() []string {
	var out []string
	seen := map[string]bool{}
	for _, rt := range s.rules.AllRoutes() {
		for _, h := range rt.Hops() {
			if !seen[h] {
				seen[h] = true
				out = append(out, h)
			}
		}
	}
	return out
}

// counterType marks fleet sightings that come from device counters, which
// carry no message type.
const counterType = "\x00counters"

// rejectedAfter reports whether a dead-letter source for the hop after
// stoppedAfter saw the device as recently as its latest reading.
func (s *server) rejectedAfter(stoppedAfter string, seen map[string]time.Time) bool {
	hops := s.rules.Hops()
	first, ok := seen[hops[0]]
	if !ok {
		return false
	}
	for i := 0; i+1 < len(hops); i++ {
		if hops[i] != stoppedAfter {
			continue
		}
		for _, dl := range s.rules.DeadLetters() {
			if t, ok := seen[dl.HopName()]; ok && dl.Rejects == hops[i+1] && !t.Before(first.Add(-s.grace)) {
				return true
			}
		}
	}
	return false
}

// serviceAfter is the service between hop and the next hop of the route.
func (s *server) serviceAfter(hop string) string {
	hops := s.rules.Hops()
	for i := 0; i+1 < len(hops); i++ {
		if hops[i] == hop {
			return s.rules.Via(hops[i+1])
		}
	}
	return ""
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(v)
}

func httpError(w http.ResponseWriter, err error) {
	log.Printf("query: %v", err)
	http.Error(w, "query failed", http.StatusInternalServerError)
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// everByType returns, per device and message type, the last time any hop saw
// it over the whole retention; device "" means every device.
func (s *server) everByType(ctx context.Context, device string) (map[string]map[string]time.Time, error) {
	q := `SELECT device, message_type, max(last) FROM hop_last_seen WHERE tenant = ? GROUP BY device, message_type`
	args := []any{s.rules.Tenant}
	if device != "" {
		q = `SELECT device, message_type, max(last) FROM hop_last_seen WHERE tenant = ? AND device = ? GROUP BY device, message_type`
		args = append(args, device)
	}
	rows, err := s.db.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	out := map[string]map[string]time.Time{}
	for rows.Next() {
		var d, t string
		var at time.Time
		if err := rows.Scan(&d, &t, &at); err != nil {
			return nil, err
		}
		if out[d] == nil {
			out[d] = map[string]time.Time{}
		}
		out[d][t] = at
	}
	return out, rows.Err()
}

// lastOnRoute is the latest of the times whose message types follow rt.
func (s *server) lastOnRoute(byType map[string]time.Time, rt journey.TypedRoute) time.Time {
	var last time.Time
	for t, at := range byType {
		for _, r := range s.rules.RoutesFor(t) {
			if r.Name == rt.Name && at.After(last) {
				last = at
			}
		}
	}
	return last
}

// kindView is a device kind as the portal shows it.
type kindView struct {
	Name     string   `json:"name"`
	Role     string   `json:"role"`
	Channels []string `json:"channels,omitempty"`
	Optional []string `json:"optional,omitempty"`
}

func (s *server) kinds() []kindView {
	var out []kindView
	for _, p := range s.rules.Profiles() {
		k := kindView{Name: p.Name, Role: p.Role, Channels: s.rules.ChannelNames(p)}
		for _, c := range k.Channels {
			if p.Channels[c].Optional {
				k.Optional = append(k.Optional, c)
			}
		}
		out = append(out, k)
	}
	return out
}

// childSeen is what the store knows of one device behind a gateway.
type childSeen struct {
	parent, child string
	window        map[string]map[string]time.Time // message type → hop → last seen in the window
	ever          map[string]time.Time            // message type → last seen over the retention
}

// knownChildren reads, per gateway and child, the last sightings in the
// window and over the whole retention. parent "" means every gateway.
func (s *server) knownChildren(ctx context.Context, parent string, from time.Time) (map[[2]string]*childSeen, error) {
	q := `SELECT device, child, hop, message_type, max(last) FROM hop_last_seen
		WHERE tenant = ? AND child != ''` + map[bool]string{true: ` AND device = ?`, false: ``}[parent != ""] + `
		GROUP BY device, child, hop, message_type`
	args := []any{s.rules.Tenant}
	if parent != "" {
		args = append(args, parent)
	}
	rows, err := s.db.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	out := map[[2]string]*childSeen{}
	for rows.Next() {
		var p, c, h, t string
		var at time.Time
		if err := rows.Scan(&p, &c, &h, &t, &at); err != nil {
			return nil, err
		}
		k := [2]string{p, c}
		cs := out[k]
		if cs == nil {
			cs = &childSeen{parent: p, child: c, window: map[string]map[string]time.Time{}, ever: map[string]time.Time{}}
			out[k] = cs
		}
		if at.After(cs.ever[t]) {
			cs.ever[t] = at
		}
		if !at.Before(from) {
			if cs.window[t] == nil {
				cs.window[t] = map[string]time.Time{}
			}
			if at.After(cs.window[t][h]) {
				cs.window[t][h] = at
			}
		}
	}
	return out, rows.Err()
}

// children judges every device seen behind a gateway, on the gateway's
// channels that carry children, at those channels' cadence. A child of a
// silent gateway is silent too, and says so.
func (s *server) children(ctx context.Context, parent string, from, now time.Time, blind map[string]*verdict.Blind, gateways []fleetDevice) ([]fleetDevice, error) {
	known, err := s.knownChildren(ctx, parent, from)
	if err != nil {
		return nil, err
	}
	silentGateway := map[string]bool{}
	for _, g := range gateways {
		silentGateway[g.Device] = g.State == verdict.Silent || (g.State == verdict.Unknown && g.Expected)
	}
	order := map[verdict.State]int{verdict.Stopped: 0, verdict.Silent: 1, verdict.Unsure: 2, verdict.Held: 3, verdict.Unknown: 4, verdict.OK: 5}
	var out []fleetDevice
	for _, cs := range known {
		kind := s.rules.KindOf(cs.parent)
		best := fleetDevice{Device: cs.child, State: verdict.Unknown, Parent: cs.parent, LastSeen: map[string]time.Time{}}
		var channels []channelState
		for _, rt := range s.rules.AllRoutes() {
			spec := kind.ChildChannel(rt.Name)
			if spec == nil {
				continue
			}
			if spec.Profile != "" {
				best.Kind = spec.Profile
			}
			seen := map[string]time.Time{}
			for t, hops := range cs.window {
				if !s.follows(t, rt) {
					continue
				}
				for h, at := range hops {
					if at.After(seen[h]) {
						seen[h] = at
					}
					if at.After(best.LastSeen[h]) {
						best.LastSeen[h] = at
					}
				}
			}
			lastEver := s.lastOnRoute(cs.ever, rt)
			if lastEver.IsZero() {
				continue
			}
			ch := channelState{Route: rt.Name, State: verdict.Silent, Last: lastEver}
			fd := fleetDevice{Device: cs.child, State: verdict.Silent, Route: rt.Name}
			if len(seen) > 0 {
				fd = s.quick(cs.child, rt, seen, now, blind, kind.Channels[rt.Name].Silence(kind.SilentAfter))
				ch = channelState{Route: rt.Name, State: fd.State, StoppedAfter: fd.StoppedAfter, StoppedAt: fd.StoppedAt, Rejected: fd.Rejected, Last: lastEver}
			}
			channels = append(channels, ch)
			if best.State == verdict.Unknown || order[fd.State] < order[best.State] {
				best.State, best.StoppedAfter, best.StoppedAt, best.Route, best.Rejected = fd.State, fd.StoppedAfter, fd.StoppedAt, rt.Name, fd.Rejected
			}
		}
		if len(channels) == 0 {
			continue
		}
		best.Channels = channels
		best.BehindSilent = best.State == verdict.Silent && silentGateway[cs.parent]
		out = append(out, best)
	}
	return out, nil
}

// follows reports whether readings of a message type follow a route.
func (s *server) follows(msgType string, rt journey.TypedRoute) bool {
	for _, r := range s.rules.RoutesFor(msgType) {
		if r.Name == rt.Name {
			return true
		}
	}
	return false
}

// unroutedType is a message type seen in the window that no route covers,
// so no verdict follows its readings: reported once per type.
type unroutedType struct {
	Type    string    `json:"type"`
	Devices int       `json:"devices"`
	Hops    []string  `json:"hops"`
	Last    time.Time `json:"last"`
}

// unroutedTypes lists the types in typed (device → type → hop → last seen)
// that match no route. With an untyped route every type has one.
func unroutedTypes(rules *journey.Config, typed map[string]map[string]map[string]time.Time) []unroutedType {
	var c unroutedCount
	for _, types := range typed {
		c.add(rules, types)
	}
	return c.list()
}

// unroutedCount gathers the types no route follows, one device at a time.
type unroutedCount struct {
	by   map[string]*unroutedType
	hops map[string]map[string]bool
}

// add counts one device's types (type → hop → last seen).
func (c *unroutedCount) add(rules *journey.Config, types map[string]map[string]time.Time) {
	for t, hs := range types {
		if t == "" || t == counterType || rules.Ignored(t) || len(rules.RoutesFor(t)) > 0 {
			continue
		}
		if c.by == nil {
			c.by, c.hops = map[string]*unroutedType{}, map[string]map[string]bool{}
		}
		u := c.by[t]
		if u == nil {
			u = &unroutedType{Type: t}
			c.by[t], c.hops[t] = u, map[string]bool{}
		}
		u.Devices++
		for h, at := range hs {
			c.hops[t][h] = true
			if at.After(u.Last) {
				u.Last = at
			}
		}
	}
}

// merge adds another count to this one.
func (c *unroutedCount) merge(o *unroutedCount) {
	for t, u := range o.by {
		if c.by == nil {
			c.by, c.hops = map[string]*unroutedType{}, map[string]map[string]bool{}
		}
		mine := c.by[t]
		if mine == nil {
			mine = &unroutedType{Type: t}
			c.by[t], c.hops[t] = mine, map[string]bool{}
		}
		mine.Devices += u.Devices
		if u.Last.After(mine.Last) {
			mine.Last = u.Last
		}
		for h := range o.hops[t] {
			c.hops[t][h] = true
		}
	}
}

func (c *unroutedCount) list() []unroutedType {
	out := []unroutedType{}
	for t, u := range c.by {
		for h := range c.hops[t] {
			u.Hops = append(u.Hops, h)
		}
		sort.Strings(u.Hops)
		out = append(out, *u)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Type < out[j].Type })
	return out
}

// projectMux serves one project's view and API, each route needing its role
// in that project.
func projectMux(s *server, g *guard, static http.Handler) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", g.page(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Embedded files carry no modification time: make browsers ask again.
		w.Header().Set("Cache-Control", "no-cache")
		static.ServeHTTP(w, r)
	})))
	mux.HandleFunc("GET /api/me", g.me)
	mux.HandleFunc("GET /api/fleet", g.need(s.fleet, access.Viewer))
	mux.HandleFunc("GET /api/devices/{device}", g.need(s.device, access.Viewer))
	mux.HandleFunc("GET /api/journeys/{id}", g.need(s.journey, access.Viewer))
	mux.HandleFunc("GET /api/watches", g.need(s.watches, access.Viewer, access.Tap))
	mux.HandleFunc("GET /api/aliases", g.need(s.aliases, access.Viewer, access.Tap))
	mux.HandleFunc("GET /api/capture", g.need(s.capture, access.Viewer, access.Tap))
	mux.HandleFunc("GET /api/mappings", g.need(s.mappings, access.Viewer))
	mux.HandleFunc("GET /api/windows", g.need(s.windows, access.Viewer))
	mux.HandleFunc("GET /api/windows/{key}/{start}", g.need(s.windowDetail, access.Viewer))
	mux.HandleFunc("GET /api/silences", g.need(s.silences, access.Viewer))
	mux.HandleFunc("GET /api/start", g.need(s.start, access.Viewer))
	mux.HandleFunc("GET /api/storage", g.need(s.storage, access.Viewer))
	mux.HandleFunc("POST /api/silences", g.need(s.silence, access.Watcher))
	mux.HandleFunc("DELETE /api/silences/{id}", g.need(s.unsilence, access.Watcher))
	mux.HandleFunc("POST /api/devices/{device}/watch", g.need(s.watch, access.Watcher))
	mux.HandleFunc("DELETE /api/devices/{device}/watch", g.need(s.unwatch, access.Watcher))
	return mux
}

// newMux serves sign-in, each project under /p/<name>/ (and at the root when
// there is only one), and, with several, a picker at the root.
func newMux(g *guard, projects []project, mk func(project) *server, static http.Handler) *http.ServeMux {
	mux := http.NewServeMux()
	if g.signin != nil {
		g.signin.Routes(mux)
	}
	mux.HandleFunc("GET /auth/signed-out", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(signedOutPage))
	})
	var names []string
	for _, p := range projects {
		names = append(names, p.name)
		if len(p.expected) > 0 {
			log.Printf("%s: expecting %d devices", p.name, len(p.expected))
		}
		pm := projectMux(mk(p), g.forProject(p.name), static)
		mux.Handle("/p/"+p.name+"/", http.StripPrefix("/p/"+p.name, pm))
		if len(projects) == 1 {
			// One project is also served at the root, as before projects.
			mux.Handle("/", pm)
		}
		log.Printf("project %s at /p/%s/, route %s", p.name, p.name, strings.Join(p.rules.Hops(), " → "))
	}
	if len(projects) > 1 {
		// Plain "/" (no method): "GET /" would clash with the /p/<name>/ mounts.
		mux.HandleFunc("/", g.picker(names))
	}
	mux.HandleFunc("GET /api/projects", g.projects(names))
	return mux
}
