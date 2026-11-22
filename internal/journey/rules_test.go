package journey

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

const referenceRules = `
tenant: reference
sources:
  - name: raw readings
    kind: mqtt
    match: plant/+/+/telemetry
    device_from_topic: plant/+/{device}/telemetry
    seq_field: seq
  - name: normalised readings
    kind: kafka
    match: telemetry.normalized
    device_field: device
    seq_field: seq
`

func TestConfigGivesTheSameIDAtBothHops(t *testing.T) {
	c, err := ParseConfig([]byte(referenceRules))
	if err != nil {
		t.Fatal(err)
	}
	up, ok := c.Rule("mqtt", "plant/site-02/dev-00042/telemetry")
	if !ok {
		t.Fatal("no rule for the MQTT topic")
	}
	down, ok := c.Rule("kafka", "telemetry.normalized")
	if !ok {
		t.Fatal("no rule for the Kafka topic")
	}
	a, err := up.Extract("plant/site-02/dev-00042/telemetry", []byte(`{"device_id":"dev-00042","seq":7}`))
	if err != nil {
		t.Fatal(err)
	}
	b, err := down.Extract("telemetry.normalized", []byte(`{"device":"dev-00042","seq":7}`))
	if err != nil {
		t.Fatal(err)
	}
	if a.ID() != b.ID() || a.Tenant != "reference" {
		t.Fatalf("got %+v and %+v", a, b)
	}
}

func TestReferenceRulesFileLoads(t *testing.T) {
	c, err := LoadConfig("../../reference/journey-rules.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range []string{"telemetry.raw", "telemetry.normalized"} {
		if _, ok := c.Rule("kafka", topic); !ok {
			t.Errorf("no rule for %s", topic)
		}
	}
	if len(c.Route) != 5 || len(c.RequiredHops()) != 4 || c.Route[0].Hop != "mqtt:plant/+/+/telemetry" {
		t.Errorf("route = %v", c.Route)
	}
}

func TestNoRuleForOtherTopics(t *testing.T) {
	c, _ := ParseConfig([]byte(referenceRules))
	for _, tc := range []struct{ kind, topic string }{
		{"mqtt", "plant/site-02/dev-00042/status"},
		{"mqtt", "plant/site-02/telemetry"},
		{"kafka", "telemetry.raw"},
		{"amqp", "telemetry.normalized"},
	} {
		if _, ok := c.Rule(tc.kind, tc.topic); ok {
			t.Errorf("unexpected rule for %s %s", tc.kind, tc.topic)
		}
	}
}

func TestTopicMatches(t *testing.T) {
	cases := []struct {
		filter, topic string
		want          bool
	}{
		{"plant/+/+/telemetry", "plant/a/b/telemetry", true},
		{"plant/#", "plant/a/b/telemetry", true},
		{"plant/+", "plant/a/b", false},
		{"plant/a", "plant/a", true},
		{"plant/a/b", "plant/a", false},
	}
	for _, c := range cases {
		if got := topicMatches(c.filter, c.topic); got != c.want {
			t.Errorf("%s vs %s: got %v", c.filter, c.topic, got)
		}
	}
}

func TestConfigRejects(t *testing.T) {
	cases := map[string]string{
		"no tenant":                "sources:\n  - {kind: kafka, match: t, device_field: d, seq_field: s}\n",
		"no sources":               "tenant: x\n",
		"bad kind":                 "tenant: x\nsources:\n  - {kind: amqp, match: t, device_field: d, seq_field: s}\n",
		"no match":                 "tenant: x\nsources:\n  - {kind: kafka, device_field: d, seq_field: s}\n",
		"both device ways":         "tenant: x\nsources:\n  - {kind: mqtt, match: a/+, device_from_topic: 'a/{device}', device_field: d, seq_field: s}\n",
		"no device way":            "tenant: x\nsources:\n  - {kind: kafka, match: t, seq_field: s}\n",
		"topic on kafka":           "tenant: x\nsources:\n  - {kind: kafka, match: t, device_from_topic: 'a/{device}', seq_field: s}\n",
		"no device in path":        "tenant: x\nsources:\n  - {kind: mqtt, match: a/+, device_from_topic: a/+, seq_field: s}\n",
		"no seq":                   "tenant: x\nsources:\n  - {kind: kafka, match: t, device_field: d}\n",
		"unknown key":              "tenant: x\nsources:\n  - {kind: kafka, match: t, device_field: d, seq_field: s, colour: red}\n",
		"route unknown hop":        "tenant: x\nsources:\n  - {kind: kafka, match: t, device_field: d, seq_field: s}\nroute: [kafka:other]\n",
		"route twice":              "tenant: x\nsources:\n  - {kind: kafka, match: t, device_field: d, seq_field: s}\nroute: [kafka:t, kafka:t]\n",
		"traceparent from kinesis": "tenant: x\nsources:\n  - {kind: kinesis, match: t, device_field: d, seq_field: s, traceparent_from: traceparent}\n",
		"bad nats subject":         "tenant: x\nsources:\n  - {kind: nats, match: 'a.>.b', device_field: d, seq_field: s}\n",
		"stream name a subject":    "tenant: x\nsources:\n  - {kind: jetstream, match: a.b, device_field: d, seq_field: s}\n",
		"subject on nats":          "tenant: x\nsources:\n  - {kind: nats, match: a.>, subject: a.b, device_field: d, seq_field: s}\n",
		"subscription on nats":     "tenant: x\nsources:\n  - {kind: nats, match: a.>, subscription: s, device_field: d, seq_field: s}\n",
		"first hop via, not hook":  "tenant: x\nsources:\n  - {kind: kafka, match: t, device_field: d, seq_field: s}\nroute:\n  - {hop: kafka:t, via: x}\n",
	}
	for name, yml := range cases {
		if _, err := ParseConfig([]byte(yml)); err == nil || !strings.Contains(err.Error(), "journey rules") {
			t.Errorf("%s: got %v, want an error", name, err)
		}
	}
}

func TestRouteStepsWithVia(t *testing.T) {
	c, err := ParseConfig([]byte(`
tenant: t
sources:
  - {name: a, kind: mqtt, match: a/+, device_from_topic: "a/{device}", seq_field: seq}
  - {name: b, kind: kafka, match: b, device_field: device, seq_field: seq}
  - {name: c, kind: kafka, match: c, device_field: device, seq_field: seq}
route:
  - mqtt:a/+
  - hop: kafka:b
    via: bridge
  - hop: kafka:c
`))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(c.Hops(), " "); got != "mqtt:a/+ kafka:b kafka:c" {
		t.Fatalf("hops %q", got)
	}
	if c.Via("kafka:b") != "bridge" || c.Via("kafka:c") != "" || c.Via("mqtt:a/+") != "" {
		t.Fatalf("via: %+v", c.Route)
	}
	_, err = ParseConfig([]byte(`
tenant: t
sources:
  - {name: a, kind: mqtt, match: a/+, device_from_topic: "a/{device}", seq_field: seq}
route:
  - {hop: "mqtt:a/+", via: nobody}
`))
	if err == nil || !strings.Contains(err.Error(), "cannot have via or mapping") {
		t.Fatalf("via on the first hop: %v", err)
	}
}

func TestDeadLetterSource(t *testing.T) {
	base := `
tenant: t
sources:
  - {name: a, kind: mqtt, match: a/+, device_from_topic: "a/{device}", seq_field: seq}
  - {name: b, kind: kafka, match: b, device_field: device, seq_field: seq}
  - {name: dlq, kind: kafka, match: b.dlq, device_field: device, seq_field: seq, role: dead-letter, rejects: %s, reason_header: why}
route: [mqtt:a/+, kafka:b]
`
	c, err := ParseConfig([]byte(fmt.Sprintf(base, "kafka:b")))
	if err != nil {
		t.Fatal(err)
	}
	if d := c.DeadLetters(); len(d) != 1 || d[0].HopName() != "kafka:b.dlq" || !d[0].DeadLetter() {
		t.Fatalf("%+v", d)
	}
	for _, bad := range []string{"mqtt:a/+", "kafka:nowhere", `""`} {
		if _, err := ParseConfig([]byte(fmt.Sprintf(base, bad))); err == nil {
			t.Errorf("rejects %s was accepted", bad)
		}
	}
}

func TestAggregateSource(t *testing.T) {
	ok := `
tenant: t
sources:
  - {name: a, kind: mqtt, match: a/+, device_from_topic: "a/{device}", seq_field: seq}
  - {name: b, kind: kafka, match: b, device_field: device, seq_field: seq}
  - {name: m, kind: kafka, match: minute, role: aggregate, window_header: hopwake-window}
route: [mqtt:a/+, kafka:b]
`
	c, err := ParseConfig([]byte(ok))
	if err != nil {
		t.Fatal(err)
	}
	if !c.Sources[2].Aggregate() {
		t.Fatal("not an aggregate")
	}
	for _, bad := range []string{
		strings.Replace(ok, "window_header: hopwake-window", "seq_field: seq", 1),
		strings.Replace(ok, "role: aggregate, ", "", 1),
		strings.Replace(ok, "[mqtt:a/+, kafka:b]", "[mqtt:a/+, kafka:b, kafka:minute]", 1),
	} {
		if _, err := ParseConfig([]byte(bad)); err == nil {
			t.Errorf("accepted:\n%s", bad)
		}
	}
}

func TestHookSourcesAndOptionalSteps(t *testing.T) {
	ok := `
tenant: t
sources:
  - {name: a, kind: mqtt, match: a/+, device_from_topic: "a/{device}", seq_field: seq}
  - {name: stored, kind: hook, match: db.stored}
  - {name: served, kind: hook, match: api.served}
route:
  - mqtt:a/+
  - {hop: hook:db.stored, via: recorder}
  - {hop: hook:api.served, via: api, optional: true}
`
	c, err := ParseConfig([]byte(ok))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(c.RequiredHops(), " "); got != "mqtt:a/+ hook:db.stored" {
		t.Fatalf("required %q", got)
	}
	if _, err := ParseConfig([]byte(strings.Replace(ok, "{name: stored, kind: hook, match: db.stored}", "{name: stored, kind: hook, match: db.stored, seq_field: seq}", 1))); err == nil {
		t.Error("hook source with seq_field accepted")
	}
	swapped := strings.Replace(strings.Replace(ok, "{hop: hook:db.stored, via: recorder}", "X", 1), "{hop: hook:api.served, via: api, optional: true}", "{hop: hook:db.stored, via: recorder}", 1)
	swapped = strings.Replace(swapped, "X", "{hop: hook:api.served, via: api, optional: true}", 1)
	if _, err := ParseConfig([]byte(swapped)); err == nil {
		t.Error("required hop after an optional one accepted")
	}
}

// Every rules file the repository ships must load.
func TestShippedRulesLoad(t *testing.T) {
	var files []string
	for _, g := range []string{"../../reference/*rules.yaml", "../../reference/*/*rules.yaml", "../../reference/*/*/*rules.yaml", "../../deploy/bundle/config/rules.yaml"} {
		m, _ := filepath.Glob(g)
		files = append(files, m...)
	}
	if len(files) < 8 {
		t.Fatalf("found only %d rules files: %v", len(files), files)
	}
	for _, f := range files {
		if _, err := LoadConfig(f); err != nil {
			t.Errorf("%s: %v", f, err)
		}
	}
}

func TestTeachAliasSource(t *testing.T) {
	base := `
tenant: t
sources:
  - {name: gw, kind: mqtt, match: gw/up, format: lorawan, device_field: devAddr, device_alias: devAddr, seq_field: fCnt}
  - {name: ns, kind: mqtt, match: app/up, device_field: deviceInfo.devEui, seq_field: fCnt, %s}
route: [mqtt:gw/up, mqtt:app/up]
`
	c, err := ParseConfig([]byte(fmt.Sprintf(base, "teach_alias: {kind: devAddr, field: devAddr}")))
	if err != nil {
		t.Fatal(err)
	}
	var ns Source
	for _, s := range c.Sources {
		if s.Name == "ns" {
			ns = s
		}
	}
	if got := ns.Taught([]byte(`{"deviceInfo":{"devEui":"70b3d57ed0000001"},"devAddr":"26000001","fCnt":7}`)); got != "devAddr:26000001" {
		t.Errorf("taught %q", got)
	}
	if got := ns.Taught([]byte(`{"fCnt":7}`)); got != "" {
		t.Errorf("a reading without the field taught %q", got)
	}
	for _, bad := range []string{
		"teach_alias: {kind: devAddr}",
		"teach_alias: {kind: devAddr, field: devAddr}, device_alias: other",
	} {
		if _, err := ParseConfig([]byte(fmt.Sprintf(base, bad))); err == nil {
			t.Errorf("%s was accepted", bad)
		}
	}
}

func TestNATSSubjects(t *testing.T) {
	for _, c := range []struct {
		filter, subject string
		want            bool
	}{
		{"telemetry.>", "telemetry.s1.dev-01", true},
		{"telemetry.>", "telemetry", false},
		{"telemetry.*.dev-01", "telemetry.s1.dev-01", true},
		{"telemetry.*", "telemetry.s1.dev-01", false},
		{"rejected.readings.>", "readings.s1.dev-01", false},
	} {
		if got := subjectMatches(c.filter, c.subject); got != c.want {
			t.Errorf("%s on %s: %v, want %v", c.filter, c.subject, got, c.want)
		}
	}
	c, err := ParseConfig([]byte(`
tenant: x
sources:
  - {kind: nats, match: telemetry.>, device_from_topic: 'telemetry.*.{device}', seq_field: seq}
  - {kind: jetstream, match: READINGS, subject: readings.>, device_field: device, seq_field: seq}
  - {kind: pubsub, match: telemetry, device_header: device, seq_field: seq}
  - {kind: hook, match: ingest.accepted}
route:
  - {hop: hook:ingest.accepted, via: ingest}
  - {hop: nats:telemetry.>, via: gateway}
`))
	if err != nil {
		t.Fatal(err)
	}
	src, ok := c.Source("nats", "telemetry.s1.dev-07")
	if !ok {
		t.Fatal("no nats source for telemetry.s1.dev-07")
	}
	k, err := c.RuleOf(src).Extract("telemetry.s1.dev-07", []byte(`{"seq": 12}`))
	if err != nil || k.Device != "dev-07" || k.Seq != 12 {
		t.Fatalf("%+v %v", k, err)
	}
	if s, ok := c.Source("jetstream", "READINGS"); !ok || s.HopName() != "jetstream:READINGS" {
		t.Fatalf("jetstream source: %+v %v", s, ok)
	}
	if s, ok := c.Source("pubsub", "telemetry"); !ok || s.HopName() != "pubsub:telemetry" {
		t.Fatalf("pubsub source: %+v %v", s, ok)
	}
}

func TestOPCUASecurity(t *testing.T) {
	o := &OPCUASpec{Security: "sign_and_encrypt"}
	if m, p := o.Mode(); m != "SignAndEncrypt" || p != "Basic256Sha256" {
		t.Fatalf("%s %s", m, p)
	}
	if m, p := (&OPCUASpec{}).Mode(); m != "None" || p != "None" {
		t.Fatalf("%s %s", m, p)
	}
	for sec, ok := range map[string]bool{"sign": true, "encrypt": false} {
		src := `tenant: t
route: [opcua:c]
sources:
  - {name: c, kind: opcua, match: c, device_field: device, seq_field: value, opcua: {servers: [{name: p, endpoint: "opc.tcp://p:4840"}], nodes: ["ns=3;s=A"], security: ` + sec + `}}
`
		_, err := ParseConfig([]byte(src))
		if (err == nil) != ok {
			t.Errorf("security %s: %v", sec, err)
		}
	}
}

func TestLateAllowsForStoresAndSlowHops(t *testing.T) {
	src := `tenant: t
sources:
  - {name: m, kind: mqtt, match: "s/+/t", device_from_topic: "s/{device}/t", seq_field: seq, as_type: r}
  - {name: u, kind: mqtt, match: "s/+/u", device_from_topic: "s/{device}/u", seq_field: seq, as_type: r}
  - {name: x, kind: store, as_type: r, match: explorer, device_field: device, seq_field: seq, store: {driver: adx, dsn_env: X, database: D, query: "R | where ingestion_time() > {from} and ingestion_time() <= {to}", every: 10s, lag: 30s}}
routes:
  - name: fast
    types: [r]
    steps: [{hop: "mqtt:s/+/t"}, {hop: "mqtt:s/+/u"}]
  - name: explorer
    types: [r]
    steps: [{hop: "mqtt:s/+/t"}, {hop: "store:explorer", takes: 1m}]
`
	c, err := ParseConfig([]byte(src))
	if err != nil {
		t.Fatal(err)
	}
	rs := c.AllRoutes()
	if c.Late(rs[0]) != 0 || c.Late(rs[1]).Seconds() != 100 {
		t.Fatalf("late: %v %v", c.Late(rs[0]), c.Late(rs[1]))
	}
}
