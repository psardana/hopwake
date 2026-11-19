package journey

import (
	"strings"
	"testing"
	"time"
)

const profileRules = `
tenant: t
sources:
  - {name: devices, kind: mqtt, match: d/+/up, device_from_topic: "d/{device}/up", seq_field: seq}
  - {name: bus, kind: kafka, match: up, device_field: device, seq_field: seq}
routes:
  - name: measurements
    types: [m]
    steps: [{hop: "mqtt:d/+/up"}, {hop: "kafka:up"}]
  - name: wallbox
    types: [w]
    steps: [{hop: "mqtt:d/+/up"}, {hop: "kafka:up"}]
devices:
  - {match: "EMS*", profile: controller}
  - {match: "WB-*", profile: charger}
`

func withProfiles(t *testing.T, profiles ...string) *Config {
	t.Helper()
	c, err := ParseConfig([]byte(strings.Replace(profileRules, "devices:", "profiles: [x]\ndevices:", 1)))
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range profiles {
		if err := c.AddProfile([]byte(p)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.checkKinds(); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestProfilesAssignKindsAndChannels(t *testing.T) {
	c := withProfiles(t,
		`{profile: energy, role: gateway, silent_after: 2m, channels: {measurements: {every: 5s}}}`,
		`{profile: controller, extends: energy, channels: {wallbox: {every: 10s, optional: true}}}`,
		`{profile: charger, channels: {wallbox: {on_change: true, heartbeat: 5m}}}`,
	)
	ems := c.KindOf("EMS0001")
	if ems.Name != "controller" || ems.Role != "gateway" || ems.SilentAfter != 2*time.Minute {
		t.Fatalf("controller should inherit role and silence from energy: %+v", ems)
	}
	if got := c.ChannelNames(ems); strings.Join(got, ",") != "measurements,wallbox" {
		t.Fatalf("channels in route order: %v", got)
	}
	if !ems.Channels["wallbox"].Optional {
		t.Fatal("wallbox should stay optional")
	}
	if c.KindOf("WB-7").Name != "charger" || c.KindOf("other").Name != "base" {
		t.Fatal("kinds by pattern, base otherwise")
	}
	if got := ems.Channels["measurements"].Silence(time.Minute); got != time.Minute {
		t.Fatalf("three periods of 5s is below the fallback, so the fallback: %v", got)
	}
	if got := c.KindOf("WB-7").Channels["wallbox"].Silence(time.Minute); got != 10*time.Minute {
		t.Fatalf("two heartbeats: %v", got)
	}
	if got := (Channel{Every: time.Minute, SilentAfter: 90 * time.Second}).Silence(time.Minute); got != 90*time.Second {
		t.Fatalf("stated silence wins: %v", got)
	}
	if len(c.KindOf("other").Channels) != 0 {
		t.Fatal("base expects no channel in particular")
	}
}

func TestProfilesRefuseWhatTheModelDoesNotAllow(t *testing.T) {
	c, err := ParseConfig([]byte(strings.Replace(profileRules, "devices:", "profiles: [x]\ndevices:", 1)))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.AddProfile([]byte(`{profile: a, channels: {wallbox: {}}}`)); err != nil {
		t.Fatal(err)
	}
	if err := c.AddProfile([]byte(`{profile: b, extends: a}`)); err != nil {
		t.Fatal(err)
	}
	for name, p := range map[string]string{
		"two levels":       `{profile: c, extends: b}`,
		"unknown parent":   `{profile: d, extends: nobody}`,
		"unknown channel":  `{profile: e, channels: {status: {}}}`,
		"base":             `{profile: base}`,
		"twice":            `{profile: a}`,
		"bad role":         `{profile: f, role: robot}`,
		"every and change": `{profile: g, channels: {wallbox: {every: 5s, on_change: true}}}`,
		"unknown field":    `{profile: h, colour: blue}`,
	} {
		if err := c.AddProfile([]byte(p)); err == nil {
			t.Errorf("%s: accepted %s", name, p)
		}
	}
	if err := c.checkKinds(); err == nil {
		t.Error("kinds name profiles controller and charger, which are not defined")
	}
}

func TestRulesWithoutProfilesKeepTodaysBehaviour(t *testing.T) {
	if _, err := ParseConfig([]byte(profileRules)); err == nil {
		t.Fatal("device kinds that name profiles need profile files")
	}
	c, err := ParseConfig([]byte(strings.Split(profileRules, "devices:")[0]))
	if err != nil {
		t.Fatal(err)
	}
	if c.KindOf("anything").Name != "base" {
		t.Fatal("every device is base")
	}
}

func TestChildOfNamesTheDeviceBehindAGateway(t *testing.T) {
	c := withProfiles(t,
		`{profile: sub, role: child}`,
		`{profile: controller, role: gateway, channels: {measurements: {every: 5s}, wallbox: {every: 10s, optional: true, child: {id_field: status.serial, profile: sub}}}}`,
		`{profile: charger}`,
	)
	if got := c.ChildOf("EMS1", "w.Measurement", []byte(`{"status": {"serial": "WB-9"}}`)); got != "WB-9" {
		t.Fatalf("wallbox readings name their wallbox: %q", got)
	}
	if got := c.ChildOf("EMS1", "w.Measurement", []byte(`{"status": {"serial": 42}}`)); got != "42" {
		t.Fatalf("a numeric ID is fine too: %q", got)
	}
	for name, got := range map[string]string{
		"other channel":   c.ChildOf("EMS1", "m.Reading", []byte(`{"status": {"serial": "WB-9"}}`)),
		"other kind":      c.ChildOf("WB-1", "w.Measurement", []byte(`{"status": {"serial": "WB-9"}}`)),
		"no field":        c.ChildOf("EMS1", "w.Measurement", []byte(`{"power": 3}`)),
		"not json":        c.ChildOf("EMS1", "w.Measurement", []byte(`\x08\x01`)),
		"no message type": c.ChildOf("EMS1", "", []byte(`{"status": {"serial": "WB-9"}}`)),
	} {
		if got != "" {
			t.Errorf("%s: %q", name, got)
		}
	}
	if c.KindOf("EMS1").ChildChannel("wallbox").Profile != "sub" || c.KindOf("EMS1").ChildChannel("measurements") != nil {
		t.Fatal("only the wallbox channel has children")
	}
}

func TestChildProfilesMustBeChildren(t *testing.T) {
	c, err := ParseConfig([]byte(strings.Replace(profileRules, "devices:", "profiles: [x]\ndevices:", 1)))
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{`{profile: charger}`, `{profile: controller, channels: {wallbox: {child: {id_field: s, profile: charger}}}}`} {
		if err := c.AddProfile([]byte(p)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.checkKinds(); err == nil || !strings.Contains(err.Error(), "role child") {
		t.Fatalf("charger is not a child kind: %v", err)
	}
	if err := c.AddProfile([]byte(`{profile: z, channels: {wallbox: {child: {profile: charger}}}}`)); err == nil {
		t.Fatal("a child needs id_field")
	}
}

// A gateway may name its child in a header or a topic level instead of the
// payload; exactly one of the three ways.
func TestChildFromAHeaderOrATopicLevel(t *testing.T) {
	c := withProfiles(t,
		`{profile: sub, role: child}`,
		`{profile: controller, role: gateway, channels: {measurements: {every: 5s}, wallbox: {every: 10s, child: {id_header: ChildId, profile: sub}}}}`,
		`{profile: charger, role: gateway, channels: {wallbox: {every: 10s, child: {id_from_topic: "gw/{device}/{child}/up", profile: sub}}}}`,
	)
	h := func(name string) string {
		if name == "ChildId" {
			return "WB-7"
		}
		return ""
	}
	if got := c.ChildOutside("EMS1", "w.Measurement", "any/topic", h); got != "WB-7" {
		t.Fatalf("from the header: %q", got)
	}
	if got := c.ChildOutside("WB-1", "w.Measurement", "gw/WB-1/meter-3/up", nil); got != "meter-3" {
		t.Fatalf("from the topic: %q", got)
	}
	for name, got := range map[string]string{
		"no header":       c.ChildOutside("EMS1", "w.Measurement", "x", nil),
		"other topic":     c.ChildOutside("WB-1", "w.Measurement", "gw/WB-1/up", nil),
		"other channel":   c.ChildOutside("EMS1", "m.Reading", "x", h),
		"payload unused":  c.ChildOf("EMS1", "w.Measurement", []byte(`{"status": {"serial": "WB-9"}}`)),
		"no message type": c.ChildOutside("EMS1", "", "x", h),
	} {
		if got != "" {
			t.Errorf("%s: %q", name, got)
		}
	}
	if len(c.ChildFields("EMS1", "w.Measurement")) != 0 {
		t.Error("a header child has no payload fields to scan")
	}
	for _, p := range []string{
		`{profile: z, channels: {wallbox: {child: {id_field: a, id_header: b, profile: sub}}}}`,
		`{profile: z, channels: {wallbox: {child: {id_from_topic: "gw/+/up", profile: sub}}}}`,
	} {
		if err := c.AddProfile([]byte(p)); err == nil {
			t.Errorf("accepted %s", p)
		}
	}
}
