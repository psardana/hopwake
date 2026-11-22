package main

import (
	"strings"
	"testing"
	"time"

	"github.com/psardana/hopwake/internal/journey"
	"github.com/psardana/hopwake/internal/verdict"
)

func testAlerter(t *testing.T, start time.Time) *alerter {
	t.Helper()
	s := &server{rules: &journey.Config{Tenant: "mqtt-kafka", Alerts: &journey.Alerts{After: 5 * time.Minute, QuietAfterStart: 10 * time.Minute}}}
	return newAlerter(s, nil, "https://hopwake.example.org/", start)
}

func stoppedAt(device, route, after, via string) fleetDevice {
	return fleetDevice{Device: device, State: verdict.Stopped, Channels: []channelState{
		{Route: route, State: verdict.Stopped, StoppedAfter: after, StoppedAt: via},
		{Route: "status", State: verdict.OK},
	}}
}

func okOn(device string) fleetDevice {
	return fleetDevice{Device: device, State: verdict.OK, Channels: []channelState{{Route: "measurements", State: verdict.OK}, {Route: "status", State: verdict.OK}}}
}

func TestAlertsWaitForQuietAndAfterThenGroup(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	a := testAlerter(t, t0)
	fleet := []fleetDevice{
		stoppedAt("SN00000042", "measurements", "mqtt:fleet/+/telemetry", "mqtt-kafka-bridge"),
		stoppedAt("SN00000043", "measurements", "mqtt:fleet/+/telemetry", "mqtt-kafka-bridge"),
		stoppedAt("SN00000046", "measurements", "kafka:series.points", "series-ingest"),
		okOn("SN00000030"),
	}
	// Seen at once, but in the quiet time after start: nothing.
	if gs := a.round(fleet, t0.Add(time.Minute)); len(gs) != 0 {
		t.Fatalf("in the quiet time: %v", gs)
	}
	// Past the quiet time and lasting 5 minutes: one message per place.
	gs := a.round(fleet, t0.Add(11*time.Minute))
	if len(gs) != 2 {
		t.Fatalf("want 2 groups, got %d: %+v", len(gs), gs)
	}
	var bridge, series = gs[0], gs[1]
	if bridge.Service != "mqtt-kafka-bridge" {
		bridge, series = series, bridge
	}
	if len(bridge.Devices) != 2 || bridge.Event != "stopped" || bridge.Channel != "measurements" || bridge.URL != "https://hopwake.example.org/p/mqtt-kafka/" {
		t.Errorf("bridge group: %+v", bridge)
	}
	if len(series.Devices) != 1 || !strings.HasSuffix(series.URL, "#/device/SN00000046") {
		t.Errorf("series group: %+v", series)
	}
	// Told once only.
	if gs := a.round(fleet, t0.Add(12*time.Minute)); len(gs) != 0 {
		t.Fatalf("told again: %v", gs)
	}
	// SN00000042 back on its channel: resolved, for it alone.
	fleet[0] = okOn("SN00000042")
	gs = a.round(fleet, t0.Add(13*time.Minute))
	if len(gs) != 1 || gs[0].Event != "resolved" || len(gs[0].Devices) != 1 || gs[0].Devices[0] != "SN00000042" {
		t.Fatalf("resolve: %+v", gs)
	}
}

func TestAShortStopIsNotTold(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	a := testAlerter(t, t0.Add(-time.Hour))
	stop := []fleetDevice{stoppedAt("SN00000042", "measurements", "mqtt:fleet/+/telemetry", "mqtt-kafka-bridge")}
	a.round(stop, t0)
	a.round(stop, t0.Add(4*time.Minute))
	// Back before 5 minutes, then stopped again: the clock starts over.
	a.round([]fleetDevice{okOn("SN00000042")}, t0.Add(4*time.Minute+30*time.Second))
	if gs := a.round(stop, t0.Add(6*time.Minute)); len(gs) != 0 {
		t.Fatalf("a restarted stop told early: %v", gs)
	}
	if gs := a.round(stop, t0.Add(11*time.Minute)); len(gs) != 1 {
		t.Fatalf("a lasting stop not told: %v", gs)
	}
}

func TestGoneFromTheWindowIsNotBack(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	a := testAlerter(t, t0.Add(-time.Hour))
	silent := []fleetDevice{{Device: "SN00000036", State: verdict.Silent, Route: "all"}}
	a.round(silent, t0)
	if gs := a.round(silent, t0.Add(6*time.Minute)); len(gs) != 1 || gs[0].State != "silent" || gs[0].Service != "" {
		t.Fatalf("silent: %+v", gs)
	}
	// Not in the fleet at all any more: still open, nothing resolved.
	if gs := a.round(nil, t0.Add(30*time.Minute)); len(gs) != 0 {
		t.Fatalf("absent read as back: %v", gs)
	}
	if gs := a.round([]fleetDevice{{Device: "SN00000036", State: verdict.OK, Route: "all"}}, t0.Add(31*time.Minute)); len(gs) != 1 || gs[0].Event != "resolved" {
		t.Fatalf("back: %v", gs)
	}
}

func TestBehindASilentGatewayIsToldWithIt(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	a := testAlerter(t, t0.Add(-time.Hour))
	fleet := []fleetDevice{
		{Device: "SN00000036", State: verdict.Silent, Route: "all"},
		{Device: "MTSN00000036", State: verdict.Silent, Route: "all", Parent: "SN00000036", BehindSilent: true},
	}
	a.round(fleet, t0)
	gs := a.round(fleet, t0.Add(6*time.Minute))
	if len(gs) != 1 || len(gs[0].Devices) != 1 || gs[0].Devices[0] != "SN00000036" {
		t.Fatalf("gateway and child: %+v", gs)
	}
}

func TestDifferentReasonsAreDifferentMessagesAndSilenceIsOne(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	a := testAlerter(t, t0.Add(-time.Hour))
	broken := func(d, why string) fleetDevice {
		return fleetDevice{Device: d, State: verdict.Stopped, Channels: []channelState{{Route: "measurements", State: verdict.Stopped,
			StoppedAfter: "kafka:device.measurements", StoppedAt: "measurements-service", Broken: "kafka:device.measurements", BrokenReason: why}}}
	}
	fleet := []fleetDevice{
		broken("SN00000043", "required field counters not set"),
		broken("SN00000044", "unknown message type telemetry.measurements.MeasurementV2"),
		{Device: "SN00000036", State: verdict.Silent, Channels: []channelState{{Route: "measurements", State: verdict.Silent}, {Route: "status", State: verdict.Silent}}},
	}
	a.round(fleet, t0)
	gs := a.round(fleet, t0.Add(6*time.Minute))
	if len(gs) != 3 {
		t.Fatalf("want 3 messages (two causes, one silence), got %d: %+v", len(gs), gs)
	}
	silent := 0
	for _, g := range gs {
		if g.State == "silent" {
			silent++
			if g.Channel != "" || len(g.Devices) != 1 {
				t.Errorf("silence: %+v", g)
			}
		}
	}
	if silent != 1 {
		t.Errorf("silent messages: %d", silent)
	}
	fleet[2] = okOn("SN00000036")
	if gs := a.round(fleet, t0.Add(7*time.Minute)); len(gs) != 1 || gs[0].Event != "resolved" {
		t.Fatalf("back from silence: %+v", gs)
	}
}

func TestOneDeviceStoppingOnTwoChannelsIsOneMessage(t *testing.T) {
	// SN00000042 at the bridge on measurements and status (HW-110).
	t0 := time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)
	a := testAlerter(t, t0.Add(-time.Hour))
	both := fleetDevice{Device: "SN00000042", State: verdict.Stopped, Channels: []channelState{
		{Route: "measurements", State: verdict.Stopped, StoppedAfter: "mqtt:fleet/+/telemetry", StoppedAt: "mqtt-kafka-bridge"},
		{Route: "status", State: verdict.Stopped, StoppedAfter: "mqtt:fleet/+/telemetry", StoppedAt: "mqtt-kafka-bridge"},
	}}
	a.round([]fleetDevice{both}, t0)
	ts := a.round([]fleetDevice{both}, t0.Add(6*time.Minute))
	if len(ts) != 1 || ts[0].Channel != "measurements, status" || len(ts[0].Devices) != 1 || len(ts[0].stops) != 2 {
		t.Fatalf("want one message for both channels: %+v", ts)
	}
	if got := ts[0].Title(); got != "mqtt-kafka: SN00000042 stops at mqtt-kafka-bridge (measurements, status)" {
		t.Errorf("title %q", got)
	}
	// Each channel is kept apart, so one coming back resolves only it.
	partly := both
	partly.Channels = []channelState{both.Channels[0], {Route: "status", State: verdict.OK}}
	ts = a.round([]fleetDevice{partly}, t0.Add(7*time.Minute))
	if len(ts) != 1 || ts[0].Event != "resolved" || ts[0].Channel != "status" {
		t.Fatalf("status back: %+v", ts)
	}
	if len(a.open) != 1 {
		t.Fatalf("still open: %v", a.open)
	}
}

func TestABlindTapIsToldAndResolved(t *testing.T) {
	t0 := time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)
	a := testAlerter(t, t0.Add(-time.Hour))
	blind := func(now time.Time) []fleetDevice {
		return blindAsDevices([]*verdict.Blind{{Hop: "kafka:device.measurements", From: t0, To: now, Away: true}}, now)
	}
	a.round(blind(t0), t0)
	ts := a.round(blind(t0.Add(6*time.Minute)), t0.Add(6*time.Minute))
	if len(ts) != 1 || ts[0].Title() != "mqtt-kafka: Hopwake is not fully watching kafka:device.measurements" || len(ts[0].Devices) != 0 {
		t.Fatalf("%+v", ts)
	}
	if !strings.Contains(ts[0].Text(), "disconnected or not reporting") {
		t.Errorf("text %q", ts[0].Text())
	}
	// A stretch that ended over a minute ago is not news, and the tap is back.
	old := blindAsDevices([]*verdict.Blind{{Hop: "kafka:device.measurements", From: t0, To: t0.Add(6 * time.Minute)}}, t0.Add(9*time.Minute))
	ts = a.round(old, t0.Add(9*time.Minute))
	if len(ts) != 1 || ts[0].Event != "resolved" || ts[0].Title() != "mqtt-kafka: Hopwake is watching kafka:device.measurements again" {
		t.Fatalf("%+v", ts)
	}
}

func TestWrongValuesAreToldWhileWatched(t *testing.T) {
	t0 := time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)
	a := testAlerter(t, t0.Add(-time.Hour))
	f := &finding{Route: "measurements", Via: "normaliser", From: "kafka:telemetry.raw", To: "kafka:telemetry.normalized", Checked: 10, Broken: 10}
	f.Example.Field, f.Example.Expr = "temperature_k", "temp_c + 273.15"
	wrong := fleetDevice{Device: "dev-00044", State: verdict.OK, Watched: true, WrongValues: 10, WrongValue: f,
		Channels: []channelState{{Route: "measurements", State: verdict.OK}}}
	a.round([]fleetDevice{wrong}, t0)
	ts := a.round([]fleetDevice{wrong}, t0.Add(6*time.Minute))
	if len(ts) != 1 || ts[0].State != "wrong" || ts[0].Title() != "mqtt-kafka: dev-00044 sends wrong values at normaliser (measurements)" {
		t.Fatalf("%+v", ts)
	}
	if !strings.Contains(ts[0].Text(), "temperature_k does not follow its confirmed mapping temperature_k = temp_c + 273.15") {
		t.Errorf("text %q", ts[0].Text())
	}
	// The watch ending is not the values being right.
	unwatched := fleetDevice{Device: "dev-00044", State: verdict.OK, Channels: wrong.Channels}
	if ts := a.round([]fleetDevice{unwatched}, t0.Add(7*time.Minute)); len(ts) != 0 {
		t.Fatalf("resolved by the watch ending: %+v", ts)
	}
	right := unwatched
	right.Watched = true
	if ts := a.round([]fleetDevice{right}, t0.Add(8*time.Minute)); len(ts) != 1 || ts[0].Event != "resolved" || !strings.Contains(ts[0].Title(), "values right again") {
		t.Fatalf("right again: %+v", ts)
	}
}

func TestASilenceHoldsAStopUntilItEnds(t *testing.T) {
	t0 := time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)
	a := testAlerter(t, t0.Add(-time.Hour))
	a.silent = []silence{
		{ID: "s1", Devices: "SN000000*", From: t0, Until: t0.Add(30 * time.Minute)},
		// A maintenance window later on, for another device.
		{ID: "s2", Devices: "SN00000099", Channel: "status", From: t0.Add(2 * time.Hour), Until: t0.Add(3 * time.Hour)},
	}
	stopped := stoppedAt("SN00000042", "measurements", "mqtt:fleet/+/telemetry", "mqtt-kafka-bridge")
	a.round([]fleetDevice{stopped}, t0)
	if ts := a.round([]fleetDevice{stopped}, t0.Add(10*time.Minute)); len(ts) != 0 {
		t.Fatalf("told while silenced: %+v", ts)
	}
	// The silence ends and the stop still lasts: told at once.
	ts := a.round([]fleetDevice{stopped}, t0.Add(31*time.Minute))
	if len(ts) != 1 || ts[0].Event != "stopped" || !ts[0].Since.Equal(t0) {
		t.Fatalf("after the silence: %+v", ts)
	}
	for _, c := range []struct {
		sl      silence
		dev, ch string
		at      time.Time
		want    bool
	}{
		{a.silent[1], "SN00000099", "status", t0.Add(150 * time.Minute), true},
		{a.silent[1], "SN00000099", "measurements", t0.Add(150 * time.Minute), false},
		{a.silent[1], "SN00000099", "measurements, status", t0.Add(150 * time.Minute), true},
		{a.silent[1], "SN00000099", "status", t0.Add(time.Hour), false},
		{silence{Devices: "*", Until: t0.Add(time.Hour)}, "tap", "", t0, true},
		{silence{Devices: "plant/edge-2/*", Until: t0.Add(time.Hour)}, "plant/edge-2/pump-3", "", t0, true},
	} {
		if got := c.sl.holds(c.dev, nil, c.ch, c.at); got != c.want {
			t.Errorf("%+v holds %s %q at %s = %v", c.sl, c.dev, c.ch, c.at, got)
		}
	}
}
