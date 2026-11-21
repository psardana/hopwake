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
	s := &server{rules: &journey.Config{Tenant: "energy-storage", Alerts: &journey.Alerts{After: 5 * time.Minute, QuietAfterStart: 10 * time.Minute}}}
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
		stoppedAt("EMS0000042", "measurements", "mqtt:fleet/+/telemetry", "mqtt-kafka-bridge"),
		stoppedAt("EMS0000043", "measurements", "mqtt:fleet/+/telemetry", "mqtt-kafka-bridge"),
		stoppedAt("EMS0000046", "measurements", "kafka:series.points", "tsdb-ingest"),
		okOn("EMS0000030"),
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
	var bridge, tsdb = gs[0], gs[1]
	if bridge.Service != "mqtt-kafka-bridge" {
		bridge, tsdb = tsdb, bridge
	}
	if len(bridge.Devices) != 2 || bridge.Event != "stopped" || bridge.Channel != "measurements" || bridge.URL != "https://hopwake.example.org/p/energy-storage/" {
		t.Errorf("bridge group: %+v", bridge)
	}
	if len(tsdb.Devices) != 1 || !strings.HasSuffix(tsdb.URL, "#/device/EMS0000046") {
		t.Errorf("tsdb group: %+v", tsdb)
	}
	// Told once only.
	if gs := a.round(fleet, t0.Add(12*time.Minute)); len(gs) != 0 {
		t.Fatalf("told again: %v", gs)
	}
	// EMS0000042 back on its channel: resolved, for it alone.
	fleet[0] = okOn("EMS0000042")
	gs = a.round(fleet, t0.Add(13*time.Minute))
	if len(gs) != 1 || gs[0].Event != "resolved" || len(gs[0].Devices) != 1 || gs[0].Devices[0] != "EMS0000042" {
		t.Fatalf("resolve: %+v", gs)
	}
}

func TestAShortStopIsNotTold(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	a := testAlerter(t, t0.Add(-time.Hour))
	stop := []fleetDevice{stoppedAt("EMS0000042", "measurements", "mqtt:fleet/+/telemetry", "mqtt-kafka-bridge")}
	a.round(stop, t0)
	a.round(stop, t0.Add(4*time.Minute))
	// Back before 5 minutes, then stopped again: the clock starts over.
	a.round([]fleetDevice{okOn("EMS0000042")}, t0.Add(4*time.Minute+30*time.Second))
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
	silent := []fleetDevice{{Device: "EMS0000036", State: verdict.Silent, Route: "all"}}
	a.round(silent, t0)
	if gs := a.round(silent, t0.Add(6*time.Minute)); len(gs) != 1 || gs[0].State != "silent" || gs[0].Service != "" {
		t.Fatalf("silent: %+v", gs)
	}
	// Not in the fleet at all any more: still open, nothing resolved.
	if gs := a.round(nil, t0.Add(30*time.Minute)); len(gs) != 0 {
		t.Fatalf("absent read as back: %v", gs)
	}
	if gs := a.round([]fleetDevice{{Device: "EMS0000036", State: verdict.OK, Route: "all"}}, t0.Add(31*time.Minute)); len(gs) != 1 || gs[0].Event != "resolved" {
		t.Fatalf("back: %v", gs)
	}
}

func TestBehindASilentGatewayIsToldWithIt(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	a := testAlerter(t, t0.Add(-time.Hour))
	fleet := []fleetDevice{
		{Device: "EMS0000036", State: verdict.Silent, Route: "all"},
		{Device: "WBEMS0000036", State: verdict.Silent, Route: "all", Parent: "EMS0000036", BehindSilent: true},
	}
	a.round(fleet, t0)
	gs := a.round(fleet, t0.Add(6*time.Minute))
	if len(gs) != 1 || len(gs[0].Devices) != 1 || gs[0].Devices[0] != "EMS0000036" {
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
		broken("EMS0000043", "required field counters not set"),
		broken("EMS0000044", "unknown message type energy.measurements.MeasurementV2"),
		{Device: "EMS0000036", State: verdict.Silent, Channels: []channelState{{Route: "measurements", State: verdict.Silent}, {Route: "status", State: verdict.Silent}}},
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
	fleet[2] = okOn("EMS0000036")
	if gs := a.round(fleet, t0.Add(7*time.Minute)); len(gs) != 1 || gs[0].Event != "resolved" {
		t.Fatalf("back from silence: %+v", gs)
	}
}

func TestOneDeviceStoppingOnTwoChannelsIsOneMessage(t *testing.T) {
	// EMS0000042 at the bridge on measurements and status (HW-110).
	t0 := time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)
	a := testAlerter(t, t0.Add(-time.Hour))
	both := fleetDevice{Device: "EMS0000042", State: verdict.Stopped, Channels: []channelState{
		{Route: "measurements", State: verdict.Stopped, StoppedAfter: "mqtt:fleet/+/telemetry", StoppedAt: "mqtt-kafka-bridge"},
		{Route: "status", State: verdict.Stopped, StoppedAfter: "mqtt:fleet/+/telemetry", StoppedAt: "mqtt-kafka-bridge"},
	}}
	a.round([]fleetDevice{both}, t0)
	ts := a.round([]fleetDevice{both}, t0.Add(6*time.Minute))
	if len(ts) != 1 || ts[0].Channel != "measurements, status" || len(ts[0].Devices) != 1 || len(ts[0].stops) != 2 {
		t.Fatalf("want one message for both channels: %+v", ts)
	}
	if got := ts[0].Title(); got != "energy-storage: EMS0000042 stops at mqtt-kafka-bridge (measurements, status)" {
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
	if len(ts) != 1 || ts[0].Title() != "energy-storage: Hopwake is not fully watching kafka:device.measurements" || len(ts[0].Devices) != 0 {
		t.Fatalf("%+v", ts)
	}
	if !strings.Contains(ts[0].Text(), "disconnected or not reporting") {
		t.Errorf("text %q", ts[0].Text())
	}
	// A stretch that ended over a minute ago is not news, and the tap is back.
	old := blindAsDevices([]*verdict.Blind{{Hop: "kafka:device.measurements", From: t0, To: t0.Add(6 * time.Minute)}}, t0.Add(9*time.Minute))
	ts = a.round(old, t0.Add(9*time.Minute))
	if len(ts) != 1 || ts[0].Event != "resolved" || ts[0].Title() != "energy-storage: Hopwake is watching kafka:device.measurements again" {
		t.Fatalf("%+v", ts)
	}
}
