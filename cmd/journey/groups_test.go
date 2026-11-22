package main

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/psardana/hopwake/internal/journey"
	"github.com/psardana/hopwake/internal/verdict"
)

// twoPlants is 25 devices in plant P-07, all silent since about the same
// minute, and 25 in P-12, of which 3 are silent.
func twoPlants(t0 time.Time) ([]fleetDevice, map[string]map[string]string) {
	var devices []fleetDevice
	member := map[string]map[string]string{"plant": {}}
	for i := range 50 {
		d := fmt.Sprintf("dev-%02d", i+1)
		plant := "P-07"
		if i >= 25 {
			plant = "P-12"
		}
		member["plant"][d] = plant
		fd := fleetDevice{Device: d, State: verdict.OK, LastSeen: map[string]time.Time{"mqtt:plants/+/sensors/+/telemetry": t0.Add(10 * time.Minute)}}
		if plant == "P-07" || i >= 47 {
			fd.State = verdict.Silent
			fd.LastSeen["mqtt:plants/+/sensors/+/telemetry"] = t0.Add(time.Duration(i%5) * 10 * time.Second)
		}
		devices = append(devices, fd)
	}
	return devices, member
}

func lookup(member map[string]map[string]string) func(name, device string) string {
	return func(name, device string) string { return member[name][device] }
}

func TestGroupsFailTogether(t *testing.T) {
	t0 := time.Date(2026, 11, 22, 3, 10, 0, 0, time.UTC)
	devices, member := twoPlants(t0)
	gs := judgeGroups([]journey.Group{{Name: "plant", FromTopic: "plants/{group}/sensors/+/telemetry"}}, devices, lookup(member), nil, func(fleetDevice) string { return "" })
	if len(gs) != 2 || gs[0].Value != "P-07" || gs[0].Event == nil || gs[0].Event.Affected != 25 || gs[0].Silent != 25 {
		t.Fatalf("P-07 should fail as a plant: %+v", gs)
	}
	if gs[1].Value != "P-12" || gs[1].Event != nil || gs[1].Silent != 3 || gs[1].OK != 22 {
		t.Fatalf("P-12 has 3 silent devices, no plant event: %+v", gs[1])
	}
	if !strings.HasPrefix(gs[0].Event.Sentence, "plant P-07 is silent: 25 of its 25 devices since 03:10:00 UTC") {
		t.Fatalf("sentence %q", gs[0].Event.Sentence)
	}
	if devices[0].GroupEvent != "plant:P-07" || devices[49].GroupEvent != "" || devices[49].Groups["plant"] != "P-12" || devices[30].Groups != nil {
		t.Fatalf("marks: %+v %+v", devices[0], devices[49])
	}
	// Failures that began further apart than the window are not one event.
	for i := range 25 {
		devices[i].LastSeen["mqtt:plants/+/sensors/+/telemetry"] = t0.Add(time.Duration(i) * time.Minute)
		devices[i].GroupEvent = ""
	}
	gs = judgeGroups([]journey.Group{{Name: "plant", FromTopic: "plants/{group}/sensors/+/telemetry"}}, devices, lookup(member), nil, func(fleetDevice) string { return "" })
	if gs[0].Value == "P-07" && gs[0].Event != nil {
		t.Fatalf("spread over 25 minutes is not together: %+v", gs[0].Event)
	}
}

func TestGroupAlertIsOneMessage(t *testing.T) {
	t0 := time.Date(2026, 11, 22, 3, 10, 0, 0, time.UTC)
	devices, member := twoPlants(t0)
	judgeGroups([]journey.Group{{Name: "plant", FromTopic: "plants/{group}/sensors/+/telemetry"}}, devices, lookup(member), nil, func(fleetDevice) string { return "" })
	a := testAlerter(t, t0.Add(-time.Hour))
	a.round(devices, t0.Add(time.Minute))
	gs := a.round(devices, t0.Add(7*time.Minute))
	if len(gs) != 2 {
		t.Fatalf("want one plant message and one for the 3 others, got %d: %v", len(gs), gs)
	}
	titles := gs[0].Title() + " | " + gs[1].Title()
	if !strings.Contains(titles, "plant P-07, 25 of its 25 devices, are silent") || !strings.Contains(titles, "3 devices are silent") {
		t.Fatalf("titles: %s", titles)
	}
}

func TestSilenceByGroup(t *testing.T) {
	now := time.Date(2026, 11, 22, 3, 10, 0, 0, time.UTC)
	sl := silence{Devices: "plant:P-0*", From: now.Add(-time.Minute), Until: now.Add(time.Hour)}
	if !sl.holds("dev-01", map[string]string{"plant": "P-07"}, "", now) {
		t.Fatal("plant:P-0* should hold a device of P-07")
	}
	if sl.holds("dev-01", map[string]string{"plant": "P-12"}, "", now) || sl.holds("dev-01", nil, "", now) {
		t.Fatal("plant:P-0* should not hold P-12 or a device in no plant")
	}
}
