package main

import (
	"testing"
	"time"

	"github.com/psardana/hopwake/internal/journey"
	"github.com/psardana/hopwake/internal/verdict"
)

func TestSightingsKeepTheLatestAndForgetTheOld(t *testing.T) {
	t0 := time.Date(2026, 11, 22, 3, 0, 0, 0, time.UTC)
	sg := newSightings()
	a, b := sg.dev("dev-01"), sg.dev("dev-02")
	if sg.dev("dev-01") != a || a == b {
		t.Fatal("a device keeps its number")
	}
	sg.add(a, "mqtt:t", "", t0.Add(time.Minute))
	sg.add(a, "mqtt:t", "", t0) // older: ignored
	sg.add(a, "kafka:k", "", t0.Add(2*time.Minute))
	sg.add(b, "mqtt:t", "", t0)
	if len(sg.by[a]) != 2 || sg.by[a][0].at != t0.Add(time.Minute).UnixNano() {
		t.Fatalf("dev-01: %+v", sg.by[a])
	}
	sg.setGroup("plant", b, "P-07")
	if sg.groupOfDevice("plant", "dev-02") != "P-07" || sg.groupOfDevice("plant", "dev-01") != "" || sg.groupOfDevice("plant", "dev-99") != "" {
		t.Fatal("groups")
	}
	sg.prune(t0.Add(90 * time.Second))
	if len(sg.by[a]) != 1 || sg.by[b] != nil || sg.groupOf("plant", b) != "P-07" {
		t.Fatalf("after pruning: %+v %+v", sg.by[a], sg.by[b])
	}
}

func TestGroupsCountHealthyDevicesNotListed(t *testing.T) {
	t0 := time.Date(2026, 11, 22, 3, 10, 0, 0, time.UTC)
	// Only P-12's 3 silent devices are listed; its 22 healthy ones and
	// P-30's 40 are counted.
	var devices []fleetDevice
	for i := range 3 {
		devices = append(devices, fleetDevice{Device: "dev-" + string(rune('a'+i)), State: verdict.Silent, LastSeen: map[string]time.Time{"mqtt:t": t0}})
	}
	member := func(_, device string) string { return "P-12" }
	gs := judgeGroups([]journey.Group{{Name: "plant", FromTopic: "plants/{group}/t"}}, devices, member,
		map[string]map[string]int{"plant": {"P-12": 22, "P-30": 40}}, func(fleetDevice) string { return "" })
	if len(gs) != 2 || gs[0].Value != "P-12" || gs[0].Devices != 25 || gs[0].OK != 22 || gs[0].Silent != 3 || gs[0].Event != nil {
		t.Fatalf("P-12: %+v", gs)
	}
	if gs[1].Value != "P-30" || gs[1].Devices != 40 || gs[1].OK != 40 {
		t.Fatalf("P-30: %+v", gs[1])
	}
}
