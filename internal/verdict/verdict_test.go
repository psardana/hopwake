package verdict

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

var route = []string{"mqtt:plant/+/+/telemetry", "kafka:telemetry.raw", "kafka:telemetry.normalized"}
var now = time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC)

// journeys builds newest-first journeys, one per second ending 20 s ago,
// each reaching hops[0..reach[i]].
func journeys(reach ...int) []Journey {
	var out []Journey
	for i, r := range reach {
		first := now.Add(-20*time.Second - time.Duration(i)*time.Second)
		j := Journey{ID: "j", Seq: uint64(100 - i), First: first}
		for h := 0; h <= r; h++ {
			j.Hops = append(j.Hops, HopTime{Hop: route[h], At: first.Add(time.Duration(h) * 10 * time.Millisecond)})
		}
		out = append(out, j)
	}
	return out
}

func TestHealthyDevice(t *testing.T) {
	js := journeys(2, 2, 2)
	v := Decide("dev-00044", route, js, now, 15*time.Second, nil)
	if v.State != OK || v.Median != 20*time.Millisecond || !strings.Contains(v.Sentence, "reach every hop") {
		t.Fatalf("%+v", v)
	}
	for _, j := range js {
		if j.Reached != 2 {
			t.Fatalf("the caller's journeys must carry how far they got: %d", j.Reached)
		}
	}
}

func TestStopsAfterTheFirstHop(t *testing.T) {
	v := Decide("dev-00042", route, journeys(0, 0, 0, 2, 2), now, 15*time.Second, nil)
	if v.State != Stopped || v.StoppedAfter != route[0] || v.NotReached != route[1] || v.Missing != 3 {
		t.Fatalf("%+v", v)
	}
	if v.LastComplete == nil || !v.LastComplete.Equal(now.Add(-23*time.Second)) {
		t.Fatalf("last complete %v", v.LastComplete)
	}
	if !strings.Contains(v.Sentence, "stop after mqtt:plant/+/+/telemetry. 3 readings") {
		t.Fatal(v.Sentence)
	}
}

func TestStopsBeforeTheLastHop(t *testing.T) {
	v := Decide("dev-00043", route, journeys(1, 1), now, 15*time.Second, nil)
	if v.State != Stopped || v.StoppedAfter != "kafka:telemetry.raw" || v.NotReached != "kafka:telemetry.normalized" {
		t.Fatalf("%+v", v)
	}
}

func TestRecentJourneysAreNotJudged(t *testing.T) {
	js := journeys(0)
	js[0].First = now.Add(-2 * time.Second)
	v := Decide("dev-00001", route, js, now, 15*time.Second, nil)
	if v.State != OK || !strings.Contains(v.Sentence, "on their way") {
		t.Fatalf("%+v", v)
	}
}

func TestSilentAndUnknown(t *testing.T) {
	seen := &HopTime{Hop: route[0], At: now.Add(-5 * time.Minute)}
	if v := Decide("dev-00042", route, nil, now, 15*time.Second, seen); v.State != Silent || !strings.Contains(v.Sentence, "09:55:00") {
		t.Fatalf("%+v", v)
	}
	if v := Decide("dev-09999", route, nil, now, 15*time.Second, nil); v.State != Unknown {
		t.Fatalf("%+v", v)
	}
}

func TestQuick(t *testing.T) {
	g, s := 15*time.Second, 60*time.Second
	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	cases := []struct {
		name  string
		last  map[string]time.Time
		state State
		after string
	}{
		{"healthy", map[string]time.Time{route[0]: ago(time.Second), route[1]: ago(time.Second), route[2]: ago(time.Second)}, OK, ""},
		{"stops after mqtt", map[string]time.Time{route[0]: ago(time.Second), route[1]: ago(3 * time.Minute), route[2]: ago(3 * time.Minute)}, Stopped, route[0]},
		{"stops before last", map[string]time.Time{route[0]: ago(time.Second), route[1]: ago(time.Second), route[2]: ago(2 * time.Minute)}, Stopped, route[1]},
		{"just stopped, within grace", map[string]time.Time{route[0]: ago(time.Second), route[1]: ago(10 * time.Second), route[2]: ago(10 * time.Second)}, OK, ""},
		{"silent", map[string]time.Time{route[0]: ago(5 * time.Minute), route[1]: ago(5 * time.Minute), route[2]: ago(5 * time.Minute)}, Silent, ""},
		{"never seen", map[string]time.Time{}, Unknown, ""},
	}
	for _, c := range cases {
		state, after := Quick(route, c.last, now, g, s)
		if state != c.state || after != c.after {
			t.Errorf("%s: got %s %q, want %s %q", c.name, state, after, c.state, c.after)
		}
	}
}

func TestHopsOutsideTheRouteAreIgnored(t *testing.T) {
	js := journeys(0)
	js[0].Hops = []HopTime{{Hop: "kafka:telemetry.dlq", At: js[0].First}}
	v := Decide("dev-00043", route, js, now, 15*time.Second, nil)
	if v.State != Stopped || v.StoppedAfter != "" {
		t.Fatalf("%+v", v)
	}
}

func TestAssembleSplitsReadingsFromDifferentBoots(t *testing.T) {
	t0 := now.Add(-10 * time.Minute)
	ev := []Event{
		// seq 1 before the reboot, at two hops
		{JourneyID: "a", Seq: 1, Hop: route[0], At: t0},
		{JourneyID: "a", Seq: 1, Hop: route[1], At: t0.Add(20 * time.Millisecond)},
		// seq 1 again, five minutes later, after a reboot: only at the first hop
		{JourneyID: "a", Seq: 1, Hop: route[0], At: t0.Add(5 * time.Minute)},
		{JourneyID: "b", Seq: 2, Hop: route[0], At: t0.Add(time.Second)},
	}
	js := Assemble(ev, time.Minute)
	if len(js) != 3 {
		t.Fatalf("got %d journeys: %+v", len(js), js)
	}
	if !js[0].First.Equal(t0.Add(5*time.Minute)) || len(js[0].Hops) != 1 {
		t.Fatalf("newest first, and the rebooted reading stands alone: %+v", js[0])
	}
	if js[2].ID != "a" || len(js[2].Hops) != 2 {
		t.Fatalf("the original reading keeps both hops: %+v", js[2])
	}
}

func TestStopAtNamedService(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	route := []string{"mqtt", "raw", "normalized"}
	var js []Journey
	for i := 0; i < 5; i++ {
		at := now.Add(-time.Duration(30+i) * time.Second)
		js = append(js, Journey{ID: string(rune('a' + i)), First: at, Hops: []HopTime{{Hop: "mqtt", At: at}}})
	}
	v := Decide("d", route, js, now, 15*time.Second, nil)
	v.At("d", "bridge")
	if v.StoppedAt != "bridge" || !strings.Contains(v.Sentence, "stop at bridge") || !strings.Contains(v.Sentence, "never arrived at raw") {
		t.Fatalf("%+v", v)
	}
	ok := Verdict{State: OK, Sentence: "fine"}
	ok.At("d", "bridge")
	if ok.StoppedAt != "" || ok.Sentence != "fine" {
		t.Fatalf("At changed a healthy verdict: %+v", ok)
	}
}

func TestRejectionsNameTheReason(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	route := []string{"mqtt", "raw", "normalized"}
	var ev []Event
	for i := 0; i < 6; i++ {
		at := now.Add(-time.Duration(30+i) * time.Second)
		id := fmt.Sprintf("j%d", i)
		ev = append(ev, Event{JourneyID: id, Hop: "mqtt", At: at}, Event{JourneyID: id, Hop: "raw", At: at.Add(time.Millisecond)})
		if i < 4 {
			ev = append(ev, Event{JourneyID: id, Hop: "dlq", At: at.Add(2 * time.Millisecond), Op: "drop", Reason: "no field temp_c"})
		}
	}
	js := Assemble(ev, time.Minute)
	v := Decide("d", route, js, now, 15*time.Second, nil)
	if v.State != Stopped || v.Missing != 6 || v.Rejected != 4 || v.Reason != "no field temp_c" || v.NotReached != "normalized" {
		t.Fatalf("%+v", v)
	}
	v.At("d", "normaliser")
	want := "the normaliser rejected 4 readings since"
	if !strings.Contains(v.Sentence, want) || !strings.Contains(v.Sentence, ": no field temp_c. 2 more never arrived at normalized.") {
		t.Fatalf("sentence %q", v.Sentence)
	}
}

func TestTheFirstHopRefusesWithItsReason(t *testing.T) {
	// An ingest service's hook marks the readings it turned away as dropped,
	// at the route's first hop: stopped there, with the service's reason.
	now := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)
	route := []string{"hook:ingest.accepted", "mqtt:readings/+", "hook:store.stored"}
	var ev []Event
	for i := 0; i < 5; i++ {
		at := now.Add(-time.Duration(30+i*2) * time.Second)
		ev = append(ev, Event{JourneyID: fmt.Sprintf("j%d", i), Hop: "hook:ingest.accepted", At: at, Op: "drop", Reason: "401: the device's token has expired"})
	}
	v := Decide("dev-03", route, Assemble(ev, time.Minute), now, 15*time.Second, nil)
	if v.State != Stopped || v.Rejected != 5 || v.NotReached != "hook:ingest.accepted" || v.StoppedAfter != "" {
		t.Fatalf("%+v", v)
	}
	v.At("dev-03", "ingest")
	if want := "dev-03: the ingest rejected 5 readings since"; !strings.Contains(v.Sentence, want) || !strings.HasSuffix(v.Sentence, ": 401: the device's token has expired.") {
		t.Fatalf("sentence %q", v.Sentence)
	}
}

func TestUnreadableReadingsExplainTheStop(t *testing.T) {
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	route := []string{"mqtt", "raw", "stored"}
	var ev []Event
	for i := 0; i < 3; i++ {
		at := now.Add(-time.Duration(30+i) * time.Second)
		id := fmt.Sprintf("j%d", i)
		why := "unknown message type m.ReadingV2"
		ev = append(ev, Event{JourneyID: id, Hop: "mqtt", At: at, Op: "error", Reason: why},
			Event{JourneyID: id, Hop: "raw", At: at.Add(time.Millisecond), Op: "error", Reason: why})
	}
	v := Decide("d", route, Assemble(ev, time.Minute), now, 15*time.Second, nil)
	v.At("d", "store-service")
	if v.Unreadable != 3 || v.Rejected != 0 {
		t.Fatalf("%+v", v)
	}
	want := "readings stop at store-service. 3 readings since 11:59:28 UTC reached raw and never arrived at stored. They could not be read at raw: unknown message type m.ReadingV2."
	if !strings.Contains(v.Sentence, want) {
		t.Fatalf("sentence %q", v.Sentence)
	}
}

func TestUnreadableReadingsSayWhereAndWhy(t *testing.T) {
	// Records whose schema the registry does not have are not known as any
	// type, so they reach no hop of the route; the sentence says why.
	first := now.Add(-20 * time.Second)
	js := []Journey{{ID: "j", First: first, Hops: []HopTime{{Hop: "kafka:readings.avro", At: first}},
		Invalid: map[string]string{"kafka:readings.proto": "schema 9999 not found in the registry", "kafka:readings.avro": "schema 9999 not found in the registry"}}}
	v := Decide("dev-05", []string{"kafka:readings.raw", "kafka:readings.stored"}, js, now, 15*time.Second, nil)
	if v.State != Stopped || v.Sentence != "dev-05: readings arrive at kafka:readings.avro but cannot be read: schema 9999 not found in the registry." {
		t.Fatalf("%+v", v)
	}
}

// edgeRoute: a gateway keeps readings while its uplink is down, up to an hour.
var edgeRoute = []string{"device:edge.kept", "mqtt:sites/+/up", "hook:store.stored"}
var edgeHolds = map[string]time.Duration{"device:edge.kept": time.Hour}

// edgeJourney is one reading kept at the gateway at first, going on after
// wait (none: it never left), newest first by first.
func edgeJourney(first time.Time, wait time.Duration, left bool) Journey {
	j := Journey{ID: "j", First: first, Hops: []HopTime{{Hop: edgeRoute[0], At: first}}}
	if left {
		j.Hops = append(j.Hops, HopTime{Hop: edgeRoute[1], At: first.Add(wait)}, HopTime{Hop: edgeRoute[2], At: first.Add(wait + 5*time.Millisecond)})
	}
	return j
}

func TestHeldAtAHopThatKeepsReadings(t *testing.T) {
	var js []Journey
	for i := 0; i < 5; i++ { // kept for the last minutes, not gone on yet
		js = append(js, edgeJourney(now.Add(-time.Duration(30+i*60)*time.Second), 0, false))
	}
	js = append(js, edgeJourney(now.Add(-10*time.Minute), 10*time.Millisecond, true))
	v := Judge("sensor-05", edgeRoute, edgeHolds, js, now, 15*time.Second, nil)
	if v.State != Held || v.Missing != 5 || v.StoppedAfter != edgeRoute[0] || v.NotReached != edgeRoute[1] || v.HoldsFor != time.Hour {
		t.Fatalf("%+v", v)
	}
	if !strings.Contains(v.Sentence, "held at device:edge.kept. 5 readings since") || !strings.Contains(v.Sentence, "up to 1h0m0s") {
		t.Fatal(v.Sentence)
	}
	// Without the holding time, the same readings are a stop.
	if v := Decide("sensor-05", edgeRoute, js, now, 15*time.Second, nil); v.State != Stopped {
		t.Fatalf("%+v", v)
	}
}

func TestReadingsThatWaitedAreLateNotLost(t *testing.T) {
	var js []Journey
	for i := 0; i < 3; i++ { // the newest went straight on
		js = append(js, edgeJourney(now.Add(-time.Duration(20+i)*time.Second), 10*time.Millisecond, true))
	}
	for i := 0; i < 4; i++ { // these waited at the gateway, then went on
		js = append(js, edgeJourney(now.Add(-time.Duration(5+i)*time.Minute), time.Duration(4-i)*time.Minute+30*time.Second, true))
	}
	v := Judge("sensor-06", edgeRoute, edgeHolds, js, now, 15*time.Second, nil)
	if v.State != OK || v.Late != 4 || v.LateMax != 4*time.Minute+30*time.Second || v.LateAt != edgeRoute[0] || v.Lost != 0 {
		t.Fatalf("%+v", v)
	}
	if !strings.Contains(v.Sentence, "4 readings arrived late, after waiting up to 4m30s at device:edge.kept.") {
		t.Fatal(v.Sentence)
	}
}

func TestKeptReadingsThatNeverWentOnAreLost(t *testing.T) {
	var js []Journey
	for i := 0; i < 3; i++ {
		js = append(js, edgeJourney(now.Add(-time.Duration(20+i)*time.Second), 10*time.Millisecond, true))
	}
	for i := 0; i < 2; i++ { // kept 2 hours ago and never sent: the gateway threw them away
		js = append(js, edgeJourney(now.Add(-2*time.Hour-time.Duration(i)*time.Second), 0, false))
	}
	v := Judge("sensor-11", edgeRoute, edgeHolds, js, now, 15*time.Second, nil)
	if v.State != OK || v.Lost != 2 || v.LostAt != edgeRoute[0] || !strings.Contains(v.Sentence, "2 readings kept at device:edge.kept since") {
		t.Fatalf("%+v", v)
	}
}

func TestQuickHeld(t *testing.T) {
	last := map[string]time.Time{edgeRoute[0]: now.Add(-5 * time.Second), edgeRoute[1]: now.Add(-4 * time.Minute), edgeRoute[2]: now.Add(-4 * time.Minute)}
	if st, after := QuickHolds(edgeRoute, edgeHolds, last, now, 15*time.Second, time.Minute); st != Held || after != edgeRoute[0] {
		t.Fatalf("%s %s", st, after)
	}
	last[edgeRoute[1]], last[edgeRoute[2]] = now.Add(-2*time.Hour), now.Add(-2*time.Hour)
	if st, _ := QuickHolds(edgeRoute, edgeHolds, last, now, 15*time.Second, time.Minute); st != Stopped {
		t.Fatalf("held longer than the hop may keep them: %s", st)
	}
}

func TestMedianCountsOnlyTheRoutesHops(t *testing.T) {
	js := journeys(2, 2, 2)
	for k := range js { // served on demand, or another channel's sink, much later
		js[k].Hops = append(js[k].Hops, HopTime{Hop: "hook:api.served", At: js[k].First.Add(9 * time.Second)})
	}
	if v := Decide("dev-00044", route, js, now, 15*time.Second, nil); v.Median != 20*time.Millisecond {
		t.Fatalf("median %s, want the route's own 20ms", v.Median)
	}
}

// A gateway that changes a reading's encoding: the readings arrive at the
// next hop, but the tap cannot number them there (journey.UnnumberedHop).
// The stop is told apart from a hop that never had them.
func TestUnnumberedReadingsSayWhyTheyStop(t *testing.T) {
	side := route[1] + "#unnumbered"
	why := `"seq" holds an object, not a sequence number`
	unnumbered := func(n int) []Journey {
		var out []Journey
		for i := range n {
			at := now.Add(-20*time.Second - time.Duration(i)*time.Second)
			out = append(out, Journey{ID: fmt.Sprintf("u%d", i), First: at, Hops: []HopTime{{Hop: side, At: at}}, Invalid: map[string]string{side: why}})
		}
		return out
	}
	js := append(journeys(0, 0, 0), unnumbered(3)...)
	v := Decide("plc-1/SlowUInt5", route, js, now, 15*time.Second, nil)
	if v.State != Stopped || v.Missing != 3 || v.NotReached != route[1] || v.Unnumbered != 3 || v.UnnumberedAt != route[1] || v.UnnumberedWhy != why {
		t.Fatalf("%+v", v)
	}
	if !strings.Contains(v.Sentence, "3 readings arrived at "+route[1]+" but could not be numbered there: "+why) {
		t.Fatal(v.Sentence)
	}
	// Without them, the same stop says nothing of numbering.
	if v := Decide("plc-1/SlowUInt5", route, journeys(0, 0, 0), now, 15*time.Second, nil); v.Unnumbered != 0 || strings.Contains(v.Sentence, "numbered") {
		t.Fatalf("%+v", v)
	}
	// Only unreadable readings at the first hop: stopped there, with why.
	v = Decide("dev-1", route, unnumbered(2), now, 15*time.Second, nil)
	if v.State != Stopped || v.NotReached != route[1] || !strings.Contains(v.Sentence, "could not be numbered there") {
		t.Fatalf("%+v", v)
	}
}
