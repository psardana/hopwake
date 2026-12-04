package sparkplug

import (
	"encoding/json"
	"errors"
	"testing"
)

func u(n uint64) *uint64 { return &n }

func TestParseTopic(t *testing.T) {
	cases := map[string]string{
		"spBv1.0/plant-1/DDATA/edge-7/pump-3": "plant-1/edge-7/pump-3",
		"spBv1.0/plant-1/NBIRTH/edge-7":       "plant-1/edge-7",
	}
	for topic, want := range cases {
		tp, ok := ParseTopic(topic)
		if !ok || tp.ID() != want {
			t.Errorf("%s: %+v %v, want %s", topic, tp, ok, want)
		}
	}
	for _, bad := range []string{"spBv1.0/STATE/host-1", "spBv1.0/plant-1/DDATA/edge-7", "spBv1.0/plant-1/NDATA/edge-7/pump-3", "plant/x/y/z", "spBv1.0/plant-1/XDATA/edge-7"} {
		if _, ok := ParseTopic(bad); ok {
			t.Errorf("%s: parsed", bad)
		}
	}
}

func TestBirthNamesTheAliasesOfLaterData(t *testing.T) {
	r := NewReader()
	nb, _ := ParseTopic("spBv1.0/plant-1/NBIRTH/edge-7")
	db, _ := ParseTopic("spBv1.0/plant-1/DBIRTH/edge-7/pump-3")
	dd, _ := ParseTopic("spBv1.0/plant-1/DDATA/edge-7/pump-3")

	if _, err := r.Decode(nb, Encode(1000, u(0), []Metric{{Name: "bdSeq", Datatype: Int64, Value: int64(4)}})); err != nil {
		t.Fatal(err)
	}
	birth := Encode(1001, u(1), []Metric{
		{Name: "flow_lpm", Alias: u(10), Datatype: Double, Value: 12.5},
		{Name: "state", Alias: u(11), Datatype: String, Value: "running"},
		{Name: "temp_c", Alias: u(12), Datatype: Int32, Value: int64(-4)},
	})
	m, err := r.Decode(db, birth)
	if err != nil {
		t.Fatal(err)
	}
	if m.Metrics["temp_c"] != json.Number("-4") || m.Metrics["state"] != "running" {
		t.Errorf("birth: %#v", m.Metrics)
	}
	data := Encode(1795046400123, u(2), []Metric{{Alias: u(10), Datatype: Double, Value: 13.25}, {Alias: u(12), Datatype: Int32, Value: int64(-5)}})
	m, err = r.Decode(dd, data)
	if err != nil {
		t.Fatal(err)
	}
	if m.Timestamp != 1795046400123 || *m.Seq != 2 || m.Metrics["flow_lpm"] != json.Number("13.25") || m.Metrics["temp_c"] != json.Number("-5") {
		t.Errorf("data: %+v", m)
	}
	if got := string(m.JSON()); got != `{"timestamp":1795046400123,"seq":2,"metrics":{"flow_lpm":13.25,"temp_c":-5}}` {
		t.Errorf("json: %s", got)
	}
	if fp := m.Shape().Fingerprint; fp == "" {
		t.Error("no shape")
	}

	// A new NBIRTH starts a new session: the devices' aliases are gone until
	// they are born again.
	if _, err := r.Decode(nb, Encode(2000, u(0), []Metric{{Name: "bdSeq", Datatype: Int64, Value: int64(5)}})); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Decode(dd, data); !errors.Is(err, ErrUnknownAlias) {
		t.Errorf("data after a rebirth without DBIRTH: %v", err)
	}
}

// A reader that started after the births cannot name the metrics, which is
// its own blindness, not the device's fault.
func TestDataFromASessionBornBeforeTheReader(t *testing.T) {
	dd, _ := ParseTopic("spBv1.0/plant-1/DDATA/edge-9/pump-1")
	m, err := NewReader().Decode(dd, Encode(1, u(0), []Metric{{Alias: u(3), Datatype: Double, Value: 1.0}}))
	if err != nil || m.Metrics["alias:3"] != json.Number("1") {
		t.Errorf("got %+v, %v", m, err)
	}
}

// After the node's NBIRTH, a device that was not born uses aliases nothing defined.
func TestDataOfADeviceNotBornInTheSession(t *testing.T) {
	r := NewReader()
	nb, _ := ParseTopic("spBv1.0/plant-1/NBIRTH/edge-9")
	dd, _ := ParseTopic("spBv1.0/plant-1/DDATA/edge-9/pump-1")
	if _, err := r.Decode(nb, Encode(1, u(0), nil)); err != nil {
		t.Fatal(err)
	}
	_, err := r.Decode(dd, Encode(2, u(1), []Metric{{Alias: u(3), Datatype: Double, Value: 1.0}}))
	if !errors.Is(err, ErrUnknownAlias) || err.Error() != "sparkplug: unknown metric alias: DDATA plant-1/edge-9/pump-1 used alias 3, which no birth of this session defined" {
		t.Errorf("got %v", err)
	}
}

func TestNotAPayload(t *testing.T) {
	dd, _ := ParseTopic("spBv1.0/plant-1/DDATA/edge-9/pump-1")
	if _, err := NewReader().Decode(dd, []byte{0xff, 0xff, 0xff}); err == nil {
		t.Error("garbage decoded")
	}
}
