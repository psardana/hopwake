package devmark

import (
	"testing"
	"time"

	"github.com/psardana/hopwake/internal/hop"
	"github.com/psardana/hopwake/internal/journey"
)

func TestTimeAndSeqMarks(t *testing.T) {
	recv := time.UnixMilli(1763460001000)
	msg, err := Parse([]byte(`{"v":1,"marks":[
		{"hop":"device.sent","op":"send","type":"telemetry.measurements.Measurement","time":1763460000750,"at":1763460000900},
		{"hop":"device.sent","op":"store","seq":18446744073709551615,"boot":"7","at":1},
		{"hop":"device.sent","op":"send"},
		{"hop":"device.sent","op":"jump","seq":1}],"dropped":3}`))
	if err != nil {
		t.Fatal(err)
	}
	if msg.Dropped != 3 || len(msg.Marks) != 4 {
		t.Fatalf("%+v", msg)
	}
	e, err := msg.Marks[0].Event("fleet", "SN00000042", "device:device.sent", time.Second, recv)
	if err != nil {
		t.Fatal(err)
	}
	want := journey.TimeID("fleet", "SN00000042", "telemetry.measurements.Measurement", "2025-11-18T10:00:00Z")
	if e.JourneyID != want || e.Op != hop.OpSend || !e.At.Equal(time.UnixMilli(1763460000900)) || e.MessageType != "telemetry.measurements.Measurement" {
		t.Fatalf("%+v, want journey %s", e, want)
	}
	e, err = msg.Marks[1].Event("fleet", "SN00000042", "device:device.sent", time.Second, recv)
	if err != nil {
		t.Fatal(err)
	}
	if e.JourneyID != journey.BootID("fleet", "SN00000042", "7", 18446744073709551615) || e.Op != hop.OpStore || !e.At.Equal(recv) {
		t.Fatalf("%+v: an implausible device clock must give way to the time received", e)
	}
	if _, err := msg.Marks[2].Event("fleet", "d", "h", 0, recv); err == nil {
		t.Fatal("a mark with neither seq nor time was accepted")
	}
	if _, err := msg.Marks[3].Event("fleet", "d", "h", 0, recv); err == nil {
		t.Fatal("an unknown op was accepted")
	}
	if _, err := Parse([]byte(`{"v":2,"marks":[]}`)); err == nil {
		t.Fatal("version 2 was accepted")
	}
}

func TestDropMarkCarriesItsReason(t *testing.T) {
	msg, err := Parse([]byte(`{"v":1,"marks":[{"hop":"edge.kept","op":"drop","seq":12,"reason":"buffer full: oldest reading dropped"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	e, err := msg.Marks[0].Event("edge", "sensor-05", "device:edge.kept", 0, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if e.Op != hop.OpDrop || e.Reason != "buffer full: oldest reading dropped" || e.Seq != 12 {
		t.Fatalf("%+v", e)
	}
}
