package fleet

import (
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	got, err := Parse(strings.NewReader("# site-00\ndev-00000\n\n  dev-00001  \ndev-00000\n"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got.Devices, ",") != "dev-00000,dev-00001" {
		t.Fatalf("got %v", got)
	}
}

func TestParseRejectsBadIDs(t *testing.T) {
	for _, in := range []string{"dev 00001\n", "/dev\n", "plant//pump\n", "plant/pump/\n", strings.Repeat("x", 129) + "\n"} {
		if _, err := Parse(strings.NewReader(in)); err == nil {
			t.Errorf("accepted %q", in)
		}
	}
}

func TestReferenceFleetFile(t *testing.T) {
	got, err := Load("../../reference/fleet.txt")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Devices) != 50 || got.Devices[0] != "dev-00000" || got.Devices[49] != "dev-00049" {
		t.Fatalf("got %d devices", len(got.Devices))
	}
}

// Sparkplug B names a device group/edge/device.
func TestParseAcceptsPartsJoinedBySlashes(t *testing.T) {
	got, err := Parse(strings.NewReader("plant/edge-1/pump-1\nplant/edge-1\n"))
	if err != nil || len(got.Devices) != 2 {
		t.Fatalf("%v %v", got, err)
	}
}

func TestParseGroups(t *testing.T) {
	got, err := Parse(strings.NewReader("dev-01 plant=P-07 line=L2\ndev-02   plant=P-12\ndev-03\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Devices) != 3 || got.Groups["plant"]["dev-01"] != "P-07" || got.Groups["line"]["dev-01"] != "L2" || got.Groups["plant"]["dev-02"] != "P-12" || got.Groups["plant"]["dev-03"] != "" {
		t.Fatalf("%+v", got)
	}
	for _, in := range []string{"dev-01 plant\n", "dev-01 plant=\n", "dev-01 pl@nt=P\n"} {
		if _, err := Parse(strings.NewReader(in)); err == nil {
			t.Errorf("accepted %q", in)
		}
	}
}
