package journey

import (
	"strings"
	"testing"
)

const deviceRules = `
tenant: fleet
time_precision: 1s
sources:
  - name: device marks
    kind: device
    match: device.sent
    topic: fleet/+/from/hopwake
    device_from_topic: fleet/{device}/from/hopwake
  - name: readings
    kind: mqtt
    match: fleet/+/up/#
    device_from_topic: fleet/{device}/up
    seq_field: seq
  - name: stored
    kind: hook
    match: latest.stored
  - name: served
    kind: hook
    match: api.served
route:
  - hop: device:device.sent
    optional: true
  - hop: mqtt:fleet/+/up/#
    via: device link
  - hop: hook:latest.stored
  - hop: hook:api.served
    optional: true
`

func TestDeviceSourcesAndLeadingOptionalHops(t *testing.T) {
	c, err := ParseConfig([]byte(deviceRules))
	if err != nil {
		t.Fatal(err)
	}
	srcs, dev := c.DeviceSources("fleet/SN00000042/from/hopwake")
	if len(srcs) != 1 || dev != "SN00000042" || srcs[0].HopName() != "device:device.sent" {
		t.Fatalf("got %v %q", srcs, dev)
	}
	if srcs, _ := c.DeviceSources("fleet/SN00000042/up"); len(srcs) != 0 {
		t.Fatal("a reading topic is not a mark topic")
	}
	rt := c.AllRoutes()[0]
	none := rt.JudgedHops(func(string) bool { return false })
	if strings.Join(none, " ") != "mqtt:fleet/+/up/# hook:latest.stored" {
		t.Fatalf("a device without marks: %v", none)
	}
	marks := rt.JudgedHops(func(h string) bool { return h == "device:device.sent" })
	if strings.Join(marks, " ") != "device:device.sent mqtt:fleet/+/up/# hook:latest.stored" {
		t.Fatalf("a device with marks: %v", marks)
	}
}

func TestRouteNeedsARequiredHopBetweenOptionalOnes(t *testing.T) {
	for _, route := range []string{
		"route:\n  - hop: device:device.sent\n    optional: true\n",
		"route:\n  - hop: device:device.sent\n  - hop: hook:latest.stored\n    optional: true\n  - hop: hook:api.served\n",
	} {
		head := deviceRules[:strings.Index(deviceRules, "route:")]
		if _, err := ParseConfig([]byte(head + route)); err == nil {
			t.Fatalf("accepted %q", route)
		}
	}
}

func TestDeviceSourceChecks(t *testing.T) {
	bad := `
tenant: t
sources:
  - name: marks
    kind: device
    match: device.sent
    topic: fleet/+/from/hopwake
    device_from_topic: other/{device}
route: [device:device.sent]
`
	if _, err := ParseConfig([]byte(bad)); err == nil || !strings.Contains(err.Error(), "does not fit") {
		t.Fatalf("got %v", err)
	}
}
