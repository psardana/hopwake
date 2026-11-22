// Package lorakeys names the LoRaWAN scenario's devices, gateways and
// session keys, so the simulator and the provisioner agree without sharing
// a file. The keys are made up from each device's number: test keys only.
package lorakeys

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// Device is one simulated sensor, activated by personalisation (ABP).
type Device struct {
	N       int
	DevEUI  string // 8 bytes, hex
	DevAddr string // 4 bytes, hex, most significant first
	NwkSKey string // 16 bytes, hex
	AppSKey string // 16 bytes, hex
}

// Gateways are the scenario's three gateways.
var Gateways = []string{"0016c001f0000001", "0016c001f0000002", "0016c001f0000003"}

// Dev returns device n, from 1.
func Dev(n int) Device {
	return Device{
		N:       n,
		DevEUI:  fmt.Sprintf("70b3d57ed0%06x", n),
		DevAddr: fmt.Sprintf("2600%04x", n),
		NwkSKey: key("network", n),
		AppSKey: key("application", n),
	}
}

// Name is the device's name in the network server and in Hopwake's fleet.
func (d Device) Name() string { return fmt.Sprintf("sensor-%02d", d.N) }

// GatewaysHearing is which gateways hear device n: some devices are in reach
// of three, some of two, the rest of one, so the network server sees the
// same uplink more than once.
func GatewaysHearing(n int) []string { return Gateways[:1+n%3] }

func key(what string, n int) string {
	h := sha256.Sum256([]byte(fmt.Sprintf("hopwake-lorawan-%s-%d", what, n)))
	return hex.EncodeToString(h[:16])
}
