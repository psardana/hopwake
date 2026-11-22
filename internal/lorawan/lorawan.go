// Package lorawan reads the uplinks a LoRaWAN gateway forwards: the JSON a
// ChirpStack gateway bridge publishes for each frame it received, with the
// radio frame itself (PHYPayload) as base64. The frame's payload is
// encrypted with keys only the network and application hold, but its header
// is not: the device's network address (DevAddr) and its frame counter
// (FCnt) are enough to number the reading, as every later hop does.
package lorawan

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
)

// Uplink is what a gateway's frame says of one reading.
type Uplink struct {
	DevAddr   string   `json:"devAddr"` // hex, most significant byte first, as networks print it
	FCnt      uint32   `json:"fCnt"`    // the frame counter's 16 bits on the air
	FPort     *uint8   `json:"fPort,omitempty"`
	MType     string   `json:"mType"`
	GatewayID string   `json:"gatewayId,omitempty"`
	RSSI      *int     `json:"rssi,omitempty"`
	SNR       *float64 `json:"snr,omitempty"`
	Frequency uint64   `json:"frequency,omitempty"`
}

// ErrNotData: the frame is no data uplink (a join request, a downlink).
var ErrNotData = errors.New("lorawan: not a data uplink")

type frame struct {
	PhyPayload string `json:"phyPayload"`
	TxInfo     struct {
		Frequency uint64 `json:"frequency"`
	} `json:"txInfo"`
	RxInfo struct {
		GatewayID string   `json:"gatewayId"`
		RSSI      *int     `json:"rssi"`
		SNR       *float64 `json:"snr"`
	} `json:"rxInfo"`
}

// Read reads a gateway bridge's JSON uplink event.
func Read(event []byte) (Uplink, error) {
	var f frame
	if err := json.Unmarshal(event, &f); err != nil {
		return Uplink{}, fmt.Errorf("lorawan: %w", err)
	}
	phy, err := base64.StdEncoding.DecodeString(f.PhyPayload)
	if err != nil {
		return Uplink{}, fmt.Errorf("lorawan: phyPayload: %w", err)
	}
	u, err := Parse(phy)
	if err != nil {
		return u, err
	}
	u.GatewayID, u.RSSI, u.SNR, u.Frequency = f.RxInfo.GatewayID, f.RxInfo.RSSI, f.RxInfo.SNR, f.TxInfo.Frequency
	return u, nil
}

// Parse reads a data uplink's header from its PHYPayload:
// MHDR | DevAddr(4, little-endian) | FCtrl | FCnt(2, little-endian) | FOpts | FPort | FRMPayload | MIC(4).
func Parse(phy []byte) (Uplink, error) {
	if len(phy) < 12 {
		return Uplink{}, fmt.Errorf("lorawan: frame of %d bytes is too short", len(phy))
	}
	var u Uplink
	switch phy[0] >> 5 {
	case 2:
		u.MType = "UnconfirmedDataUp"
	case 4:
		u.MType = "ConfirmedDataUp"
	default:
		return Uplink{}, ErrNotData
	}
	addr := []byte{phy[4], phy[3], phy[2], phy[1]}
	u.DevAddr = hex.EncodeToString(addr)
	fOptsLen := int(phy[5] & 0x0f)
	u.FCnt = uint32(binary.LittleEndian.Uint16(phy[6:8]))
	if p := 8 + fOptsLen; len(phy) > p+4 {
		port := phy[p]
		u.FPort = &port
	}
	return u, nil
}
