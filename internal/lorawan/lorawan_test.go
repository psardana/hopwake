package lorawan

import (
	"encoding/base64"
	"errors"
	"testing"
)

func TestReadsTheHeaderOfAGatewaysUplink(t *testing.T) {
	// Unconfirmed data up from DevAddr 26011bda, FCnt 0x0102, no FOpts, FPort 1,
	// two encrypted payload bytes, a MIC.
	phy := []byte{0x40, 0xda, 0x1b, 0x01, 0x26, 0x00, 0x02, 0x01, 0x01, 0xaa, 0xbb, 0x01, 0x02, 0x03, 0x04}
	ev := []byte(`{"phyPayload":"` + base64.StdEncoding.EncodeToString(phy) + `","txInfo":{"frequency":868100000},"rxInfo":{"gatewayId":"0016c001ff10a235","rssi":-57,"snr":9.5}}`)
	u, err := Read(ev)
	if err != nil {
		t.Fatal(err)
	}
	if u.DevAddr != "26011bda" || u.FCnt != 258 || u.FPort == nil || *u.FPort != 1 || u.MType != "UnconfirmedDataUp" || u.GatewayID != "0016c001ff10a235" || *u.RSSI != -57 || u.Frequency != 868100000 {
		t.Fatalf("%+v", u)
	}
	// FOpts move the port.
	phy = []byte{0x80, 0xda, 0x1b, 0x01, 0x26, 0x02, 0x05, 0x00, 0x09, 0x09, 0x07, 0xaa, 0x01, 0x02, 0x03, 0x04}
	u, err = Parse(phy)
	if err != nil || u.FCnt != 5 || *u.FPort != 7 || u.MType != "ConfirmedDataUp" {
		t.Fatalf("with FOpts: %+v %v", u, err)
	}
	if _, err := Parse(append([]byte{0x00}, phy[1:]...)); !errors.Is(err, ErrNotData) {
		t.Errorf("a join request read as data: %v", err)
	}
	if _, err := Parse(phy[:5]); err == nil {
		t.Error("a short frame read")
	}
}
