// Command lorasim plays the LoRaWAN scenario's sensors and gateways. Each
// sensor sends a reading every few seconds as a real LoRaWAN uplink: its
// payload encrypted with the application session key and the frame signed
// with the network session key (ABP, LoRaWAN 1.0.3). Each gateway that hears
// it forwards the frame to a ChirpStack gateway bridge over the Semtech UDP
// packet forwarder protocol, so the network server gets one uplink per
// gateway in reach.
//
// Faults, from FAULT_AFTER: WRONG_KEY_DEVICES sign with a key the network
// does not have (the network server drops their frames); SILENT_DEVICES move
// out of every gateway's reach.
package main

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
	"log"
	"math"
	"math/rand"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/brocaar/lorawan"

	"github.com/psardana/hopwake/reference/lorakeys"
)

func main() {
	bridge := flag.String("bridge", env("SIM_BRIDGE", "gateway-bridge:1700"), "gateway bridge UDP address")
	devices := flag.Int("devices", 10, "how many sensors")
	every := flag.Duration("every", 5*time.Second, "how often each sensor sends")
	flag.Parse()
	faultAt := time.Now().Add(envDuration("FAULT_AFTER", 120*time.Second))
	wrongKey, silent := set(os.Getenv("WRONG_KEY_DEVICES")), set(os.Getenv("SILENT_DEVICES"))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	conns := map[string]net.Conn{}
	for _, g := range lorakeys.Gateways {
		for {
			c, err := net.Dial("udp", *bridge)
			if err == nil {
				conns[g] = c
				break
			}
			log.Printf("bridge: %v", err)
			time.Sleep(2 * time.Second)
		}
	}
	log.Printf("%d sensors, %d gateways, sending every %s", *devices, len(conns), *every)
	for n := 1; n <= *devices; n++ {
		go func(d lorakeys.Device) {
			// Sensors start apart, so the gateways are not all busy at once.
			time.Sleep(time.Duration(d.N) * *every / time.Duration(*devices))
			t := time.NewTicker(*every)
			defer t.Stop()
			var fcnt uint32
			for {
				late := time.Now().After(faultAt)
				if !(late && silent[d.Name()]) {
					phy, err := uplink(d, fcnt, late && wrongKey[d.Name()])
					if err != nil {
						log.Printf("%s: %v", d.Name(), err)
					}
					for i, g := range lorakeys.GatewaysHearing(d.N) {
						forward(conns[g], g, phy, -50-10*i-rand.Intn(15), 9.5-2*float64(i))
					}
				}
				fcnt++
				select {
				case <-ctx.Done():
					return
				case <-t.C:
				}
			}
		}(lorakeys.Dev(n))
	}
	<-ctx.Done()
}

// uplink builds one unconfirmed data uplink: temperature in hundredths of a
// degree, humidity in percent and battery in percent, on FPort 1.
func uplink(d lorakeys.Device, fcnt uint32, wrongKey bool) ([]byte, error) {
	var addr lorawan.DevAddr
	var nwk, app lorawan.AES128Key
	_ = addr.UnmarshalText([]byte(d.DevAddr))
	_ = nwk.UnmarshalText([]byte(d.NwkSKey))
	_ = app.UnmarshalText([]byte(d.AppSKey))
	if wrongKey {
		nwk[0] ^= 0xff
	}
	t := 21 + 3*math.Sin(float64(fcnt)/10+float64(d.N))
	data := make([]byte, 4)
	binary.BigEndian.PutUint16(data, uint16(int16(t*100)))
	data[2] = byte(45 + d.N%20)
	data[3] = byte(100 - min(int(fcnt/50), 60))
	port := uint8(1)
	phy := lorawan.PHYPayload{
		MHDR: lorawan.MHDR{MType: lorawan.UnconfirmedDataUp, Major: lorawan.LoRaWANR1},
		MACPayload: &lorawan.MACPayload{
			FHDR:       lorawan.FHDR{DevAddr: addr, FCnt: fcnt},
			FPort:      &port,
			FRMPayload: []lorawan.Payload{&lorawan.DataPayload{Bytes: data}},
		},
	}
	if err := phy.EncryptFRMPayload(app); err != nil {
		return nil, err
	}
	if err := phy.SetUplinkDataMIC(lorawan.LoRaWAN1_0, 0, 0, 0, nwk, nwk); err != nil {
		return nil, err
	}
	return phy.MarshalBinary()
}

// forward sends a frame as a Semtech UDP PUSH_DATA from one gateway.
func forward(c net.Conn, gateway string, phy []byte, rssi int, snr float64) {
	if c == nil || phy == nil {
		return
	}
	eui, _ := hex.DecodeString(gateway)
	rx, _ := json.Marshal(map[string]any{"rxpk": []map[string]any{{
		"time": time.Now().UTC().Format(time.RFC3339Nano), "tmst": uint32(time.Now().UnixMicro()), "chan": 0, "rfch": 0,
		"freq": 868.1, "stat": 1, "modu": "LORA", "datr": "SF7BW125", "codr": "4/5", "rssi": rssi, "lsnr": snr,
		"size": len(phy), "data": base64.StdEncoding.EncodeToString(phy),
	}}})
	pkt := append([]byte{2, byte(rand.Intn(256)), byte(rand.Intn(256)), 0x00}, eui...)
	if _, err := c.Write(append(pkt, rx...)); err != nil {
		log.Printf("%s: %v", gateway, err)
	}
}

func set(csv string) map[string]bool {
	m := map[string]bool{}
	for _, s := range strings.Split(csv, ",") {
		if s = strings.TrimSpace(s); s != "" {
			m[s] = true
		}
	}
	return m
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envDuration(k string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return d
	}
	return def
}
