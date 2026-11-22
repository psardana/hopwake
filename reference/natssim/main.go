// Command natssim stands in for devices whose gateway publishes to NATS: each
// reading goes to the core subject telemetry.<site>.<device>, as JSON.
//
// Fault, from FAULT_AFTER (120 s) on: MOVED_DEVICES are moved to site s4, a
// site the pipeline's stream does not take yet, and WET_DEVICES report a
// humidity of 140 %, a broken sensor.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
)

func main() {
	url := flag.String("nats", env("SIM_NATS", "nats://app:app@nats:4222"), "NATS")
	devices := flag.Int("devices", 10, "how many devices")
	every := flag.Duration("every", 2*time.Second, "how often each device reads")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	faultAt := time.Now().Add(envDuration("FAULT_AFTER", 120*time.Second))
	moved, wet := set(os.Getenv("MOVED_DEVICES")), set(os.Getenv("WET_DEVICES"))
	nc, err := nats.Connect(*url, nats.Name("devices"), nats.MaxReconnects(-1), nats.RetryOnFailedConnect(true))
	if err != nil {
		log.Fatal(err)
	}
	defer nc.Close()
	log.Printf("%d devices publishing to telemetry.<site>.<device> every %s", *devices, *every)
	seq := make([]uint64, *devices)
	t := time.NewTicker(*every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			for i := range *devices {
				dev := fmt.Sprintf("dev-%02d", i+1)
				site := fmt.Sprintf("s%d", i%3+1)
				seq[i]++
				x := float64(seq[i]) / 30
				temp := math.Round((21+4*math.Sin(x+float64(i)))*100) / 100
				hum := math.Round(45 + 10*math.Cos(x+float64(i)))
				if now.After(faultAt) {
					if moved[dev] {
						site = "s4"
					}
					if wet[dev] {
						hum = 140
					}
				}
				b, _ := json.Marshal(map[string]any{"device": dev, "site": site, "seq": seq[i], "time": now.UTC().Format(time.RFC3339Nano),
					"temperature_c": temp, "humidity_percent": hum})
				if err := nc.Publish("telemetry."+site+"."+dev, b); err != nil && ctx.Err() == nil {
					log.Printf("publish: %v", err)
				}
			}
		}
	}
}

func set(list string) map[string]bool {
	out := map[string]bool{}
	for _, d := range strings.Split(list, ",") {
		if d = strings.TrimSpace(d); d != "" {
			out[d] = true
		}
	}
	return out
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
