// Command pubsubsim stands in for devices whose gateway publishes to Google
// Cloud Pub/Sub: each reading goes to the topic "telemetry", as JSON, with
// its device, site and device model in the message's attributes.
//
// Faults, from FAULT_AFTER (120 s) on: NEW_MODEL_DEVICES are replaced by a
// new model, HX-1; WET_DEVICES report a humidity of 140 %, a broken sensor;
// MOVED_DEVICES are moved to a new site, s4; TEXT_DEVICES get a firmware that
// sends their humidity as text, "n/a" when it has none.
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

	"cloud.google.com/go/pubsub/v2"
)

func main() {
	project := flag.String("project", env("PUBSUB_PROJECT", "hopwake-local"), "Google Cloud project")
	devices := flag.Int("devices", 10, "how many devices")
	every := flag.Duration("every", 2*time.Second, "how often each device reads")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	faultAt := time.Now().Add(envDuration("FAULT_AFTER", 120*time.Second))
	newModel, wet := set(os.Getenv("NEW_MODEL_DEVICES")), set(os.Getenv("WET_DEVICES"))
	moved, text := set(os.Getenv("MOVED_DEVICES")), set(os.Getenv("TEXT_DEVICES"))
	client, err := pubsub.NewClient(ctx, *project)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
	topic := client.Publisher("telemetry")
	defer topic.Stop()
	log.Printf("%d devices publishing to topic telemetry every %s", *devices, *every)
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
				var hum any = math.Round(45 + 10*math.Cos(x+float64(i)))
				model := "TH-2"
				if now.After(faultAt) {
					if newModel[dev] {
						model = "HX-1"
					}
					if wet[dev] {
						hum = 140
					}
					if moved[dev] {
						site = "s4"
					}
					if text[dev] {
						hum = "n/a"
					}
				}
				b, _ := json.Marshal(map[string]any{"device": dev, "site": site, "seq": seq[i], "time": now.UTC().Format(time.RFC3339Nano),
					"temperature_c": temp, "humidity_percent": hum})
				res := topic.Publish(ctx, &pubsub.Message{Data: b, Attributes: map[string]string{"device": dev, "site": site, "model": model}})
				go func() {
					if _, err := res.Get(ctx); err != nil && ctx.Err() == nil {
						log.Printf("publish: %v", err)
					}
				}()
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
