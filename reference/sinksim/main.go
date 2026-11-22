// Command sinksim stands in for the services that put readings on Kafka for
// sinks to take away: it writes each device's readings to one topic as JSON
// in Kafka Connect's envelope, a schema beside the payload, as the JSON
// converter expects with schemas enabled. Records are keyed by device.
//
// Faults, from FAULT_AFTER (120 s) on: MISSING_DEVICES leave their
// temperature out, which their declared schema says is required;
// ARCHIVE_DEVICES' records carry an "archived" header, which a routing
// transform in the JDBC sink takes as a reason to write them elsewhere.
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

	"github.com/twmb/franz-go/pkg/kgo"
)

var schema = json.RawMessage(`{"type":"struct","name":"reading","optional":false,"fields":[
{"field":"device","type":"string","optional":false},
{"field":"seq","type":"int64","optional":false},
{"field":"time","type":"string","optional":false},
{"field":"temperature_c","type":"double","optional":false},
{"field":"humidity_percent","type":"double","optional":false}]}`)

func main() {
	brokers := flag.String("kafka", env("SIM_KAFKA", "kafka:29092"), "Kafka bootstrap servers")
	topic := flag.String("topic", "readings", "the topic sinks read")
	devices := flag.Int("devices", 10, "how many devices")
	every := flag.Duration("every", 2*time.Second, "how often each device reads")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	faultAt := time.Now().Add(envDuration("FAULT_AFTER", 120*time.Second))
	missing := map[string]bool{}
	for _, d := range strings.Split(os.Getenv("MISSING_DEVICES"), ",") {
		if d = strings.TrimSpace(d); d != "" {
			missing[d] = true
		}
	}
	archive := map[string]bool{}
	for _, d := range strings.Split(os.Getenv("ARCHIVE_DEVICES"), ",") {
		if d = strings.TrimSpace(d); d != "" {
			archive[d] = true
		}
	}
	kc, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...), kgo.DefaultProduceTopic(*topic))
	if err != nil {
		log.Fatal(err)
	}
	defer kc.Close()
	log.Printf("%d devices writing to %s every %s", *devices, *topic, *every)
	seq := make([]int64, *devices)
	t := time.NewTicker(*every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			kc.Flush(context.Background())
			return
		case now := <-t.C:
			for i := range *devices {
				dev := fmt.Sprintf("dev-%02d", i+1)
				seq[i]++
				x := float64(seq[i]) / 30
				payload := map[string]any{"device": dev, "seq": seq[i], "time": now.UTC().Format(time.RFC3339Nano),
					"temperature_c":    math.Round((20+4*math.Sin(x+float64(i)))*100) / 100,
					"humidity_percent": math.Round(50 + 15*math.Cos(x+float64(i)))}
				if missing[dev] && now.After(faultAt) {
					delete(payload, "temperature_c")
				}
				b, _ := json.Marshal(map[string]any{"schema": schema, "payload": payload})
				rec := &kgo.Record{Key: []byte(dev), Value: b}
				if archive[dev] && now.After(faultAt) {
					rec.Headers = []kgo.RecordHeader{{Key: "archived", Value: []byte("true")}}
				}
				kc.Produce(ctx, rec, func(_ *kgo.Record, err error) {
					if err != nil && ctx.Err() == nil {
						log.Printf("produce: %v", err)
					}
				})
			}
		}
	}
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
