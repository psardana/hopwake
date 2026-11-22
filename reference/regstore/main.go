// Command regstore stands in for a service that reads registry-framed
// readings, keeps them and passes them on: it decodes each record with the
// schema registry, writes it on as JSON (power in kW, energy in kWh) with its
// message type as a header, and sends readings it refuses to a dead-letter
// topic with the reason.
//
// Faults, set by environment, from FAULT_AFTER on:
//   - REJECT_DEVICES: refused as out of range, to readings.rejected.
//   - DROP_DEVICES: lost without a trace.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/psardana/hopwake/internal/schemareg"
	"github.com/psardana/hopwake/reference/latest"
)

func main() {
	brokers := flag.String("kafka", env("REGSTORE_KAFKA", "localhost:9092"), "Kafka bootstrap servers")
	registry := flag.String("registry", env("REGSTORE_REGISTRY", "http://localhost:8081"), "schema registry URL")
	dsn := flag.String("db", env("STORE_DB", ""), "Postgres for the latest readings the readings API serves; none: keep nothing")
	flag.Parse()
	after, _ := time.ParseDuration(env("FAULT_AFTER", "0s"))
	reject, drop := strings.Split(os.Getenv("REJECT_DEVICES"), ","), strings.Split(os.Getenv("DROP_DEVICES"), ",")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	kc, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ConsumeTopics("readings.avro", "readings.proto"), kgo.ConsumerGroup("regstore"), kgo.ProducerLinger(5*time.Millisecond))
	if err != nil {
		log.Fatal(err)
	}
	defer kc.Close()
	reg := schemareg.New(*registry, "", "")
	var db *latest.Store
	if *dsn != "" {
		if db, err = latest.Open(ctx, *dsn); err != nil {
			log.Fatal(err)
		}
		defer db.Close()
	}
	start := time.Now()
	var stored, refused, failed int
	report := time.NewTicker(10 * time.Second)
	defer report.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-report.C:
			log.Printf("%d stored, %d refused, %d undecodable", stored, refused, failed)
		default:
		}
		fetches := kc.PollFetches(ctx)
		fetches.EachRecord(func(rec *kgo.Record) {
			res, err := reg.Decode(ctx, rec.Value)
			if err != nil {
				failed++
				return
			}
			var r map[string]any
			if json.Unmarshal(res.JSON, &r) != nil {
				failed++
				return
			}
			dev, _ := r["device"].(string)
			late := time.Since(start) >= after
			switch {
			case late && slices.Contains(drop, dev):
				return
			case late && slices.Contains(reject, dev):
				refused++
				kc.Produce(ctx, &kgo.Record{Topic: "readings.rejected", Key: rec.Key, Value: rec.Value,
					Headers: []kgo.RecordHeader{{Key: "reason", Value: []byte("power out of range")}}}, nil)
				return
			}
			out := map[string]any{"device": dev, "time": r["time"]}
			if p, ok := r["power_w"].(float64); ok {
				out["power_kw"] = p / 1000
			}
			if e, ok := r["energy_wh"].(float64); ok {
				out["energy_kwh"] = e / 1000
			}
			b, _ := json.Marshal(out)
			stored++
			kc.Produce(ctx, &kgo.Record{Topic: "readings.stored", Key: rec.Key, Value: b,
				Headers: []kgo.RecordHeader{{Key: "MessageType", Value: []byte(res.Type)}}}, nil)
			if db != nil {
				ts, _ := r["time"].(string)
				at, err := time.Parse(time.RFC3339Nano, ts)
				if err == nil {
					if err := db.Put(ctx, latest.Reading{Device: dev, Type: res.Type, Time: at, Data: b}); err != nil {
						log.Printf("db: %v", err)
					}
				}
			}
		})
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
