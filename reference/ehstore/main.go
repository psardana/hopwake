// Command ehstore stands in for an Azure Function with an Event Hubs trigger:
// it reads an event hub in its own consumer group over the Kafka endpoint,
// "stores" each reading, and marks it stored with the Hopwake hook (hop
// hook:store.stored), keyed by the device and sequence number in the reading.
//
// Faults, from FAULT_AFTER on: DROP_DEVICES lists devices whose readings the
// function drops without storing them.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kversion"
	"github.com/twmb/franz-go/pkg/sasl/plain"

	"github.com/psardana/hopwake/pkg/hook"
	"github.com/psardana/hopwake/reference/latest"
)

type reading struct {
	DeviceID string `json:"device_id"`
	Seq      uint64 `json:"seq"`
}

func main() {
	brokers := flag.String("kafka", "eventhubs:9092", "Event Hubs Kafka endpoint")
	hub := flag.String("hub", "telemetry", "event hub to read")
	group := flag.String("group", "store", "consumer group")
	tenant := flag.String("tenant", "azure", "Hopwake tenant")
	maxVersion := flag.String("kafka-max-version", "", `highest Kafka version to speak; a real namespace wants "2.4"`)
	dsn := flag.String("db", os.Getenv("STORE_DB"), "Postgres for the latest readings the readings API serves; none: keep nothing")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	faultAt := time.Now().Add(envDuration("FAULT_AFTER", 120*time.Second))
	drop := map[string]bool{}
	for _, d := range strings.Split(os.Getenv("DROP_DEVICES"), ",") {
		if d = strings.TrimSpace(d); d != "" {
			drop[d] = true
		}
	}

	hk, err := hook.New(ctx, hook.Config{Tenant: *tenant, Hop: "hook:store.stored", Service: "store"})
	if err != nil {
		log.Fatal(err)
	}
	var db *latest.Store
	if *dsn != "" {
		if db, err = latest.Open(ctx, *dsn); err != nil {
			log.Fatal(err)
		}
		defer db.Close()
	}
	defer func() { _ = hk.Close(context.Background()) }()

	opts := []kgo.Opt{kgo.SeedBrokers(strings.Split(*brokers, ",")...), kgo.ConsumeTopics(*hub), kgo.ConsumerGroup(*group)}
	if cs := os.Getenv("EVENTHUBS_CONNECTION_STRING"); cs != "" {
		opts = append(opts, kgo.SASL(plain.Auth{User: "$ConnectionString", Pass: cs}.AsMechanism()))
		// A real namespace (port 9093) takes TLS only; the emulator takes none.
		if !strings.Contains(cs, "UseDevelopmentEmulator=true") {
			opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
		}
	}
	if *maxVersion != "" {
		opts = append(opts, kgo.MaxVersions(kversion.FromString(*maxVersion)))
	}
	kc, err := kgo.NewClient(opts...)
	if err != nil {
		log.Fatal(err)
	}
	defer kc.Close()
	log.Printf("reading event hub %s in group %s", *hub, *group)

	var stored, dropped atomic.Uint64
	go func() {
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				log.Printf("stored %d, dropped by the fault %d", stored.Load(), dropped.Load())
			}
		}
	}()
	for ctx.Err() == nil {
		fetches := kc.PollFetches(ctx)
		fetches.EachError(func(t string, p int32, err error) {
			if ctx.Err() == nil {
				log.Printf("%s/%d: %v", t, p, err)
			}
		})
		fetches.EachRecord(func(r *kgo.Record) {
			var rd reading
			if json.Unmarshal(r.Value, &rd) != nil || rd.DeviceID == "" {
				return
			}
			if drop[rd.DeviceID] && time.Now().After(faultAt) {
				dropped.Add(1)
				return
			}
			stored.Add(1)
			// The record as the function handled it, sent only for a watched device.
			_ = hk.Mark(ctx, hook.Store, rd.DeviceID, rd.Seq, hook.WithPayload(r.Value))
			if db != nil {
				// Kept as the device's latest reading, which the readings API serves.
				if err := db.Put(ctx, latest.Reading{Device: rd.DeviceID, Seq: rd.Seq, Time: time.Now().UTC(), Data: r.Value}); err != nil {
					log.Printf("db: %v", err)
				}
			}
		})
	}
}

func envDuration(name string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(name)); err == nil {
		return d
	}
	return def
}
