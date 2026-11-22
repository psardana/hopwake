// Command kafkastore stands in for a store service behind a Kafka topic of
// JSON readings: it keeps each device's latest reading (reference/latest) and
// marks it stored with the Hopwake hook (hook:store.stored) by message type
// and time, as the rules file reads the topic (device_field, time_field,
// as_type). The Sparkplug B scenario stores its host's device data with it.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/psardana/hopwake/pkg/hook"
	"github.com/psardana/hopwake/reference/latest"
)

func main() {
	brokers := flag.String("kafka", env("STORE_KAFKA", "kafka:29092"), "Kafka bootstrap servers")
	topic := flag.String("topic", env("STORE_TOPIC", "plant.metrics"), "topic of JSON readings")
	deviceField := flag.String("device-field", "device", "the reading's device field")
	timeField := flag.String("time-field", "time", "the reading's time field, RFC 3339")
	msgType := flag.String("type", env("STORE_TYPE", "sparkplug.DDATA"), "the readings' message type, as the rules file names it")
	dsn := flag.String("db", env("STORE_DB", "postgres://localhost:5432/readings"), "Postgres for the latest readings")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := latest.Open(ctx, *dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	var hk *hook.Hook
	if os.Getenv("HOPWAKE_OTLP_ENDPOINT") != "" {
		if hk, err = hook.New(ctx, hook.Config{Hop: "hook:store.stored", Service: "store"}); err != nil {
			log.Fatal(err)
		}
		defer hk.Close(context.Background())
	}
	kc, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...), kgo.ConsumeTopics(*topic), kgo.ConsumerGroup("store"))
	if err != nil {
		log.Fatal(err)
	}
	defer kc.Close()
	log.Printf("storing %s", *topic)

	stored := 0
	last := time.Now()
	for ctx.Err() == nil {
		fetches := kc.PollFetches(ctx)
		fetches.EachRecord(func(rec *kgo.Record) {
			var doc map[string]any
			if json.Unmarshal(rec.Value, &doc) != nil {
				return
			}
			device, _ := doc[*deviceField].(string)
			ts, _ := doc[*timeField].(string)
			at, err := time.Parse(time.RFC3339Nano, ts)
			if device == "" || err != nil {
				return
			}
			if err := db.Put(ctx, latest.Reading{Device: device, Type: *msgType, Time: at, Data: rec.Value}); err != nil {
				log.Printf("db: %v", err)
				return
			}
			stored++
			if hk != nil {
				_ = hk.MarkTime(ctx, hook.Store, device, *msgType, at, hook.WithPayload(rec.Value))
			}
		})
		if time.Since(last) > 30*time.Second {
			log.Printf("stored %d", stored)
			last = time.Now()
		}
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
