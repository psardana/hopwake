// Command sitestore stands in for the central store behind edge gateways: it
// reads what the gateways forward to the central broker (sites/+/up), keeps
// each sensor's latest reading (reference/latest) and marks it stored with
// the Hopwake hook (hook:store.stored) by the sensor and its sequence number.
// A reading a gateway kept and sent late is stored like any other; gateways
// send what they kept before anything newer.
//
// The HTTP and CoAP pipeline (reference/http-coap) runs it too, on what its
// ingest service forwards (STORE_TOPIC readings/+), where the device is named
// "device" rather than "sensor".
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"github.com/psardana/hopwake/pkg/hook"
	"github.com/psardana/hopwake/reference/latest"
)

type reading struct {
	Sensor string    `json:"sensor"`
	Device string    `json:"device"`
	Seq    uint64    `json:"seq"`
	Time   time.Time `json:"time"`
}

func main() {
	broker := flag.String("broker", env("STORE_BROKER", "tcp://mosquitto:1883"), "the central MQTT broker")
	topic := flag.String("topic", env("STORE_TOPIC", "sites/+/up"), "what the gateways forward")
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
	var stored atomic.Int64 // the MQTT client calls back on its own goroutine
	opts := mqtt.NewClientOptions().AddBroker(*broker).SetClientID("site-store").SetAutoReconnect(true).SetConnectRetry(true).
		SetOnConnectHandler(func(c mqtt.Client) {
			c.Subscribe(*topic, 1, func(_ mqtt.Client, m mqtt.Message) {
				var r reading
				if json.Unmarshal(m.Payload(), &r) != nil {
					return
				}
				if r.Sensor == "" {
					r.Sensor = r.Device
				}
				if r.Sensor == "" {
					return
				}
				if err := db.Put(ctx, latest.Reading{Device: r.Sensor, Seq: r.Seq, Time: r.Time, Data: m.Payload()}); err != nil {
					log.Printf("db: %v", err)
					return
				}
				stored.Add(1)
				if hk != nil {
					_ = hk.Mark(ctx, hook.Store, r.Sensor, r.Seq, hook.WithPayload(m.Payload()))
				}
			})
		})
	c := mqtt.NewClient(opts)
	c.Connect()
	log.Printf("reading %s on %s", *topic, *broker)
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			c.Disconnect(250)
			return
		case <-t.C:
			log.Printf("stored %d", stored.Load())
		}
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
