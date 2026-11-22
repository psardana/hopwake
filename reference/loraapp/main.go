// Command loraapp stands in for the application behind a LoRaWAN network:
// it reads the uplinks ChirpStack's MQTT integration publishes, decoded,
// keeps each sensor's latest reading (reference/latest) and marks it stored
// with the Hopwake hook (hook:store.stored) by the sensor's DevEUI and frame
// counter.
//
// Fault: DROP_DEVICES (sensor names), from FAULT_AFTER, are dropped.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"github.com/psardana/hopwake/pkg/hook"
	"github.com/psardana/hopwake/reference/latest"
)

type uplink struct {
	DeviceInfo struct {
		DevEUI     string `json:"devEui"`
		DeviceName string `json:"deviceName"`
	} `json:"deviceInfo"`
	FCnt   uint64          `json:"fCnt"`
	Time   time.Time       `json:"time"`
	Object json.RawMessage `json:"object"`
}

func main() {
	broker := flag.String("broker", env("APP_BROKER", "tcp://mosquitto:1883"), "MQTT broker of the integration")
	topic := flag.String("topic", "application/+/device/+/event/up", "the integration's uplink topic")
	dsn := flag.String("db", env("STORE_DB", "postgres://localhost:5432/readings"), "Postgres for the latest readings")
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
	db, err := latest.Open(ctx, *dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	var hk *hook.Hook
	if os.Getenv("HOPWAKE_OTLP_ENDPOINT") != "" {
		if hk, err = hook.New(ctx, hook.Config{Hop: "hook:store.stored", Service: "app"}); err != nil {
			log.Fatal(err)
		}
		defer hk.Close(context.Background())
	}
	var stored atomic.Int64 // the MQTT client calls back on its own goroutine
	opts := mqtt.NewClientOptions().AddBroker(*broker).SetClientID("lora-app").SetAutoReconnect(true).SetConnectRetry(true).
		SetOnConnectHandler(func(c mqtt.Client) {
			c.Subscribe(*topic, 1, func(_ mqtt.Client, m mqtt.Message) {
				var u uplink
				if json.Unmarshal(m.Payload(), &u) != nil || u.DeviceInfo.DevEUI == "" || len(u.Object) == 0 {
					return
				}
				if drop[u.DeviceInfo.DeviceName] && time.Now().After(faultAt) {
					return
				}
				if err := db.Put(ctx, latest.Reading{Device: u.DeviceInfo.DevEUI, Seq: u.FCnt, Time: u.Time, Data: u.Object}); err != nil {
					log.Printf("db: %v", err)
					return
				}
				stored.Add(1)
				if hk != nil {
					_ = hk.Mark(ctx, hook.Store, u.DeviceInfo.DevEUI, u.FCnt, hook.WithPayload(u.Object))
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

func envDuration(k string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return d
	}
	return def
}
