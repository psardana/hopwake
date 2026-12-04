// Command hubroute stands in for Azure IoT Hub's message routing to an Event
// Hubs endpoint. Devices publish to IoT Hub's MQTT topic
// devices/{deviceId}/messages/events/; IoT Hub routes each message to an event
// hub with the system properties it adds, which a Kafka consumer of the event
// hub sees as headers: iothub-connection-device-id, iothub-enqueuedtime and
// iothub-message-source. IoT Hub has no local emulator, so this keeps its
// routing behaviour for a local pipeline; the event hub is the Event Hubs
// emulator, written to over its Kafka endpoint.
//
// Faults, from FAULT_AFTER on: DROP_DEVICES lists devices whose messages the
// route no longer delivers, as when a routing query stops matching them.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
)

func main() {
	broker := flag.String("broker", "tcp://mosquitto:1883", "MQTT broker standing in for IoT Hub's device side")
	brokers := flag.String("kafka", "eventhubs:9092", "Event Hubs Kafka endpoint")
	hub := flag.String("hub", "telemetry", "event hub to route to")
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

	// Event Hubs' Kafka endpoint takes neither idempotent writes nor compressed
	// batches (at least in the emulator).
	opts := []kgo.Opt{kgo.SeedBrokers(strings.Split(*brokers, ",")...), kgo.DefaultProduceTopic(*hub),
		kgo.DisableIdempotentWrite(), kgo.ProducerBatchCompression(kgo.NoCompression())}
	if cs := os.Getenv("EVENTHUBS_CONNECTION_STRING"); cs != "" {
		// Event Hubs takes the connection string as a SASL PLAIN password.
		opts = append(opts, kgo.SASL(plain.Auth{User: "$ConnectionString", Pass: cs}.AsMechanism()))
	}
	kc, err := kgo.NewClient(opts...)
	if err != nil {
		log.Fatal(err)
	}
	defer kc.Close()

	var routed, failed, dropped atomic.Uint64
	mopts := mqtt.NewClientOptions().AddBroker(*broker).SetClientID("iothub-route").SetAutoReconnect(true).
		SetOnConnectHandler(func(c mqtt.Client) {
			c.Subscribe("devices/+/messages/events/#", 1, func(_ mqtt.Client, m mqtt.Message) {
				parts := strings.Split(m.Topic(), "/")
				if len(parts) < 4 {
					return
				}
				device := parts[1]
				if drop[device] && time.Now().After(faultAt) {
					dropped.Add(1)
					return
				}
				rec := &kgo.Record{Key: []byte(device), Value: m.Payload(), Headers: []kgo.RecordHeader{
					{Key: "iothub-connection-device-id", Value: []byte(device)},
					{Key: "iothub-enqueuedtime", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
					{Key: "iothub-message-source", Value: []byte("Telemetry")},
				}}
				kc.Produce(ctx, rec, func(_ *kgo.Record, err error) {
					if err != nil {
						if failed.Add(1) == 1 {
							log.Printf("event hub: %v", err)
						}
						return
					}
					routed.Add(1)
				})
			})
			log.Printf("route: devices/+/messages/events/ -> event hub %s", *hub)
		})
	client := mqtt.NewClient(mopts)
	for t := client.Connect(); t.WaitTimeout(10*time.Second) && t.Error() != nil; t = client.Connect() {
		log.Printf("mqtt: %v", t.Error())
		time.Sleep(2 * time.Second)
	}
	tick := time.NewTicker(30 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			client.Disconnect(250)
			return
		case <-tick.C:
			log.Printf("routed %d, failed %d, dropped by the fault %d", routed.Load(), failed.Load(), dropped.Load())
		}
	}
}

func envDuration(name string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(name)); err == nil {
		return d
	}
	return def
}
