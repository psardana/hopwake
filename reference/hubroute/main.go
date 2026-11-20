// Command hubroute stands in for Azure IoT Hub's message routing to an Event
// Hubs endpoint. Devices publish to IoT Hub's MQTT topic
// devices/{deviceId}/messages/events/; IoT Hub routes each message to an event
// hub with the system properties it adds, which a Kafka consumer of the event
// hub sees as AMQP-encoded headers: iothub-connection-device-id, iothub-enqueuedtime and
// iothub-message-source. IoT Hub has no local emulator, so this keeps its
// routing behaviour for a local pipeline; the event hub is the Event Hubs
// emulator, written to over its Kafka endpoint.
//
// Faults, from FAULT_AFTER on: DROP_DEVICES lists devices whose messages the
// route no longer delivers, as when a routing query stops matching them.
package main

import (
	"context"
	"encoding/binary"
	"flag"
	"hash/fnv"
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
	partitions := flag.Int("partitions", 2, "partitions of the event hub (reference/azure/eventhubs.json)")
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
		kgo.DisableIdempotentWrite(), kgo.ProducerBatchCompression(kgo.NoCompression()),
		// IoT Hub picks the partition from the device ID but leaves the Kafka key empty.
		kgo.RecordPartitioner(kgo.ManualPartitioner())}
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
	// One client ID per event hub, so two routes can run side by side.
	mopts := mqtt.NewClientOptions().AddBroker(*broker).SetClientID("iothub-route-" + *hub).SetAutoReconnect(true).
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
				// As real routing delivers them: no record key, and the system
				// properties AMQP-encoded, as Event Hubs passes them to Kafka readers.
				rec := &kgo.Record{Value: m.Payload(), Partition: partition(device, *partitions), Headers: []kgo.RecordHeader{
					{Key: "iothub-connection-device-id", Value: amqpString(device)},
					{Key: "iothub-enqueuedtime", Value: amqpTimestamp(time.Now())},
					{Key: "iothub-message-source", Value: amqpString("Telemetry")},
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

// amqpString encodes s as an AMQP 1.0 str8-utf8 value (s up to 255 bytes).
func amqpString(s string) []byte { return append([]byte{0xa1, byte(len(s))}, s...) }

// amqpTimestamp encodes t as an AMQP 1.0 timestamp: milliseconds since the epoch.
func amqpTimestamp(t time.Time) []byte {
	return binary.BigEndian.AppendUint64([]byte{0x83}, uint64(t.UnixMilli()))
}

// partition spreads devices over the event hub's partitions, each device on one.
func partition(device string, n int) int32 {
	h := fnv.New32a()
	h.Write([]byte(device))
	return int32(h.Sum32() % uint32(n))
}
