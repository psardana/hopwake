// Command sparkhost is a Sparkplug B host application: it subscribes to a
// group's namespace, keeps the births it sees to name the metrics of data
// messages, and writes each device data message (DDATA) to Kafka as JSON:
//
//	{"device": "plant/edge-1/pump-2", "time": "2026-11-19T10:00:00.123Z", "flow_lpm": 41.2, ...}
//
// A data message whose aliases it cannot name is not written; the host asks
// the edge node for its births again (Rebirth), at most every 30 seconds.
//
// Faults, from FAULT_AFTER on: DROP_DEVICES lists devices (group/edge/device)
// whose data the host stops writing.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/psardana/hopwake/internal/sparkplug"
)

func main() {
	broker := flag.String("broker", "tcp://mosquitto:1883", "MQTT broker")
	group := flag.String("group", "plant", "Sparkplug group ID")
	brokers := flag.String("kafka", "kafka:29092", "Kafka bootstrap servers")
	topic := flag.String("topic", "plant.metrics", "Kafka topic for device data")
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

	kc, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...), kgo.DefaultProduceTopic(*topic), kgo.AllowAutoTopicCreation())
	if err != nil {
		log.Fatal(err)
	}
	defer kc.Close()

	reader := sparkplug.NewReader()
	asked := &rebirths{last: map[string]time.Time{}}
	var written, unnamed, dropped atomic.Uint64
	filter := sparkplug.Namespace + "/" + *group + "/#"
	opts := mqtt.NewClientOptions().AddBroker(*broker).SetClientID("sparkhost").SetAutoReconnect(true).
		SetOnConnectHandler(func(c mqtt.Client) {
			c.Subscribe(filter, 0, func(_ mqtt.Client, m mqtt.Message) {
				tp, ok := sparkplug.ParseTopic(m.Topic())
				if !ok {
					return
				}
				msg, err := reader.Decode(tp, m.Payload())
				if tp.Type != "DDATA" {
					return
				}
				if err != nil || msg.Unnamed {
					// Without the births the metrics cannot be named: ask the
					// edge node to be born again, as Sparkplug hosts do.
					unnamed.Add(1)
					if asked.ask(tp.Group + "/" + tp.Edge) {
						c.Publish(sparkplug.RebirthTopic(tp.Group, tp.Edge), 0, false, sparkplug.RebirthRequest(uint64(time.Now().UnixMilli())))
					}
					return
				}
				if drop[tp.ID()] && time.Now().After(faultAt) {
					dropped.Add(1)
					return
				}
				doc := map[string]any{"device": tp.ID(), "time": time.UnixMilli(int64(msg.Timestamp)).UTC().Format(time.RFC3339Nano)}
				for k, v := range msg.Metrics {
					doc[k] = v
				}
				b, _ := json.Marshal(doc)
				kc.Produce(ctx, &kgo.Record{Key: []byte(tp.ID()), Value: b}, func(_ *kgo.Record, err error) {
					if err == nil {
						written.Add(1)
					}
				})
			})
			log.Printf("host: %s -> kafka %s", filter, *topic)
		})
	client := mqtt.NewClient(opts)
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
			log.Printf("written %d, unnamed (no birth) %d, dropped by the fault %d", written.Load(), unnamed.Load(), dropped.Load())
		}
	}
}

func envDuration(name string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(name)); err == nil {
		return d
	}
	return def
}

// rebirths asks each edge node for its births at most every 30 seconds.
type rebirths struct {
	mu   sync.Mutex
	last map[string]time.Time
}

func (r *rebirths) ask(node string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if time.Since(r.last[node]) < 30*time.Second {
		return false
	}
	r.last[node] = time.Now()
	return true
}
