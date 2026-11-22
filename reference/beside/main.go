// Command beside publishes the way a pipeline's own publishers do, and says
// how long each publish took and how it ended. scripts/check-beside.sh runs it
// with Hopwake's tap running and again with the tap stopped: the tap must not
// change either, not even how fast a failing publish fails.
//
//	beside -kind mqtt     -url tcp://mosquitto:1883            -target plant/probe/hopwake-probe/telemetry
//	beside -kind kafka    -url kafka:29092                     -target telemetry.raw
//	beside -kind rabbitmq -url amqp://app:app@rabbitmq:5672/   -target telemetry -key plant.probe.hopwake-probe
//	beside -kind nats     -url nats://app:app@nats:4222        -target telemetry.probe.hopwake-probe
//	beside -kind pubsub   -url hopwake-local                   -target telemetry   (PUBSUB_EMULATOR_HOST set)
//
// MQTT publishes at QoS 1 and waits for the PUBACK; Kafka waits for every
// in-sync replica; RabbitMQ waits for the publisher confirm; NATS publishes
// with JetStream, as a worker that wants the stream to confirm would, so a
// subject no stream takes fails, and how fast it fails is what is measured;
// Pub/Sub waits for the server's ID.
//
// Prints one JSON line: the kind, target, count, median and 99th percentile in
// milliseconds, and how many publishes ended with each error.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"time"

	"cloud.google.com/go/pubsub/v2"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

type result struct {
	Kind   string         `json:"kind"`
	Target string         `json:"target"`
	N      int            `json:"n"`
	P50    float64        `json:"p50_ms"`
	P99    float64        `json:"p99_ms"`
	Errors map[string]int `json:"errors"`
}

func main() {
	kind := flag.String("kind", "", "mqtt, kafka, rabbitmq, nats or pubsub")
	url := flag.String("url", "", "where to publish: broker URL, Kafka bootstrap, or the Pub/Sub project")
	target := flag.String("target", "", "topic, exchange or subject")
	key := flag.String("key", "", "RabbitMQ routing key")
	n := flag.Int("n", 200, "how many publishes")
	timeout := flag.Duration("timeout", 5*time.Second, "how long one publish may take")
	flag.Parse()
	ctx := context.Background()
	body := []byte(`{"device":"hopwake-probe","seq":0,"probe":true}`)

	publish, closeFn, err := publisher(ctx, *kind, *url, *target, *key, *timeout)
	if err != nil {
		log.Fatal(err)
	}
	defer closeFn()
	res := result{Kind: *kind, Target: *target, N: *n, Errors: map[string]int{}}
	var took []float64
	for i := range *n {
		start := time.Now()
		err := publish(ctx, body, i)
		took = append(took, float64(time.Since(start).Microseconds())/1000)
		if err != nil {
			res.Errors[shorten(err.Error())]++
		}
	}
	sort.Float64s(took)
	res.P50, res.P99 = took[len(took)/2], took[min(len(took)-1, len(took)*99/100)]
	_ = json.NewEncoder(os.Stdout).Encode(res)
}

func shorten(s string) string {
	if len(s) > 80 {
		return s[:80]
	}
	return s
}

func publisher(ctx context.Context, kind, url, target, key string, timeout time.Duration) (func(context.Context, []byte, int) error, func(), error) {
	switch kind {
	case "mqtt":
		c := mqtt.NewClient(mqtt.NewClientOptions().AddBroker(url).SetClientID(fmt.Sprintf("hopwake-probe-%d", os.Getpid())))
		if t := c.Connect(); !t.WaitTimeout(timeout) || t.Error() != nil {
			return nil, nil, fmt.Errorf("mqtt: %v", t.Error())
		}
		return func(_ context.Context, b []byte, _ int) error {
				t := c.Publish(target, 1, false, b)
				if !t.WaitTimeout(timeout) {
					return fmt.Errorf("no PUBACK within %s", timeout)
				}
				return t.Error()
			}, func() {
				c.Disconnect(250)
			}, nil
	case "kafka":
		cl, err := kgo.NewClient(kgo.SeedBrokers(url), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.ProducerLinger(0))
		if err != nil {
			return nil, nil, err
		}
		return func(ctx context.Context, b []byte, _ int) error {
			ctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			return cl.ProduceSync(ctx, &kgo.Record{Topic: target, Key: []byte("hopwake-probe"), Value: b}).FirstErr()
		}, cl.Close, nil
	case "rabbitmq":
		conn, err := amqp.Dial(url)
		if err != nil {
			return nil, nil, err
		}
		ch, err := conn.Channel()
		if err != nil {
			return nil, nil, err
		}
		if err := ch.Confirm(false); err != nil {
			return nil, nil, err
		}
		return func(ctx context.Context, b []byte, _ int) error {
			ctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			dc, err := ch.PublishWithDeferredConfirmWithContext(ctx, target, key, false, false, amqp.Publishing{ContentType: "application/json", Body: b})
			if err != nil {
				return err
			}
			ok, err := dc.WaitContext(ctx)
			if err == nil && !ok {
				err = fmt.Errorf("nacked")
			}
			return err
		}, func() { conn.Close() }, nil
	case "nats":
		nc, err := nats.Connect(url, nats.Name("hopwake-probe"))
		if err != nil {
			return nil, nil, err
		}
		js, err := jetstream.New(nc)
		if err != nil {
			return nil, nil, err
		}
		return func(ctx context.Context, b []byte, _ int) error {
			ctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			_, err := js.Publish(ctx, target, b)
			return err
		}, nc.Close, nil
	case "pubsub":
		c, err := pubsub.NewClient(ctx, url)
		if err != nil {
			return nil, nil, err
		}
		p := c.Publisher(target)
		p.PublishSettings.CountThreshold = 1
		p.PublishSettings.DelayThreshold = time.Millisecond
		return func(ctx context.Context, b []byte, _ int) error {
				ctx, cancel := context.WithTimeout(ctx, timeout)
				defer cancel()
				_, err := p.Publish(ctx, &pubsub.Message{Data: b, Attributes: map[string]string{"device": "hopwake-probe", "probe": "true"}}).Get(ctx)
				return err
			}, func() {
				p.Stop()
				c.Close()
			}, nil
	}
	return nil, nil, fmt.Errorf("unknown kind %q", kind)
}
