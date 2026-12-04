// Command iotrule stands in for an AWS IoT Core rule with a Kinesis action:
//
//	SELECT *, topic(3) AS thing FROM 'plant/+/+/telemetry'
//
// It subscribes to the broker the devices publish to, adds the thing name (a
// topic level) to each JSON reading, and puts it on a Kinesis data stream with
// the thing name as the partition key. Real rules run inside IoT Core; this
// keeps their behaviour for a local pipeline.
//
// Faults, from FAULT_AFTER on: DROP_DEVICES lists things whose readings the
// rule no longer passes on, as when a rule's WHERE clause or its action role
// changes for some devices.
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

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	mqtt "github.com/eclipse/paho.mqtt.golang"
)

func main() {
	broker := flag.String("broker", "tcp://mosquitto:1883", "MQTT broker the devices publish to")
	filter := flag.String("filter", "plant/+/+/telemetry", "the rule's topic filter")
	level := flag.Int("thing-level", 3, "topic level holding the thing name (topic(n), counted from 1)")
	stream := flag.String("stream", "telemetry", "Kinesis data stream of the rule's action")
	endpoint := flag.String("kinesis-endpoint", "", "Kinesis endpoint, for a local stand-in")
	region := flag.String("region", "us-east-1", "AWS region")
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

	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(*region))
	if err != nil {
		log.Fatal(err)
	}
	kc := kinesis.NewFromConfig(cfg, func(o *kinesis.Options) {
		if *endpoint != "" {
			o.BaseEndpoint = aws.String(*endpoint)
		}
	})

	var put, failed, dropped atomic.Uint64
	opts := mqtt.NewClientOptions().AddBroker(*broker).SetClientID("iotrule").SetAutoReconnect(true).
		SetOnConnectHandler(func(c mqtt.Client) {
			c.Subscribe(*filter, 1, func(_ mqtt.Client, m mqtt.Message) {
				parts := strings.Split(m.Topic(), "/")
				if *level < 1 || *level > len(parts) {
					return
				}
				thing := parts[*level-1]
				if drop[thing] && time.Now().After(faultAt) {
					dropped.Add(1)
					return
				}
				var doc map[string]any
				if err := json.Unmarshal(m.Payload(), &doc); err != nil {
					failed.Add(1)
					return
				}
				doc["thing"] = thing
				data, _ := json.Marshal(doc)
				c, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				if _, err := kc.PutRecord(c, &kinesis.PutRecordInput{StreamName: stream, PartitionKey: aws.String(thing), Data: data}); err != nil {
					failed.Add(1)
					return
				}
				put.Add(1)
			})
			log.Printf("rule: %s -> kinesis %s, partition key topic(%d)", *filter, *stream, *level)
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
			log.Printf("put %d, failed %d, dropped by the fault %d", put.Load(), failed.Load(), dropped.Load())
		}
	}
}

func envDuration(name string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(name)); err == nil {
		return d
	}
	return def
}
