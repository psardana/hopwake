package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azeventhubs"

	"github.com/psardana/hopwake/internal/amqpvalue"
)

// eventHubReader reads one event hub over AMQP, the way the tap reads Kafka
// without a group: every partition from its newest event on, committing
// nothing. Its main use is Azure IoT Hub's built-in endpoint
// (messages/events), which speaks AMQP only: reading it there needs no
// copy of the messages in an event hub of Hopwake's (ADR 0031).
//
// The connection string names the event hub (EntityPath). For IoT Hub's
// built-in endpoint it is the hub's Event Hub-compatible endpoint with a
// shared access policy that has ServiceConnect, the only right that reads it.
// On a Standard hub that right also sends cloud-to-device messages and invokes
// direct methods; the tap does neither, and has no code that could.
type eventHubReader struct {
	client *azeventhubs.ConsumerClient
	group  string
	// observe hands on one event: its data, a lookup for its properties, how
	// long it sat in the hub.
	observe func(data []byte, header func(string) string, delay time.Duration)
	up      *atomic.Bool
}

func newEventHubReader(connection, group string, observe func([]byte, func(string) string, time.Duration), up *atomic.Bool) (*eventHubReader, error) {
	if group == "" {
		group = azeventhubs.DefaultConsumerGroup
	}
	c, err := azeventhubs.NewConsumerClientFromConnectionString(connection, "", group, nil)
	if err != nil {
		return nil, err
	}
	return &eventHubReader{client: c, group: group, observe: observe, up: up}, nil
}

// run reads every partition, each in its own goroutine, until ctx ends.
func (r *eventHubReader) run(ctx context.Context) {
	defer r.client.Close(context.Background())
	var props azeventhubs.EventHubProperties
	for {
		var err error
		if props, err = r.client.GetEventHubProperties(ctx, nil); err == nil {
			break
		}
		if ctx.Err() != nil {
			return
		}
		log.Printf("event hub: %v; trying again", err)
		time.Sleep(5 * time.Second)
	}
	log.Printf("event hub %s: reading %d partitions in group %s, from the newest event, committing nothing", props.Name, len(props.PartitionIDs), r.group)
	r.up.Store(true)
	for _, id := range props.PartitionIDs {
		go r.read(ctx, id)
	}
	<-ctx.Done()
}

func (r *eventHubReader) read(ctx context.Context, partition string) {
	latest := true
	for ctx.Err() == nil {
		pc, err := r.client.NewPartitionClient(partition, &azeventhubs.PartitionClientOptions{
			StartPosition: azeventhubs.StartPosition{Latest: &latest},
		})
		if err != nil {
			log.Printf("event hub partition %s: %v", partition, err)
			time.Sleep(5 * time.Second)
			continue
		}
		for ctx.Err() == nil {
			wait, cancel := context.WithTimeout(ctx, 5*time.Second)
			events, err := pc.ReceiveEvents(wait, 500, nil)
			cancel()
			for _, ev := range events {
				delay := time.Duration(0)
				if ev.EnqueuedTime != nil {
					delay = time.Since(*ev.EnqueuedTime)
				}
				r.observe(ev.Body, eventProperty(ev), delay)
			}
			if err != nil && !errors.Is(err, context.DeadlineExceeded) {
				if ctx.Err() == nil {
					log.Printf("event hub partition %s: %v; reconnecting", partition, err)
				}
				break
			}
		}
		_ = pc.Close(context.Background())
		// After a reconnect, go on from the newest event: what was missed in
		// between is counted by the hops after this one, not invented here.
		time.Sleep(time.Second)
	}
}

// eventProperty looks a name up in the event's application properties, then
// in the properties the service set (IoT Hub's iothub-connection-device-id
// and the like).
func eventProperty(ev *azeventhubs.ReceivedEventData) func(string) string {
	return func(name string) string {
		if v, ok := ev.Properties[name]; ok {
			return propertyText(v)
		}
		if v, ok := ev.SystemProperties[name]; ok {
			return propertyText(v)
		}
		return ""
	}
}

func propertyText(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		// A property written through the Kafka endpoint arrives as bytes,
		// AMQP-encoded when its writer encoded it so.
		return amqpvalue.Text(x)
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case nil:
		return ""
	default:
		return fmt.Sprint(x)
	}
}
