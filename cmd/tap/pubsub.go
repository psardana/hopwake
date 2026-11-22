package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/psardana/hopwake/internal/journey"
)

// pubsubReader reads Google Cloud Pub/Sub topics beside the pipeline's own
// subscribers, from now on. Pub/Sub hands a message to every subscription of
// its topic, so the tap reads each topic through a subscription of its own,
// takes nothing from the pipeline's subscriptions, and acks what it reads.
//
// Unless a source names a subscription made for the tap, the tap makes one:
// <name>.<topic> (TAP_PUBSUB_NAME, "hopwake-tap" unless set), labelled
// app=hopwake, keeping unacked messages ten minutes and removed by Pub/Sub a
// day after the tap last read it. It outlives a restart, so the tap carries
// on from where it stopped, within those ten minutes.
type pubsubReader struct {
	project, name string
	sources       []journey.Source
	observe       func(src journey.Source, body []byte, header func(string) string, key []byte, delay time.Duration)
	up            *atomic.Bool
}

func (r *pubsubReader) run(ctx context.Context) {
	for ctx.Err() == nil {
		err := r.session(ctx)
		r.up.Store(false)
		if ctx.Err() != nil {
			return
		}
		log.Printf("pubsub: %v; connecting again", err)
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}
}

func (r *pubsubReader) session(ctx context.Context) error {
	client, err := pubsub.NewClient(ctx, r.project)
	if err != nil {
		return err
	}
	defer client.Close()
	var names []string
	subs := make([]string, len(r.sources))
	for i, s := range r.sources {
		if subs[i], err = r.subscription(ctx, client, s); err != nil {
			return err
		}
		names = append(names, s.Match+" ("+subs[i][strings.LastIndex(subs[i], "/")+1:]+")")
	}
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, len(r.sources))
	for i, s := range r.sources {
		sub := client.Subscriber(subs[i])
		sub.ReceiveSettings.MaxOutstandingMessages = 10000
		sub.ReceiveSettings.NumGoroutines = 2
		go func(s journey.Source) {
			done <- sub.Receive(sctx, func(_ context.Context, m *pubsub.Message) {
				m.Ack()
				attrs := m.Attributes
				var key []byte
				if m.OrderingKey != "" {
					key = []byte(m.OrderingKey)
				}
				r.observe(s, m.Data, func(name string) string { return attrs[name] }, key, time.Since(m.PublishTime))
			})
		}(s)
	}
	r.up.Store(true)
	log.Printf("pubsub: watching %s in project %s through subscriptions of its own", strings.Join(names, ", "), r.project)
	select {
	case <-ctx.Done():
		return nil
	case err := <-done:
		if err == nil {
			err = errors.New("a subscription stopped")
		}
		return err
	}
}

// subscription returns the subscription the tap reads a source through,
// making the tap's own when the source names none and it is not there yet.
func (r *pubsubReader) subscription(ctx context.Context, client *pubsub.Client, s journey.Source) (string, error) {
	topic := fmt.Sprintf("projects/%s/topics/%s", r.project, s.Match)
	id, own := s.Subscription, s.Subscription == ""
	if own {
		id = r.name + "." + s.Match
	}
	name := id
	if !strings.HasPrefix(name, "projects/") {
		name = fmt.Sprintf("projects/%s/subscriptions/%s", r.project, id)
	}
	got, err := client.SubscriptionAdminClient.GetSubscription(ctx, &pubsubpb.GetSubscriptionRequest{Subscription: name})
	switch status.Code(err) {
	case codes.OK:
		if got.Topic != topic {
			return "", fmt.Errorf("subscription %s reads %s, not %s", name, got.Topic, topic)
		}
		if got.Filter != "" {
			log.Printf("pubsub: subscription %s has a filter (%s); the tap sees only what it lets through", name, got.Filter)
		}
		return name, nil
	case codes.NotFound:
		if !own {
			return "", fmt.Errorf("subscription %s, named in the rules for topic %s, is not there", name, s.Match)
		}
	case codes.PermissionDenied:
		return "", fmt.Errorf("reading subscription %s: %w; the tap needs pubsub.subscriptions.get and consume on it", name, err)
	default:
		return "", fmt.Errorf("reading subscription %s: %w", name, err)
	}
	_, err = client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:                     name,
		Topic:                    topic,
		AckDeadlineSeconds:       10,
		MessageRetentionDuration: durationpb.New(10 * time.Minute),
		ExpirationPolicy:         &pubsubpb.ExpirationPolicy{Ttl: durationpb.New(24 * time.Hour)},
		Labels:                   map[string]string{"app": "hopwake"},
	})
	switch status.Code(err) {
	case codes.OK, codes.AlreadyExists:
		log.Printf("pubsub: made subscription %s on %s", name, topic)
		return name, nil
	case codes.PermissionDenied:
		return "", fmt.Errorf("making subscription %s on %s: %w; give the tap pubsub.subscriptions.create on the project and pubsub.topics.attachSubscription on the topic, or make the subscription for it and name it in the rules", name, topic, err)
	case codes.NotFound:
		return "", fmt.Errorf("topic %s is not there", topic)
	}
	return "", fmt.Errorf("making subscription %s: %w", name, err)
}
