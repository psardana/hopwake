// Command pubsubapp is a worker of the Pub/Sub pipeline, in one of three roles:
//
//	-role setup   makes the topics and subscriptions, as a team's
//	              infrastructure code would, and exits:
//	                telemetry       the gateway publishes here
//	                readings        the ingest worker publishes here
//	                readings-dead   where Pub/Sub puts what the store gives up on
//	              telemetry-ingest reads telemetry, filtered to the device models
//	              the ingest worker knows (attributes.model starts with "TH-");
//	              readings-store reads readings and dead-letters a message to
//	              readings-dead after five deliveries
//	-role ingest  reads telemetry-ingest, checks each reading and publishes it
//	              to readings with its device and site as attributes
//	-role store   reads readings-store, keeps each device's latest reading
//	              (reference/latest) and marks it stored with the Hopwake hook
//	              (hook:store.stored); a reading outside the plausible range
//	              cannot be stored and is nacked, until Pub/Sub dead-letters it
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/psardana/hopwake/pkg/hook"
	"github.com/psardana/hopwake/reference/latest"
)

type reading struct {
	Device      string    `json:"device"`
	Site        string    `json:"site"`
	Seq         uint64    `json:"seq"`
	Time        time.Time `json:"time"`
	Temperature float64   `json:"temperature_c"`
	Humidity    float64   `json:"humidity_percent"`
}

func main() {
	role := flag.String("role", env("APP_ROLE", "ingest"), "setup, ingest or store")
	project := flag.String("project", env("PUBSUB_PROJECT", "hopwake-local"), "Google Cloud project")
	dsn := flag.String("db", env("STORE_DB", ""), "Postgres for the latest readings (store)")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	client, err := pubsub.NewClient(ctx, *project)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
	switch *role {
	case "setup":
		setup(ctx, client, *project)
	case "ingest":
		ingest(ctx, client)
	case "store":
		store(ctx, client, *dsn)
	default:
		log.Fatalf("unknown role %q", *role)
	}
}

// labels mark everything the scenario makes, so a real project's bill shows
// what it cost.
var labels = map[string]string{"app": "hopwake"}

func setup(ctx context.Context, c *pubsub.Client, project string) {
	topic := func(id string) string { return "projects/" + project + "/topics/" + id }
	sub := func(id string) string { return "projects/" + project + "/subscriptions/" + id }
	for _, id := range []string{"telemetry", "readings", "readings-dead"} {
		_, err := c.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topic(id), Labels: labels})
		if status.Code(err) != codes.OK && status.Code(err) != codes.AlreadyExists {
			log.Fatalf("topic %s: %v", id, err)
		}
	}
	for _, s := range []*pubsubpb.Subscription{
		{Name: sub("telemetry-ingest"), Topic: topic("telemetry"), AckDeadlineSeconds: 10,
			Filter: `hasPrefix(attributes.model, "TH-")`},
		{Name: sub("readings-store"), Topic: topic("readings"), AckDeadlineSeconds: 10,
			DeadLetterPolicy: &pubsubpb.DeadLetterPolicy{DeadLetterTopic: topic("readings-dead"), MaxDeliveryAttempts: 5},
			RetryPolicy:      &pubsubpb.RetryPolicy{MinimumBackoff: durationpb.New(time.Second), MaximumBackoff: durationpb.New(5 * time.Second)}},
		{Name: sub("readings-dead-keep"), Topic: topic("readings-dead"), AckDeadlineSeconds: 10},
	} {
		s.Labels = labels
		_, err := c.SubscriptionAdminClient.CreateSubscription(ctx, s)
		if status.Code(err) != codes.OK && status.Code(err) != codes.AlreadyExists {
			log.Fatalf("subscription %s: %v", s.Name, err)
		}
	}
	log.Printf("setup: topics telemetry, readings, readings-dead and their subscriptions are there")
}

func ingest(ctx context.Context, c *pubsub.Client) {
	out := c.Publisher("readings")
	defer out.Stop()
	log.Printf("ingest: reading subscription telemetry-ingest")
	err := c.Subscriber("telemetry-ingest").Receive(ctx, func(ctx context.Context, m *pubsub.Message) {
		var r reading
		if err := json.Unmarshal(m.Data, &r); err != nil || r.Device == "" {
			m.Ack()
			return
		}
		b, _ := json.Marshal(r)
		if _, err := out.Publish(ctx, &pubsub.Message{Data: b, Attributes: map[string]string{"device": r.Device, "site": r.Site}}).Get(ctx); err != nil {
			m.Nack()
			return
		}
		m.Ack()
	})
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

func store(ctx context.Context, c *pubsub.Client, dsn string) {
	db, err := latest.Open(ctx, dsn)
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
	log.Printf("store: reading subscription readings-store")
	err = c.Subscriber("readings-store").Receive(ctx, func(ctx context.Context, m *pubsub.Message) {
		var r reading
		if err := json.Unmarshal(m.Data, &r); err != nil || r.Device == "" {
			m.Nack()
			return
		}
		if r.Humidity < 0 || r.Humidity > 100 {
			// The table's check refuses it; Pub/Sub tries again, then gives up.
			m.Nack()
			return
		}
		if err := db.Put(ctx, latest.Reading{Device: r.Device, Seq: r.Seq, Time: r.Time, Data: m.Data}); err != nil {
			log.Printf("store: %v", err)
			m.Nack()
			return
		}
		if hk != nil {
			_ = hk.Mark(ctx, hook.Store, r.Device, r.Seq, hook.WithPayload(m.Data))
		}
		m.Ack()
	})
	if err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
