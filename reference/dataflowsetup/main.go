// Command dataflowsetup makes what the Dataflow pipeline (reference/dataflow)
// reads and writes, as a team's infrastructure code would: the topic the
// devices publish to and the job's subscription on it, the dead-letter topic
// the job sends refused readings to, and the BigQuery table it writes, whose
// arrived column BigQuery fills itself when a row arrives. On the emulators
// by default; on a real project with PUBSUB_EMULATOR_HOST and BIGQUERY_URL
// empty. Everything it makes is labelled app=hopwake.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"strings"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var labels = map[string]string{"app": "hopwake"}

func main() {
	ctx := context.Background()
	project := env("PUBSUB_PROJECT", "hopwake-local")
	c, err := pubsub.NewClient(ctx, project)
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	topic := func(id string) string { return "projects/" + project + "/topics/" + id }
	for _, id := range []string{"telemetry", "readings-dead"} {
		_, err := c.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topic(id), Labels: labels})
		if status.Code(err) != codes.OK && status.Code(err) != codes.AlreadyExists {
			log.Fatalf("topic %s: %v", id, err)
		}
	}
	for _, s := range []*pubsubpb.Subscription{
		{Name: "projects/" + project + "/subscriptions/telemetry-dataflow", Topic: topic("telemetry"), AckDeadlineSeconds: 60, Labels: labels},
		{Name: "projects/" + project + "/subscriptions/readings-dead-keep", Topic: topic("readings-dead"), AckDeadlineSeconds: 10, Labels: labels},
	} {
		_, err := c.SubscriptionAdminClient.CreateSubscription(ctx, s)
		if status.Code(err) != codes.OK && status.Code(err) != codes.AlreadyExists {
			log.Fatalf("subscription %s: %v", s.Name, err)
		}
	}

	var opts []option.ClientOption
	if u := os.Getenv("BIGQUERY_URL"); u != "" {
		opts = append(opts, option.WithEndpoint(u), option.WithoutAuthentication())
	}
	bq, err := bigquery.NewClient(ctx, project, opts...)
	if err != nil {
		log.Fatal(err)
	}
	defer bq.Close()
	ds := bq.Dataset("telemetry")
	if err := ds.Create(ctx, &bigquery.DatasetMetadata{Location: env("BIGQUERY_LOCATION", ""), Labels: labels}); err != nil && !exists(err) {
		log.Fatalf("dataset telemetry: %v", err)
	}
	// The arrived column is filled by BigQuery when a row arrives; the
	// emulator ignores column defaults, so there the job fills it.
	q := bq.Query(`CREATE TABLE IF NOT EXISTS telemetry.readings (
		device STRING, seq INT64, site STRING, time TIMESTAMP,
		temperature_c FLOAT64, humidity_percent FLOAT64,
		arrived TIMESTAMP DEFAULT CURRENT_TIMESTAMP())
		PARTITION BY DATE(arrived) CLUSTER BY device
		OPTIONS (labels = [("app", "hopwake")])`)
	if loc := os.Getenv("BIGQUERY_LOCATION"); loc != "" {
		q.Location = loc
	}
	if _, err := q.Read(ctx); err != nil {
		// The emulator does not take partitioning, clustering or options.
		if os.Getenv("BIGQUERY_URL") == "" {
			log.Fatalf("table telemetry.readings: %v", err)
		}
		simple := bq.Query(`CREATE TABLE IF NOT EXISTS telemetry.readings (
			device STRING, seq INT64, site STRING, time TIMESTAMP,
			temperature_c FLOAT64, humidity_percent FLOAT64, arrived TIMESTAMP)`)
		if _, err := simple.Read(ctx); err != nil && !strings.Contains(err.Error(), "already") {
			log.Fatalf("table telemetry.readings: %v", err)
		}
	}
	log.Printf("setup: topics telemetry and readings-dead, subscription telemetry-dataflow, table telemetry.readings are there")
}

func exists(err error) bool {
	var e *googleapi.Error
	return errors.As(err, &e) && (e.Code == http.StatusConflict || strings.Contains(strings.ToLower(e.Message), "already"))
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
