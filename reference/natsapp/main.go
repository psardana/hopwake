// Command natsapp is a worker of the NATS pipeline, in one of two roles:
//
//	-role ingest  subscribes to telemetry.> in the queue group "ingest" (run
//	              several and each reading goes to one of them), checks each
//	              reading and publishes it with JetStream to
//	              readings.<site>.<device>, where the stream READINGS keeps it;
//	              it marks each reading with the Hopwake hook
//	              (hook:ingest.published): route when the stream confirmed it,
//	              drop with the reason when no stream took it
//	-role store   reads READINGS through its durable consumer "store", keeps
//	              each device's latest reading (reference/latest) and marks it
//	              stored with the Hopwake hook (hook:store.stored); a reading
//	              outside the plausible range is refused: published to
//	              rejected.readings.<device> with the reason in its Reason
//	              header, terminated, and not stored
//
// Both roles make sure the stream exists. READINGS takes the subjects of the
// sites s1 to s3; a reading from any other site is published to a subject no
// stream takes, and JetStream answers that nothing is there to keep it.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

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
	role := flag.String("role", env("APP_ROLE", "ingest"), "ingest or store")
	url := flag.String("nats", env("APP_NATS", "nats://app:app@nats:4222"), "NATS")
	dsn := flag.String("db", env("STORE_DB", ""), "Postgres for the latest readings (store)")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	nc, err := nats.Connect(*url, nats.Name(*role), nats.MaxReconnects(-1), nats.RetryOnFailedConnect(true))
	if err != nil {
		log.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatal(err)
	}
	var stream jetstream.Stream
	for i := 0; ; i++ {
		stream, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
			Name:     "READINGS",
			Subjects: []string{"readings.s1.>", "readings.s2.>", "readings.s3.>"},
			MaxAge:   24 * time.Hour,
			Storage:  jetstream.FileStorage,
		})
		if err == nil {
			break
		} else if i > 60 {
			log.Fatal(err)
		}
		time.Sleep(2 * time.Second)
	}

	switch *role {
	case "ingest":
		var hk *hook.Hook
		if os.Getenv("HOPWAKE_OTLP_ENDPOINT") != "" {
			if hk, err = hook.New(ctx, hook.Config{Hop: "hook:ingest.published", Service: "ingest"}); err != nil {
				log.Fatal(err)
			}
			defer hk.Close(context.Background())
		}
		ingest(ctx, nc, js, hk)
	case "store":
		store(ctx, nc, stream, *dsn)
	default:
		log.Fatalf("unknown role %q", *role)
	}
}

func ingest(ctx context.Context, nc *nats.Conn, js jetstream.JetStream, hk *hook.Hook) {
	refused := map[string]time.Time{}
	_, err := nc.QueueSubscribe("telemetry.>", "ingest", func(m *nats.Msg) {
		var r reading
		if err := json.Unmarshal(m.Data, &r); err != nil || r.Device == "" || r.Site == "" {
			return
		}
		b, _ := json.Marshal(r)
		subject := "readings." + r.Site + "." + r.Device
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if _, err := js.Publish(pctx, subject, b); err != nil {
			// Nothing to retry into: say so, and go on.
			why := err.Error()
			if errors.Is(err, nats.ErrNoResponders) || errors.Is(err, jetstream.ErrNoStreamResponse) {
				why = "no stream takes " + subject
			}
			if hk != nil {
				_ = hk.Mark(ctx, hook.Drop, r.Device, r.Seq, hook.WithReason(why))
			}
			if time.Since(refused[subject]) > time.Minute {
				refused[subject] = time.Now()
				log.Printf("ingest: %s: %v", subject, err)
			}
			return
		}
		if hk != nil {
			_ = hk.Mark(ctx, hook.Route, r.Device, r.Seq, hook.WithPayload(b))
		}
	})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("ingest: reading telemetry.> in queue group ingest")
	<-ctx.Done()
}

func store(ctx context.Context, nc *nats.Conn, stream jetstream.Stream, dsn string) {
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
	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       "store",
		AckPolicy:     jetstream.AckExplicitPolicy,
		FilterSubject: "readings.>",
		MaxDeliver:    5,
	})
	if err != nil {
		log.Fatal(err)
	}
	cc, err := cons.Consume(func(m jetstream.Msg) {
		var r reading
		if err := json.Unmarshal(m.Data(), &r); err != nil || r.Device == "" {
			_ = m.Term()
			return
		}
		if r.Humidity < 0 || r.Humidity > 100 {
			out := nats.NewMsg("rejected.readings." + r.Device)
			out.Data = m.Data()
			out.Header.Set("Reason", fmt.Sprintf("humidity_percent %g is outside 0 to 100", r.Humidity))
			if err := nc.PublishMsg(out); err != nil {
				_ = m.Nak()
				return
			}
			_ = m.Term()
			return
		}
		if err := db.Put(ctx, latest.Reading{Device: r.Device, Seq: r.Seq, Time: r.Time, Data: m.Data()}); err != nil {
			log.Printf("store: %v", err)
			_ = m.NakWithDelay(time.Second)
			return
		}
		if hk != nil {
			_ = hk.Mark(ctx, hook.Store, r.Device, r.Seq, hook.WithPayload(m.Data()))
		}
		_ = m.Ack()
	})
	if err != nil {
		log.Fatal(err)
	}
	defer cc.Stop()
	log.Printf("store: reading stream READINGS through consumer store")
	<-ctx.Done()
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
