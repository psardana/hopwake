// Command rabbitapp is a worker of the RabbitMQ pipeline, in one of two roles:
//
//	-role ingest  reads queue telemetry.ingest (bound to the telemetry
//	              exchange, plant.#), checks each reading and publishes it
//	              to the topic exchange "readings", routing key its device
//	-role store   reads queue readings.store (bound to readings, #), keeps
//	              each device's latest reading (reference/latest) and marks it
//	              stored with the Hopwake hook (hook:store.stored); a reading
//	              outside the plausible range is refused: published to the
//	              exchange "readings.rejected" with the reason in its x-reason
//	              header, and not stored
//
// Fault, from FAULT_AFTER (120 s) on: the ingest worker drops DROP_DEVICES.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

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
	url := flag.String("amqp", env("APP_AMQP", "amqp://app:app@rabbitmq:5672/"), "RabbitMQ")
	dsn := flag.String("db", env("STORE_DB", ""), "Postgres for the latest readings (store)")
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

	var conn *amqp.Connection
	var err error
	for i := 0; ; i++ {
		if conn, err = amqp.Dial(*url); err == nil {
			break
		} else if i > 60 {
			log.Fatal(err)
		}
		time.Sleep(2 * time.Second)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		log.Fatal(err)
	}
	for _, x := range []string{"telemetry", "readings", "readings.rejected"} {
		if err := ch.ExchangeDeclare(x, "topic", true, false, false, false, nil); err != nil {
			log.Fatal(err)
		}
	}
	queue, exchange, binding := "telemetry.ingest", "telemetry", "plant.#"
	if *role == "store" {
		queue, exchange, binding = "readings.store", "readings", "#"
	}
	if _, err := ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
		log.Fatal(err)
	}
	if err := ch.QueueBind(queue, binding, exchange, false, nil); err != nil {
		log.Fatal(err)
	}
	msgs, err := ch.Consume(queue, *role, false, false, false, false, nil)
	if err != nil {
		log.Fatal(err)
	}

	var db *latest.Store
	var hk *hook.Hook
	if *role == "store" {
		if db, err = latest.Open(ctx, *dsn); err != nil {
			log.Fatal(err)
		}
		defer db.Close()
		if os.Getenv("HOPWAKE_OTLP_ENDPOINT") != "" {
			if hk, err = hook.New(ctx, hook.Config{Hop: "hook:store.stored", Service: "store"}); err != nil {
				log.Fatal(err)
			}
			defer hk.Close(context.Background())
		}
	}
	log.Printf("%s: reading queue %s", *role, queue)
	for {
		select {
		case <-ctx.Done():
			return
		case m, ok := <-msgs:
			if !ok {
				log.Fatal("the broker closed the channel")
			}
			var r reading
			if err := json.Unmarshal(m.Body, &r); err != nil || r.Device == "" {
				_ = m.Nack(false, false)
				continue
			}
			switch *role {
			case "ingest":
				if drop[r.Device] && time.Now().After(faultAt) {
					_ = m.Ack(false)
					continue
				}
				b, _ := json.Marshal(r)
				err = ch.PublishWithContext(ctx, "readings", r.Device, false, false,
					amqp.Publishing{ContentType: "application/json", Timestamp: time.Now(), Body: b})
			case "store":
				if r.Temperature < -40 || r.Temperature > 85 {
					err = ch.PublishWithContext(ctx, "readings.rejected", r.Device, false, false, amqp.Publishing{
						ContentType: "application/json", Timestamp: time.Now(), Body: m.Body,
						Headers: amqp.Table{"x-reason": fmt.Sprintf("temperature_c %g is outside -40 to 85", r.Temperature)}})
					break
				}
				if err = db.Put(ctx, latest.Reading{Device: r.Device, Seq: r.Seq, Time: r.Time, Data: m.Body}); err == nil && hk != nil {
					_ = hk.Mark(ctx, hook.Store, r.Device, r.Seq, hook.WithPayload(m.Body))
				}
			}
			if err != nil {
				log.Printf("%s: %v", *role, err)
				_ = m.Nack(false, true)
				continue
			}
			_ = m.Ack(false)
		}
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envDuration(k string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return d
	}
	return def
}
