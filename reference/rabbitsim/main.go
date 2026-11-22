// Command rabbitsim stands in for devices whose gateway publishes to RabbitMQ:
// each reading goes to the topic exchange "telemetry" with routing key
// plant.<site>.<device>, as JSON, stamped with when it was published.
//
// Fault, from FAULT_AFTER (120 s) on: HOT_DEVICES report 200 °C, a broken
// sensor.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	url := flag.String("amqp", env("SIM_AMQP", "amqp://app:app@rabbitmq:5672/"), "RabbitMQ")
	devices := flag.Int("devices", 10, "how many devices")
	every := flag.Duration("every", 2*time.Second, "how often each device reads")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	faultAt := time.Now().Add(envDuration("FAULT_AFTER", 120*time.Second))
	hot := map[string]bool{}
	for _, d := range strings.Split(os.Getenv("HOT_DEVICES"), ",") {
		if d = strings.TrimSpace(d); d != "" {
			hot[d] = true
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
	if err := ch.ExchangeDeclare("telemetry", "topic", true, false, false, false, nil); err != nil {
		log.Fatal(err)
	}
	log.Printf("%d devices publishing to exchange telemetry every %s", *devices, *every)
	seq := make([]uint64, *devices)
	t := time.NewTicker(*every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			for i := range *devices {
				dev := fmt.Sprintf("dev-%02d", i+1)
				site := fmt.Sprintf("s%d", i%3+1)
				seq[i]++
				x := float64(seq[i]) / 30
				temp := math.Round((21+4*math.Sin(x+float64(i)))*100) / 100
				if hot[dev] && now.After(faultAt) {
					temp = 200
				}
				b, _ := json.Marshal(map[string]any{"device": dev, "site": site, "seq": seq[i], "time": now.UTC().Format(time.RFC3339Nano),
					"temperature_c": temp, "humidity_percent": math.Round(45 + 10*math.Cos(x+float64(i)))})
				err := ch.PublishWithContext(ctx, "telemetry", "plant."+site+"."+dev, false, false,
					amqp.Publishing{ContentType: "application/json", Timestamp: now, Body: b})
				if err != nil && ctx.Err() == nil {
					log.Fatalf("publish: %v", err)
				}
			}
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
