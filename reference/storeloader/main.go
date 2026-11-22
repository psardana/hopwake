// Command storeloader is two parts of the stores pipeline (reference/stores):
//
//	-role devices  ten sensors publish a JSON reading every two seconds to
//	               sensors/<device>/telemetry
//	-role loader   stands in for the stores' own ingestion, which no team
//	               code touches: it takes the readings off the broker and
//	               writes each one to the warehouse (Postgres, which stamps
//	               when the row arrived) and to Azure Data Explorer (the
//	               emulator, whose table keeps each row's ingestion time)
//
// With EXPLORER_EVENTHUB (an event hub's connection string, with
// EntityPath), the loader sends the readings to that event hub instead, and
// a real Data Explorer takes them in through its own data connection
// (scripts/stores-azure.sh).
//
// Faults, from FAULT_AFTER (120 s) on: Data Explorer's ingestion leaves
// EXPLORER_DROP readings out, and the warehouse's WAREHOUSE_DROP, as an
// ingestion mapping that no longer fits a device's readings would.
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
	"sync"
	"syscall"
	"time"

	"github.com/Azure/azure-kusto-go/azkustodata"
	"github.com/Azure/azure-kusto-go/azkustodata/kql"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azeventhubs"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/jackc/pgx/v5/pgxpool"
)

type reading struct {
	Device string    `json:"device"`
	Seq    uint64    `json:"seq"`
	Time   time.Time `json:"time"`
}

func main() {
	role := flag.String("role", env("APP_ROLE", "devices"), "devices or loader")
	broker := flag.String("broker", env("APP_BROKER", "tcp://mosquitto:1883"), "MQTT broker")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	opts := mqtt.NewClientOptions().AddBroker(*broker).SetClientID("stores-" + *role).SetAutoReconnect(true).SetConnectRetry(true)
	switch *role {
	case "devices":
		devices(ctx, opts)
	case "loader":
		loader(ctx, opts)
	default:
		log.Fatalf("unknown role %q", *role)
	}
}

func devices(ctx context.Context, opts *mqtt.ClientOptions) {
	c := mqtt.NewClient(opts)
	if t := c.Connect(); !t.WaitTimeout(time.Minute) || t.Error() != nil {
		log.Fatalf("mqtt: %v", t.Error())
	}
	seq := make([]uint64, 10)
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			for i := range seq {
				seq[i]++
				dev := fmt.Sprintf("dev-%02d", i+1)
				b, _ := json.Marshal(map[string]any{"device": dev, "seq": seq[i], "time": now.UTC().Format(time.RFC3339Nano),
					"temperature_c": math.Round((21+4*math.Sin(float64(seq[i])/30+float64(i)))*100) / 100})
				c.Publish("sensors/"+dev+"/telemetry", 1, false, b)
			}
		}
	}
}

func loader(ctx context.Context, opts *mqtt.ClientOptions) {
	faultAt := time.Now().Add(envDuration("FAULT_AFTER", 120*time.Second))
	dropX, dropW := set(os.Getenv("EXPLORER_DROP")), set(os.Getenv("WAREHOUSE_DROP"))
	pg, err := pgxpool.New(ctx, env("WAREHOUSE_DB", "postgres://warehouse:warehouse@warehouse-db:5432/warehouse"))
	if err != nil {
		log.Fatal(err)
	}
	for i := 0; ; i++ {
		if _, err = pg.Exec(ctx, `CREATE TABLE IF NOT EXISTS readings (
			device text NOT NULL, seq bigint NOT NULL, ts timestamptz NOT NULL,
			ingested_at timestamptz NOT NULL DEFAULT clock_timestamp());
			CREATE INDEX IF NOT EXISTS readings_ingested ON readings (ingested_at)`); err == nil {
			break
		} else if i > 60 {
			log.Fatal(err)
		}
		time.Sleep(2 * time.Second)
	}
	toExplorer := explorerWriter(ctx)

	var mu sync.Mutex
	var batch []reading
	opts.SetOnConnectHandler(func(c mqtt.Client) {
		c.Subscribe("sensors/+/telemetry", 1, func(_ mqtt.Client, m mqtt.Message) {
			var r reading
			if json.Unmarshal(m.Payload(), &r) == nil && r.Device != "" {
				mu.Lock()
				batch = append(batch, r)
				mu.Unlock()
			}
		})
	})
	c := mqtt.NewClient(opts)
	c.Connect()
	log.Printf("loader: writing readings to the warehouse and to Data Explorer")
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			mu.Lock()
			rs := batch
			batch = nil
			mu.Unlock()
			var xs []reading
			for _, r := range rs {
				fault := now.After(faultAt)
				if !(fault && dropW[r.Device]) {
					if _, err := pg.Exec(ctx, `INSERT INTO readings (device, seq, ts) VALUES ($1, $2, $3)`, r.Device, int64(r.Seq), r.Time); err != nil {
						log.Printf("warehouse: %v", err)
					}
				}
				if !(fault && dropX[r.Device]) {
					xs = append(xs, r)
				}
			}
			if len(xs) > 0 {
				if err := toExplorer(ctx, xs); err != nil {
					log.Printf("explorer: %v", err)
				}
			}
		}
	}
}

// explorerWriter hands readings to Data Explorer: straight into the
// emulator's table, or to the event hub a real cluster's data connection
// takes them from.
func explorerWriter(ctx context.Context) func(context.Context, []reading) error {
	if cs := os.Getenv("EXPLORER_EVENTHUB"); cs != "" {
		p, err := azeventhubs.NewProducerClientFromConnectionString(cs, "", nil)
		if err != nil {
			log.Fatal(err)
		}
		return func(ctx context.Context, rs []reading) error {
			b, err := p.NewEventDataBatch(ctx, nil)
			if err != nil {
				return err
			}
			for _, r := range rs {
				body, _ := json.Marshal(r)
				if err := b.AddEventData(&azeventhubs.EventData{Body: body}, nil); err != nil {
					return err
				}
			}
			return p.SendEventDataBatch(ctx, b, nil)
		}
	}
	kc, err := azkustodata.New(azkustodata.NewConnectionStringBuilder(env("EXPLORER_URL", "http://explorer:8080")))
	if err != nil {
		log.Fatal(err)
	}
	db := env("EXPLORER_DB", "NetDefaultDB")
	for i := 0; ; i++ {
		_, err = kc.Mgmt(ctx, db, kql.New(".create-merge table Readings (device:string, seq:long, ts:datetime)"))
		if err == nil {
			_, err = kc.Mgmt(ctx, db, kql.New(".alter table Readings policy ingestiontime true"))
		}
		if err == nil {
			break
		} else if i > 90 {
			log.Fatal(err)
		}
		time.Sleep(5 * time.Second)
	}
	return func(ctx context.Context, rs []reading) error {
		var lines []string
		for _, r := range rs {
			lines = append(lines, fmt.Sprintf("%s,%d,%s", r.Device, r.Seq, r.Time.UTC().Format(time.RFC3339Nano)))
		}
		_, err := kc.Mgmt(ctx, db, kql.New("").AddUnsafe(".ingest inline into table Readings <|\n"+strings.Join(lines, "\n")))
		return err
	}
}

func set(list string) map[string]bool {
	out := map[string]bool{}
	for _, d := range strings.Split(list, ",") {
		if d = strings.TrimSpace(d); d != "" {
			out[d] = true
		}
	}
	return out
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
