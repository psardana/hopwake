// Command regsim stands in for devices whose readings reach Kafka in a
// schema registry's wire format. It registers an Avro and a Protobuf schema,
// then produces one reading per device and interval to each topic, framed
// with the schema's ID.
//
// Faults, set by environment, from FAULT_AFTER on:
//   - EVOLVE=true registers a second version of each schema (a new field,
//     firmware) and produces with it, as a firmware rollout would.
//   - BREAK_DEVICES (comma-separated) frame their records with a schema ID
//     the registry does not know.
package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/psardana/hopwake/internal/protodec"
)

type version struct {
	avroID, protoID int
	avro            avro.Schema
	proto           *protodec.Decoder
	firmware        bool
}

func main() {
	brokers := flag.String("kafka", env("REGSIM_KAFKA", "localhost:9092"), "Kafka bootstrap servers")
	registry := flag.String("registry", env("REGSIM_REGISTRY", "http://localhost:8081"), "schema registry URL")
	schemas := flag.String("schemas", "schemas", "directory with reading-v1/v2.avsc and reading-v1/v2.proto")
	devices := flag.Int("devices", 10, "how many devices")
	every := flag.Duration("every", 2*time.Second, "how often each device sends")
	flag.Parse()
	after, _ := time.ParseDuration(env("FAULT_AFTER", "0s"))
	evolve := os.Getenv("EVOLVE") == "true"
	broken := strings.Split(os.Getenv("BREAK_DEVICES"), ",")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	v1 := mustRegister(ctx, *registry, *schemas, 1)
	var v2 *version
	kc, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...), kgo.ProducerLinger(5*time.Millisecond))
	if err != nil {
		log.Fatal(err)
	}
	defer kc.Close()

	start := time.Now()
	log.Printf("%d devices every %s; avro schema %d, protobuf schema %d", *devices, *every, v1.avroID, v1.protoID)
	energy := make([]float64, *devices)
	tick := time.NewTicker(*every)
	defer tick.Stop()
	for {
		late := time.Since(start) >= after
		v := v1
		if evolve && late {
			if v2 == nil {
				v2 = mustRegister(ctx, *registry, *schemas, 2)
				log.Printf("schemas evolved: avro %d, protobuf %d", v2.avroID, v2.protoID)
			}
			v = v2
		}
		now := time.Now().UTC().Format("2006-01-02T15:04:05.000Z07:00")
		for i := 0; i < *devices; i++ {
			dev := fmt.Sprintf("dev-%02d", i+1)
			energy[i] += rand.Float64() * 5
			r := map[string]any{"device": dev, "time": now, "power_w": float64(int(rand.Float64()*500000)) / 100, "energy_wh": float64(int(energy[i]*100)) / 100}
			if v.firmware {
				r["firmware"] = "2.4.1"
			}
			avroID, protoID := v.avroID, v.protoID
			if late && slices.Contains(broken, dev) {
				avroID, protoID = 9999, 9999
			}
			ab, err := avro.Marshal(v.avro, r)
			if err != nil {
				log.Fatal(err)
			}
			js, _ := json.Marshal(r)
			pb, err := v.proto.Encode("fleet.v1.Reading", js)
			if err != nil {
				log.Fatal(err)
			}
			kc.Produce(ctx, &kgo.Record{Topic: "readings.avro", Key: []byte(dev), Value: frame(avroID, nil, ab)}, nil)
			kc.Produce(ctx, &kgo.Record{Topic: "readings.proto", Key: []byte(dev), Value: frame(protoID, []byte{0}, pb)}, nil)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// frame puts a record in the registry wire format: zero, the schema ID,
// Protobuf message indexes when given, then the payload.
func frame(id int, indexes, body []byte) []byte {
	b := make([]byte, 5, 6+len(body))
	binary.BigEndian.PutUint32(b[1:], uint32(id))
	return append(append(b, indexes...), body...)
}

func mustRegister(ctx context.Context, registry, dir string, n int) *version {
	read := func(name string) string {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			log.Fatal(err)
		}
		return string(b)
	}
	avsc, proto := read(fmt.Sprintf("reading-v%d.avsc", n)), read(fmt.Sprintf("reading-v%d.proto", n))
	v := &version{firmware: n > 1}
	var err error
	if v.avro, err = avro.Parse(avsc); err != nil {
		log.Fatal(err)
	}
	if v.proto, _, err = protodec.FromSources("reading.proto", map[string]string{"reading.proto": proto}); err != nil {
		log.Fatal(err)
	}
	for {
		v.avroID, err = register(ctx, registry, "readings.avro-value", map[string]any{"schema": avsc})
		if err == nil {
			v.protoID, err = register(ctx, registry, "readings.proto-value", map[string]any{"schema": proto, "schemaType": "PROTOBUF"})
		}
		if err == nil {
			return v
		}
		log.Printf("waiting for the registry: %v", err)
		select {
		case <-ctx.Done():
			os.Exit(0)
		case <-time.After(3 * time.Second):
		}
	}
}

func register(ctx context.Context, registry, subject string, body map[string]any) (int, error) {
	b, _ := json.Marshal(body)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, registry+"/subjects/"+subject+"/versions", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var out struct {
		ID      int    `json:"id"`
		Message string `json:"message"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("register %s: %s %s", subject, resp.Status, out.Message)
	}
	return out.ID, nil
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
