// Command kinstore stands in for a Lambda function behind a Kinesis event
// source mapping: it reads every shard of a stream, "stores" each reading, and
// marks it stored with the Hopwake hook (hop hook:store.stored), keyed by the
// device and sequence number in the reading.
//
// Faults, from FAULT_AFTER on: DROP_DEVICES lists devices whose readings the
// function drops without storing, as a failing batch that is skipped would.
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
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	"github.com/psardana/hopwake/pkg/hook"
	"github.com/psardana/hopwake/reference/latest"
)

type reading struct {
	DeviceID string `json:"device_id"`
	Seq      uint64 `json:"seq"`
}

func main() {
	stream := flag.String("stream", "telemetry", "Kinesis data stream to read")
	endpoint := flag.String("kinesis-endpoint", "", "Kinesis endpoint, for a local stand-in")
	region := flag.String("region", "us-east-1", "AWS region")
	tenant := flag.String("tenant", "aws", "Hopwake tenant")
	dsn := flag.String("db", os.Getenv("STORE_DB"), "Postgres for the latest readings the readings API serves; none: keep nothing")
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

	hk, err := hook.New(ctx, hook.Config{Tenant: *tenant, Hop: "hook:store.stored", Service: "store"})
	if err != nil {
		log.Fatal(err)
	}
	var db *latest.Store
	if *dsn != "" {
		if db, err = latest.Open(ctx, *dsn); err != nil {
			log.Fatal(err)
		}
		defer db.Close()
	}
	defer func() { _ = hk.Close(context.Background()) }()

	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(*region))
	if err != nil {
		log.Fatal(err)
	}
	kc := kinesis.NewFromConfig(cfg, func(o *kinesis.Options) {
		if *endpoint != "" {
			o.BaseEndpoint = aws.String(*endpoint)
		}
	})

	var stored, dropped atomic.Uint64
	handle := func(data []byte) {
		var r reading
		if json.Unmarshal(data, &r) != nil || r.DeviceID == "" {
			return
		}
		if drop[r.DeviceID] && time.Now().After(faultAt) {
			dropped.Add(1)
			return
		}
		stored.Add(1)
		// The record as the function handled it, sent only for a watched device.
		_ = hk.Mark(ctx, hook.Store, r.DeviceID, r.Seq, hook.WithPayload(data))
		if db != nil {
			// Kept as the device's latest reading, which the readings API serves.
			if err := db.Put(ctx, latest.Reading{Device: r.DeviceID, Seq: r.Seq, Time: time.Now().UTC(), Data: data}); err != nil {
				log.Printf("db: %v", err)
			}
		}
	}

	var shards []types.Shard
	for ctx.Err() == nil {
		resp, err := kc.ListShards(ctx, &kinesis.ListShardsInput{StreamName: stream})
		if err == nil {
			shards = resp.Shards
			break
		}
		log.Printf("kinesis: %v", err)
		time.Sleep(2 * time.Second)
	}
	for _, sh := range shards {
		go func(id string) {
			it, err := kc.GetShardIterator(ctx, &kinesis.GetShardIteratorInput{StreamName: stream, ShardId: aws.String(id), ShardIteratorType: types.ShardIteratorTypeTrimHorizon})
			if err != nil {
				log.Printf("kinesis %s: %v", id, err)
				return
			}
			iter := it.ShardIterator
			for iter != nil && ctx.Err() == nil {
				resp, err := kc.GetRecords(ctx, &kinesis.GetRecordsInput{ShardIterator: iter})
				if err != nil {
					time.Sleep(time.Second)
					continue
				}
				for _, rec := range resp.Records {
					handle(rec.Data)
				}
				iter = resp.NextShardIterator
				time.Sleep(500 * time.Millisecond)
			}
		}(aws.ToString(sh.ShardId))
	}
	log.Printf("reading %d shards of %s", len(shards), *stream)
	tick := time.NewTicker(30 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			log.Printf("stored %d, dropped by the fault %d", stored.Load(), dropped.Load())
		}
	}
}

func envDuration(name string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(name)); err == nil {
		return d
	}
	return def
}
