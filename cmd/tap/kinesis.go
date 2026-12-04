package main

import (
	"context"
	"errors"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

// kinesisReader reads Kinesis data streams the way the tap reads Kafka: from
// the newest record on, never replaying a stream's history, with read-only
// rights (kinesis:ListShards, GetShardIterator, GetRecords). A shard that
// appears while the tap runs (a split or a merge) is read from its start, since
// everything in it is new.
type kinesisReader struct {
	client  *kinesis.Client
	streams []string
	every   time.Duration // the pause between reads of one shard (Kinesis allows 5 a second)
	// observe hands on one record: stream, data, partition key, how long it sat
	// in the stream.
	observe func(stream string, data, key []byte, delay time.Duration)
	up      *atomic.Bool

	mu      sync.Mutex
	reading map[string]bool // stream/shard being read
}

func newKinesisReader(ctx context.Context, region, endpoint string, streams []string, observe func(string, []byte, []byte, time.Duration), up *atomic.Bool) (*kinesisReader, error) {
	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(region))
	if err != nil {
		return nil, err
	}
	client := kinesis.NewFromConfig(cfg, func(o *kinesis.Options) {
		if endpoint != "" {
			// A local stand-in such as kinesis-mock.
			o.BaseEndpoint = aws.String(endpoint)
		}
	})
	return &kinesisReader{client: client, streams: streams, every: time.Second, observe: observe, up: up, reading: map[string]bool{}}, nil
}

// run finds shards now and every 30 seconds, and reads each in its own goroutine.
func (k *kinesisReader) run(ctx context.Context) {
	first := true
	for ctx.Err() == nil {
		ok := true
		for _, stream := range k.streams {
			shards, err := k.shards(ctx, stream)
			if err != nil {
				if ctx.Err() == nil {
					log.Printf("kinesis %s: %v", stream, err)
				}
				ok = false
				continue
			}
			for _, sh := range shards {
				id := stream + "/" + aws.ToString(sh.ShardId)
				k.mu.Lock()
				started := k.reading[id]
				k.reading[id] = true
				k.mu.Unlock()
				if started {
					continue
				}
				start := types.ShardIteratorTypeLatest
				if !first {
					start = types.ShardIteratorTypeTrimHorizon
				}
				go k.read(ctx, stream, aws.ToString(sh.ShardId), start)
			}
		}
		if ok && first {
			k.up.Store(true)
			log.Printf("kinesis: watching %v from the newest record", k.streams)
			first = false
		}
		select {
		case <-ctx.Done():
		case <-time.After(30 * time.Second):
		}
	}
}

func (k *kinesisReader) shards(ctx context.Context, stream string) ([]types.Shard, error) {
	var out []types.Shard
	in := &kinesis.ListShardsInput{StreamName: aws.String(stream)}
	for {
		resp, err := k.client.ListShards(ctx, in)
		if err != nil {
			return nil, err
		}
		for _, s := range resp.Shards {
			// A closed shard has an ending sequence number; its records were
			// read while it was open, or are history.
			if s.SequenceNumberRange == nil || s.SequenceNumberRange.EndingSequenceNumber == nil {
				out = append(out, s)
			}
		}
		if resp.NextToken == nil {
			return out, nil
		}
		in = &kinesis.ListShardsInput{NextToken: resp.NextToken}
	}
}

// read follows one shard until it closes or the tap stops.
func (k *kinesisReader) read(ctx context.Context, stream, shard string, start types.ShardIteratorType) {
	defer func() {
		k.mu.Lock()
		delete(k.reading, stream+"/"+shard)
		k.mu.Unlock()
	}()
	it, err := k.client.GetShardIterator(ctx, &kinesis.GetShardIteratorInput{
		StreamName: aws.String(stream), ShardId: aws.String(shard), ShardIteratorType: start,
	})
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("kinesis %s/%s: %v", stream, shard, err)
		}
		return
	}
	iter := it.ShardIterator
	pause := k.every
	for iter != nil && ctx.Err() == nil {
		resp, err := k.client.GetRecords(ctx, &kinesis.GetRecordsInput{ShardIterator: iter})
		var throttled *types.ProvisionedThroughputExceededException
		var expired *types.ExpiredIteratorException
		switch {
		case errors.As(err, &throttled):
			pause = min(pause*2, 10*time.Second)
		case errors.As(err, &expired):
			return // found again by run within 30 s, from its start
		case err != nil:
			if ctx.Err() == nil {
				log.Printf("kinesis %s/%s: %v", stream, shard, err)
			}
			pause = min(pause*2, 10*time.Second)
		default:
			pause = k.every
			now := time.Now()
			for _, r := range resp.Records {
				delay := time.Duration(0)
				if r.ApproximateArrivalTimestamp != nil {
					delay = now.Sub(*r.ApproximateArrivalTimestamp)
				}
				k.observe(stream, r.Data, []byte(aws.ToString(r.PartitionKey)), delay)
			}
			iter = resp.NextShardIterator
			if len(resp.Records) > 0 && aws.ToInt64(resp.MillisBehindLatest) > 0 {
				continue // behind: read again at once
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(pause):
		}
	}
}
