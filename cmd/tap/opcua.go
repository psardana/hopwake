package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sync/atomic"
	"time"

	"github.com/gopcua/opcua"
	"github.com/gopcua/opcua/ua"

	"github.com/psardana/hopwake/internal/journey"
)

// opcuaReader reads OPC UA servers, such as controllers behind a gateway,
// read-only: one session per server, one subscription with a monitored item
// per node. It never writes and calls no methods; the session's user needs
// to browse, read and subscribe only. Each value change is a reading, handed
// on as JSON: {"device": "<server>/<node>", "value": ..., "source_time": ...}.
type opcuaReader struct {
	src     journey.Source
	observe func(src journey.Source, topic string, body []byte, delay time.Duration)
	up      *atomic.Bool
	upCount atomic.Int32
}

func (r *opcuaReader) run(ctx context.Context) {
	for _, sv := range r.src.OPCUA.Servers {
		go func(sv journey.OPCUAServer) {
			for ctx.Err() == nil {
				err := r.session(ctx, sv)
				if ctx.Err() != nil {
					return
				}
				log.Printf("opcua %s: %v; connecting again", sv.Name, err)
				select {
				case <-ctx.Done():
				case <-time.After(5 * time.Second):
				}
			}
		}(sv)
	}
}

func (r *opcuaReader) session(ctx context.Context, sv journey.OPCUAServer) error {
	o := r.src.OPCUA
	eps, err := opcua.GetEndpoints(ctx, sv.Endpoint)
	if err != nil {
		return err
	}
	mode, policy := o.Mode()
	ep, err := opcua.SelectEndpoint(eps, policy, ua.MessageSecurityModeFromString(mode))
	if err != nil {
		return fmt.Errorf("the server offers no endpoint with security %s and policy %s: %w", mode, policy, err)
	}
	ep.EndpointURL = sv.Endpoint
	opts := []opcua.Option{opcua.SecurityPolicy(policy), opcua.SecurityModeString(mode)}
	if mode != "None" {
		// The tap's own certificate, which the server must trust.
		id, err := opcuaIdentity()
		if err != nil {
			return err
		}
		opts = append(opts, opcua.Certificate(id.der), opcua.PrivateKey(id.key), opcua.ApplicationURI(opcuaAppURI))
	}
	if o.User != "" {
		opts = append(opts, opcua.AuthUsername(o.User, os.Getenv(o.PasswordEnv)), opcua.SecurityFromEndpoint(ep, ua.UserTokenTypeUserName))
	} else {
		opts = append(opts, opcua.AuthAnonymous(), opcua.SecurityFromEndpoint(ep, ua.UserTokenTypeAnonymous))
	}
	c, err := opcua.NewClient(ep.EndpointURL, opts...)
	if err != nil {
		return err
	}
	if err := c.Connect(ctx); err != nil {
		return err
	}
	defer c.Close(context.Background())

	interval := o.Interval
	if interval <= 0 {
		interval = time.Second
	}
	notes := make(chan *opcua.PublishNotificationData, 1000)
	sub, err := c.Subscribe(ctx, &opcua.SubscriptionParameters{Interval: interval}, notes)
	if err != nil {
		return err
	}
	defer sub.Cancel(context.Background())
	var reqs []*ua.MonitoredItemCreateRequest
	names := map[uint32]string{}
	for i, n := range o.Nodes {
		id, err := ua.ParseNodeID(n)
		if err != nil {
			return fmt.Errorf("node %q: %w", n, err)
		}
		h := uint32(i + 1)
		names[h] = journey.NodeName(n)
		reqs = append(reqs, opcua.NewMonitoredItemCreateRequestWithDefaults(id, ua.AttributeIDValue, h))
	}
	res, err := sub.Monitor(ctx, ua.TimestampsToReturnBoth, reqs...)
	if err != nil {
		return err
	}
	for i, rr := range res.Results {
		if rr.StatusCode != ua.StatusOK {
			log.Printf("opcua %s: cannot monitor %s: %v; check the tap's read rights on it", sv.Name, o.Nodes[i], rr.StatusCode)
		}
	}
	if r.upCount.Add(1) == int32(len(o.Servers)) {
		r.up.Store(true)
	}
	defer func() {
		r.upCount.Add(-1)
		r.up.Store(false)
	}()
	log.Printf("opcua %s: watching %d nodes, read-only, security %s", sv.Name, len(o.Nodes), mode)
	for {
		select {
		case <-ctx.Done():
			return nil
		case n := <-notes:
			if n.Error != nil {
				return n.Error
			}
			dc, ok := n.Value.(*ua.DataChangeNotification)
			if !ok {
				continue
			}
			for _, item := range dc.MonitoredItems {
				if item.Value == nil || item.Value.Value == nil {
					continue
				}
				src := item.Value.SourceTimestamp
				if src.IsZero() {
					src = item.Value.ServerTimestamp
				}
				node := names[item.ClientHandle]
				body, _ := json.Marshal(map[string]any{"device": sv.Name + "/" + node, "value": item.Value.Value.Value(),
					"source_time": src.UTC().Format(time.RFC3339Nano)})
				r.observe(r.src, r.src.Match, body, time.Since(src))
			}
		}
	}
}
