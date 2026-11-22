// Command opcuagw stands in for an OPC UA gateway: it subscribes to nodes on
// each controller's OPC UA server and publishes every value change over MQTT
// to controllers/<server>/<node>/telemetry, as JSON: {"device":
// "<server>/<node>", "value", "source_time"}.
//
// Faults, from FAULT_AFTER (120 s) on: DROP_NODES (server/node) are no longer
// forwarded, as when a tag falls out of the gateway's configuration, and
// ENCODED_NODES are forwarded in OPC UA's own JSON encoding of a value,
// {"Type": 7, "Body": 135}, as after a gateway update that changed its
// output format.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/gopcua/opcua"
	"github.com/gopcua/opcua/ua"
)

func main() {
	broker := flag.String("broker", env("GW_BROKER", "tcp://mosquitto:1883"), "MQTT broker")
	servers := flag.String("servers", env("GW_SERVERS", "plc-1=opc.tcp://plc-1:50000,plc-2=opc.tcp://plc-2:50000"), "name=endpoint, comma separated")
	nodes := flag.String("nodes", env("GW_NODES", "ns=3;s=SlowUInt1,ns=3;s=SlowUInt2,ns=3;s=SlowUInt3,ns=3;s=SlowUInt4,ns=3;s=SlowUInt5"), "node IDs")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	faultAt := time.Now().Add(envDuration("FAULT_AFTER", 120*time.Second))
	drop, encoded := set(os.Getenv("DROP_NODES")), set(os.Getenv("ENCODED_NODES"))

	m := mqtt.NewClient(mqtt.NewClientOptions().AddBroker(*broker).SetClientID("opcua-gateway").SetAutoReconnect(true).SetConnectRetry(true))
	if t := m.Connect(); !t.WaitTimeout(time.Minute) || t.Error() != nil {
		log.Fatalf("mqtt: %v", t.Error())
	}
	for _, pair := range strings.Split(*servers, ",") {
		name, endpoint, _ := strings.Cut(pair, "=")
		go func() {
			for ctx.Err() == nil {
				err := forward(ctx, m, name, endpoint, strings.Split(*nodes, ","), func(dev string) (bool, bool) {
					f := time.Now().After(faultAt)
					return f && drop[dev], f && encoded[dev]
				})
				log.Printf("%s: %v; connecting again", name, err)
				time.Sleep(5 * time.Second)
			}
		}()
	}
	<-ctx.Done()
}

func forward(ctx context.Context, m mqtt.Client, name, endpoint string, nodes []string, fault func(string) (bool, bool)) error {
	eps, err := opcua.GetEndpoints(ctx, endpoint)
	if err != nil {
		return err
	}
	ep, err := opcua.SelectEndpoint(eps, "None", ua.MessageSecurityModeNone)
	if err != nil {
		return err
	}
	ep.EndpointURL = endpoint
	c, err := opcua.NewClient(endpoint, opcua.SecurityPolicy("None"), opcua.SecurityMode(ua.MessageSecurityModeNone),
		opcua.AuthUsername(env("GW_USER", "gateway"), env("GW_PASSWORD", "gateway")), opcua.SecurityFromEndpoint(ep, ua.UserTokenTypeUserName))
	if err != nil {
		return err
	}
	if err := c.Connect(ctx); err != nil {
		return err
	}
	defer c.Close(context.Background())
	notes := make(chan *opcua.PublishNotificationData, 100)
	sub, err := c.Subscribe(ctx, &opcua.SubscriptionParameters{Interval: time.Second}, notes)
	if err != nil {
		return err
	}
	names := map[uint32]string{}
	var reqs []*ua.MonitoredItemCreateRequest
	for i, n := range nodes {
		id, err := ua.ParseNodeID(n)
		if err != nil {
			return err
		}
		names[uint32(i+1)] = n[strings.LastIndex(n, "=")+1:]
		reqs = append(reqs, opcua.NewMonitoredItemCreateRequestWithDefaults(id, ua.AttributeIDValue, uint32(i+1)))
	}
	if _, err := sub.Monitor(ctx, ua.TimestampsToReturnBoth, reqs...); err != nil {
		return err
	}
	log.Printf("%s: forwarding %d nodes", name, len(nodes))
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
				dev := name + "/" + names[item.ClientHandle]
				dropIt, asEncoded := fault(dev)
				if dropIt {
					continue
				}
				var v any = item.Value.Value.Value()
				if asEncoded {
					// OPC UA JSON encoding (Part 6): the built-in type's ID,
					// 7 for UInt32, and the value.
					v = map[string]any{"Type": 7, "Body": v}
				}
				b, _ := json.Marshal(map[string]any{"device": dev, "value": v, "source_time": item.Value.SourceTimestamp.UTC().Format(time.RFC3339Nano)})
				m.Publish("controllers/"+dev+"/telemetry", 1, false, b)
			}
		}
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
