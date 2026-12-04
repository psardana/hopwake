// Command sparksim simulates Sparkplug B edge nodes, each with a few devices
// behind it, as the Sparkplug specification (3.0) has them behave:
//
//   - an edge node connects with an NDEATH will, publishes NBIRTH (with its
//     bdSeq), then a DBIRTH per device naming each metric with an alias;
//   - devices then publish DDATA every interval, carrying aliases only;
//   - seq counts 0 to 255 per edge node across all its messages.
//
// Faults, from FAULT_AFTER on: REBIRTH_NODES lists edge nodes that start a new
// session (a new NBIRTH with the next bdSeq, then their devices' DBIRTHs), and
// SKIP_BIRTH_DEVICES lists devices whose DBIRTH is left out of that rebirth,
// so their data arrives with aliases no birth defined.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"github.com/psardana/hopwake/internal/sparkplug"
)

var metrics = []struct {
	name     string
	datatype uint64
}{
	{"flow_lpm", sparkplug.Double},
	{"pressure_bar", sparkplug.Float},
	{"running", sparkplug.Boolean},
	{"starts", sparkplug.UInt64},
}

type node struct {
	group, edge string
	devices     []string
	skip        map[string]bool // devices left out of births, once the fault is on
	mu          sync.Mutex
	seq         uint64
	bdSeq       uint64
	client      mqtt.Client
}

func (n *node) nextSeq() *uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	s := n.seq
	n.seq = (n.seq + 1) % 256
	return &s
}

func (n *node) topic(kind, device string) string {
	t := fmt.Sprintf("%s/%s/%s/%s", sparkplug.Namespace, n.group, kind, n.edge)
	if device != "" {
		t += "/" + device
	}
	return t
}

// alias numbers metric m of a node's device d: aliases are unique across all
// of an edge node's devices, as the specification requires.
func alias(d, m int) *uint64 { a := uint64(d*100 + m + 1); return &a }

// birth publishes NBIRTH and the DBIRTHs of the devices not skipped.
func (n *node) birth(skip map[string]bool) {
	n.mu.Lock()
	n.seq = 0
	n.mu.Unlock()
	now := uint64(time.Now().UnixMilli())
	n.publish(n.topic("NBIRTH", ""), sparkplug.Encode(now, n.nextSeq(), []sparkplug.Metric{{Name: "bdSeq", Datatype: sparkplug.Int64, Value: int64(n.bdSeq)}}))
	for di, d := range n.devices {
		if skip[d] {
			continue
		}
		var ms []sparkplug.Metric
		for i, m := range metrics {
			ms = append(ms, sparkplug.Metric{Name: m.name, Alias: alias(di, i), Datatype: m.datatype, Value: value(m.datatype, 0)})
		}
		n.publish(n.topic("DBIRTH", d), sparkplug.Encode(now, n.nextSeq(), ms))
	}
}

func (n *node) publish(topic string, payload []byte) {
	if t := n.client.Publish(topic, 0, false, payload); !t.WaitTimeout(5*time.Second) || t.Error() != nil {
		log.Printf("%s: %v", topic, t.Error())
	}
}

func value(datatype uint64, step int) any {
	switch datatype {
	case sparkplug.Double:
		return math.Round((40+5*math.Sin(float64(step)/10)+rand.NormFloat64())*100) / 100
	case sparkplug.Float:
		return math.Round((3+rand.NormFloat64()*0.1)*100) / 100
	case sparkplug.Boolean:
		return true
	case sparkplug.UInt64:
		return uint64(step / 30)
	}
	return nil
}

func main() {
	broker := flag.String("broker", "tcp://mosquitto:1883", "MQTT broker")
	group := flag.String("group", "plant", "Sparkplug group ID")
	nodes := flag.Int("nodes", 3, "edge nodes")
	devices := flag.Int("devices", 3, "devices per edge node")
	every := flag.Duration("every", 2*time.Second, "time between a device's data messages")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	faultAt := time.Now().Add(envDuration("FAULT_AFTER", 120*time.Second))
	rebirth, skip := set("REBIRTH_NODES"), set("SKIP_BIRTH_DEVICES")

	var all []*node
	for i := 1; i <= *nodes; i++ {
		n := &node{group: *group, edge: fmt.Sprintf("edge-%d", i)}
		for j := 1; j <= *devices; j++ {
			n.devices = append(n.devices, fmt.Sprintf("pump-%d", j))
		}
		death := sparkplug.Encode(uint64(time.Now().UnixMilli()), nil, []sparkplug.Metric{{Name: "bdSeq", Datatype: sparkplug.Int64, Value: int64(0)}})
		opts := mqtt.NewClientOptions().AddBroker(*broker).SetClientID("sparksim-"+n.edge).SetAutoReconnect(true).
			SetWill(n.topic("NDEATH", ""), string(death), 1, false)
		opts.SetOnConnectHandler(func(c mqtt.Client) {
			// A host that missed the births asks for them again.
			c.Subscribe(n.topic("NCMD", ""), 0, func(_ mqtt.Client, _ mqtt.Message) {
				n.birth(n.skipped())
				log.Printf("%s: births sent again on request", n.edge)
			})
		})
		n.client = mqtt.NewClient(opts)
		for t := n.client.Connect(); t.WaitTimeout(10*time.Second) && t.Error() != nil; t = n.client.Connect() {
			log.Printf("%s: %v", n.edge, t.Error())
			time.Sleep(2 * time.Second)
		}
		n.birth(nil)
		all = append(all, n)
	}
	log.Printf("%d edge nodes, %d devices each, data every %s", len(all), *devices, *every)

	reborn := false
	tick := time.NewTicker(*every)
	defer tick.Stop()
	for step := 1; ; step++ {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if !reborn && time.Now().After(faultAt) {
			reborn = true
			for _, n := range all {
				if rebirth[n.group+"/"+n.edge] {
					n.bdSeq++
					n.mu.Lock()
					n.skip = map[string]bool{}
					for _, d := range n.devices {
						n.skip[d] = skip[n.group+"/"+n.edge+"/"+d]
					}
					n.mu.Unlock()
					n.birth(n.skipped())
					log.Printf("%s: new session, bdSeq %d", n.edge, n.bdSeq)
				}
			}
		}
		now := uint64(time.Now().UnixMilli())
		for _, n := range all {
			for di, d := range n.devices {
				var ms []sparkplug.Metric
				for i, m := range metrics {
					ms = append(ms, sparkplug.Metric{Alias: alias(di, i), Datatype: m.datatype, Value: value(m.datatype, step)})
				}
				n.publish(n.topic("DDATA", d), sparkplug.Encode(now, n.nextSeq(), ms))
			}
		}
	}
}

func set(name string) map[string]bool {
	out := map[string]bool{}
	for _, s := range strings.Split(os.Getenv(name), ",") {
		if s = strings.TrimSpace(s); s != "" {
			out[s] = true
		}
	}
	return out
}

func envDuration(name string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(name)); err == nil {
		return d
	}
	return def
}

func (n *node) skipped() map[string]bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.skip
}
