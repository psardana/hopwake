// Command edgegw stands in for edge gateways that store and forward. Each
// gateway reads the sensors on its site and forwards every reading to the
// central broker (sites/<gateway>/up). While it cannot send, it keeps
// readings in a bounded buffer and sends them when it can again, oldest
// first, each with its own time and sequence number; a full buffer drops its
// oldest reading.
//
// A gateway says what it did with each reading in device marks, one topic per
// sensor (sites/<gateway>/marks/<sensor>): sent at once, kept, or dropped with
// the reason. Marks it cannot send while its uplink is down are kept too and
// go out first when it is back.
//
// Faults, from FAULT_AFTER (120 s) on:
//
//	OUTAGE_GATEWAYS   the whole uplink is down for OUTAGE (3 min): nothing
//	                  arrives centrally, marks included, until it is back
//	REFUSED_GATEWAYS  the broker refuses the gateway's readings (a changed
//	                  permission), so it keeps them; its marks still arrive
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

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// reading is what a gateway forwards for one sensor reading.
type reading struct {
	Sensor      string    `json:"sensor"`
	Gateway     string    `json:"gateway"`
	Seq         uint64    `json:"seq"`
	Time        time.Time `json:"time"`
	Temperature float64   `json:"temperature_c"`
	Humidity    float64   `json:"humidity_percent"`
}

// mark is one device mark: what the gateway did with a reading.
type mark struct {
	Hop    string `json:"hop"`
	Op     string `json:"op"`
	Seq    uint64 `json:"seq"`
	At     int64  `json:"at"`
	Reason string `json:"reason,omitempty"`
}

type gateway struct {
	name     string
	sensors  []string
	client   mqtt.Client
	buffer   []reading            // kept while it cannot send, oldest first
	marks    map[string][]mark    // kept while the uplink is down, per sensor
	seq      map[string]uint64    // each sensor's next sequence number
	outage   func(time.Time) bool // the whole uplink is down
	refused  func(time.Time) bool // the broker refuses its readings
	capacity int
}

const markHop = "edge.gateway"

func main() {
	broker := flag.String("broker", env("EDGE_BROKER", "tcp://mosquitto:1883"), "the central MQTT broker")
	gateways := flag.Int("gateways", 3, "how many gateways")
	perGateway := flag.Int("sensors", 4, "sensors per gateway")
	every := flag.Duration("every", 5*time.Second, "how often each sensor reads")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	start := time.Now()
	faultAt := start.Add(envDuration("FAULT_AFTER", 120*time.Second))
	outageEnd := faultAt.Add(envDuration("OUTAGE", 3*time.Minute))
	outage, refused := set(os.Getenv("OUTAGE_GATEWAYS")), set(os.Getenv("REFUSED_GATEWAYS"))
	capacity := int(envInt("BUFFER", 100))

	var gws []*gateway
	for g := 1; g <= *gateways; g++ {
		gw := &gateway{name: fmt.Sprintf("gw-%d", g), marks: map[string][]mark{}, seq: map[string]uint64{}, capacity: capacity,
			outage:  func(time.Time) bool { return false },
			refused: func(time.Time) bool { return false }}
		if outage[gw.name] {
			gw.outage = func(t time.Time) bool { return !t.Before(faultAt) && t.Before(outageEnd) }
		}
		if refused[gw.name] {
			gw.refused = func(t time.Time) bool { return !t.Before(faultAt) }
		}
		for s := 1; s <= *perGateway; s++ {
			gw.sensors = append(gw.sensors, fmt.Sprintf("sensor-%02d", (g-1)**perGateway+s))
		}
		opts := mqtt.NewClientOptions().AddBroker(*broker).SetClientID("edge-" + gw.name).SetAutoReconnect(true).SetConnectRetry(true)
		gw.client = mqtt.NewClient(opts)
		if t := gw.client.Connect(); t.WaitTimeout(30*time.Second) && t.Error() != nil {
			log.Fatalf("%s: %v", gw.name, t.Error())
		}
		gws = append(gws, gw)
	}
	log.Printf("%d gateways, %d sensors each, reading every %s, buffer %d", len(gws), *perGateway, *every, capacity)

	var wg sync.WaitGroup
	for _, gw := range gws {
		wg.Add(1)
		go func() {
			defer wg.Done()
			gw.run(ctx, *every)
		}()
	}
	wg.Wait()
}

// run reads the gateway's sensors every period and forwards, keeps or
// drops each reading.
func (gw *gateway) run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			gw.client.Disconnect(250)
			return
		case now := <-t.C:
			for i, s := range gw.sensors {
				gw.seq[s]++
				x := float64(gw.seq[s]) / 20
				gw.handle(now, reading{Sensor: s, Gateway: gw.name, Seq: gw.seq[s], Time: now.UTC(),
					Temperature: math.Round((21+3*math.Sin(x+float64(i)))*100) / 100,
					Humidity:    math.Round(45 + 10*math.Cos(x+float64(i)))})
			}
		}
	}
}

func (gw *gateway) handle(now time.Time, r reading) {
	down, refused := gw.outage(now), gw.refused(now)
	if !down {
		gw.flushMarks()
	}
	if !down && !refused {
		// The link is back: what was kept goes first, oldest first, at a
		// pace a cellular uplink would allow.
		if n := len(gw.buffer); n > 0 {
			for _, k := range gw.buffer {
				gw.publish(k)
				time.Sleep(20 * time.Millisecond)
			}
			gw.buffer = nil
			log.Printf("%s: uplink back, sent %d kept readings", gw.name, n)
		}
		gw.publish(r)
		gw.mark(r.Sensor, mark{Hop: markHop, Op: "send", Seq: r.Seq, At: now.UnixMilli()}, down)
		return
	}
	gw.buffer = append(gw.buffer, r)
	gw.mark(r.Sensor, mark{Hop: markHop, Op: "store", Seq: r.Seq, At: now.UnixMilli()}, down)
	if len(gw.buffer) > gw.capacity {
		old := gw.buffer[0]
		gw.buffer = gw.buffer[1:]
		gw.mark(old.Sensor, mark{Hop: markHop, Op: "drop", Seq: old.Seq, At: now.UnixMilli(),
			Reason: fmt.Sprintf("buffer full (%d readings): oldest dropped", gw.capacity)}, down)
	}
}

func (gw *gateway) publish(r reading) {
	b, _ := json.Marshal(r)
	gw.client.Publish("sites/"+gw.name+"/up", 1, false, b)
}

// mark sends a mark, or keeps it while the uplink is down.
func (gw *gateway) mark(sensor string, m mark, down bool) {
	if down {
		gw.marks[sensor] = append(gw.marks[sensor], m)
		return
	}
	gw.sendMarks(sensor, []mark{m})
}

// flushMarks sends the marks kept while the uplink was down.
func (gw *gateway) flushMarks() {
	for s, ms := range gw.marks {
		for len(ms) > 0 {
			n := min(len(ms), 50)
			gw.sendMarks(s, ms[:n])
			ms = ms[n:]
		}
		delete(gw.marks, s)
	}
}

func (gw *gateway) sendMarks(sensor string, ms []mark) {
	b, _ := json.Marshal(map[string]any{"v": 1, "marks": ms})
	gw.client.Publish("sites/"+gw.name+"/marks/"+sensor, 1, false, b)
}

func set(list string) map[string]bool {
	out := map[string]bool{}
	for _, x := range strings.Split(list, ",") {
		if x = strings.TrimSpace(x); x != "" {
			out[x] = true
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

func envInt(k string, def int64) int64 {
	var n int64
	if _, err := fmt.Sscan(os.Getenv(k), &n); err == nil {
		return n
	}
	return def
}
