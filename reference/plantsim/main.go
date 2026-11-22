// Command plantsim stands in for plants full of sensors: PLANTS plants of
// SENSORS sensors each (dev-0001 on), each sensor publishing a JSON reading
// every interval to plants/<plant>/sensors/<sensor>/telemetry, the way a
// plant's gateway forwards them.
//
// Faults, from FAULT_AFTER (120 s) on: every sensor of CUT_PLANTS goes
// quiet, as when a plant's link is cut, and QUIET_SENSORS go quiet on their
// own.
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

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

func main() {
	broker := flag.String("broker", env("SIM_BROKER", "tcp://mosquitto:1883"), "MQTT broker")
	plants := flag.Int("plants", envInt("PLANTS", 12), "how many plants")
	sensors := flag.Int("sensors", envInt("SENSORS", 40), "sensors per plant")
	every := flag.Duration("every", 5*time.Second, "how often each sensor reads")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	faultAt := time.Now().Add(envDuration("FAULT_AFTER", 120*time.Second))
	cut, quiet := set(os.Getenv("CUT_PLANTS")), set(os.Getenv("QUIET_SENSORS"))

	c := mqtt.NewClient(mqtt.NewClientOptions().AddBroker(*broker).SetClientID("plants").SetAutoReconnect(true).SetConnectRetry(true))
	if t := c.Connect(); !t.WaitTimeout(time.Minute) || t.Error() != nil {
		log.Fatalf("mqtt: %v", t.Error())
	}
	defer c.Disconnect(250)
	n := *plants * *sensors
	log.Printf("%d plants of %d sensors publishing every %s", *plants, *sensors, *every)
	seq := make([]uint64, n)
	t := time.NewTicker(*every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			for i := range n {
				plant := fmt.Sprintf("P-%02d", i / *sensors + 1)
				dev := fmt.Sprintf("dev-%04d", i+1)
				if now.After(faultAt) && (cut[plant] || quiet[dev]) {
					continue
				}
				seq[i]++
				b, _ := json.Marshal(map[string]any{"device": dev, "seq": seq[i], "time": now.UTC().Format(time.RFC3339Nano),
					"temperature_c": math.Round((21+4*math.Sin(float64(seq[i])/30+float64(i)))*100) / 100})
				c.Publish("plants/"+plant+"/sensors/"+dev+"/telemetry", 0, false, b)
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

func envInt(k string, def int) int {
	var n int
	if _, err := fmt.Sscan(os.Getenv(k), &n); err == nil && n > 0 {
		return n
	}
	return def
}

func envDuration(k string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return d
	}
	return def
}
