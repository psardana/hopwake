// Command fleetsim stands in for a very large fleet: DEVICES sensors over
// SITES plants, each publishing one JSON reading every INTERVAL over MQTT to
// plant/<site>/<device>/telemetry, spread evenly over the interval. Unlike
// devicesim, which runs each device on its own, it keeps one counter per
// device and publishes a slice of the fleet every second, so ten million
// devices fit in a few tens of megabytes.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

func main() {
	broker := flag.String("broker", "tcp://mosquitto:1883", "MQTT broker")
	devices := flag.Int("devices", 1_500_000, "how many devices")
	sites := flag.Int("sites", 1180, "how many plants they are spread over")
	interval := flag.Duration("interval", 5*time.Minute, "time between readings per device")
	conns := flag.Int("conns", 20, "MQTT connections")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	clients := make([]mqtt.Client, *conns)
	for i := range clients {
		c := mqtt.NewClient(mqtt.NewClientOptions().AddBroker(*broker).SetClientID(fmt.Sprintf("fleet-%d", i)).
			SetAutoReconnect(true).SetConnectRetry(true).SetWriteTimeout(10 * time.Second))
		if t := c.Connect(); !t.WaitTimeout(time.Minute) || t.Error() != nil {
			log.Fatalf("mqtt: %v", t.Error())
		}
		clients[i] = c
	}
	seq := make([]uint32, *devices)
	slots := int(interval.Seconds())
	if slots < 1 {
		slots = 1
	}
	var sent atomic.Uint64
	log.Printf("%d devices over %d plants, one reading each every %s: %d a second", *devices, *sites, *interval, *devices/slots)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	report := time.NewTicker(30 * time.Second)
	defer report.Stop()
	slot := 0
	buf := make([]byte, 0, 160)
	for {
		select {
		case <-ctx.Done():
			return
		case <-report.C:
			log.Printf("%d sent", sent.Load())
		case now := <-tick.C:
			ts := now.UTC().Format(time.RFC3339)
			// The devices of this slot: every slots-th device, from slot on.
			for i := slot; i < *devices; i += slots {
				seq[i]++
				dev := "dev-" + strconv.Itoa(i+1)
				site := "site-" + strconv.Itoa(i%*sites+1)
				buf = buf[:0]
				buf = append(buf, `{"device_id":"`...)
				buf = append(buf, dev...)
				buf = append(buf, `","seq":`...)
				buf = strconv.AppendUint(buf, uint64(seq[i]), 10)
				buf = append(buf, `,"ts":"`...)
				buf = append(buf, ts...)
				buf = append(buf, `","temp_c":21.5}`...)
				clients[i%len(clients)].Publish("plant/"+site+"/"+dev+"/telemetry", 0, false, append([]byte(nil), buf...))
				sent.Add(1)
			}
			slot = (slot + 1) % slots
		}
	}
}
