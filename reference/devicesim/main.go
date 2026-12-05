// Command devicesim simulates a fleet of sensors publishing telemetry over MQTT.
//
// Each device publishes a JSON reading to plant/<site>/<device>/telemetry (or
// the topic -topic gives) at a fixed interval, with a per-device sequence
// number that downstream hops can use to identify a message.
//
// Against real cloud brokers: -ca, -cert and -key connect over TLS with a
// client certificate (AWS IoT Core), and -iothub connects each device on its
// own connection as itself (Azure IoT Hub), signing in with a SAS token made
// from the device key derived from IOTHUB_GROUP_KEY, as a DPS group
// enrollment derives them: HMAC-SHA256(group key, device ID).
package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

type reading struct {
	DeviceID  string  `json:"device_id"`
	Site      string  `json:"site"`
	Seq       uint64  `json:"seq"`
	TS        string  `json:"ts"`
	TempC     float64 `json:"temp_c"`
	PressureK float64 `json:"pressure_kpa"`
	Vibration float64 `json:"vibration_mm_s"`
}

type device struct {
	id   string
	site string
	seq  uint64
	base float64
}

func main() {
	broker := flag.String("broker", "tcp://localhost:1883", "MQTT broker URL")
	devices := flag.Int("devices", 1000, "number of simulated devices")
	sites := flag.Int("sites", 4, "number of sites the devices are spread over")
	interval := flag.Duration("interval", 5*time.Second, "time between readings per device")
	conns := flag.Int("conns", 10, "MQTT connections shared by the devices")
	qos := flag.Int("qos", 1, "MQTT QoS for published readings (0 or 1)")
	duration := flag.Duration("duration", 0, "stop after this long (0 runs until interrupted)")
	renamed := flag.String("rename-devices", "", "comma-separated devices whose firmware renames temp_c to temperature")
	renameAfter := flag.Duration("rename-after", 0, "when the firmware change takes effect, after start")
	textPressure := flag.String("text-pressure-devices", "", "comma-separated devices whose firmware sends pressure_kpa as text, from the start")
	topicFmt := flag.String("topic", "plant/{site}/{device}/telemetry", "topic to publish to; {site} and {device} are filled in (IoT Hub: devices/{device}/messages/events/)")
	caFile := flag.String("ca", "", "PEM file of the CA that signed the broker's certificate; empty uses the system's")
	certFile := flag.String("cert", "", "PEM client certificate, for brokers that want one (AWS IoT Core); needs -key")
	keyFile := flag.String("key", "", "PEM private key of the client certificate")
	clientPrefix := flag.String("client-prefix", "devicesim", "MQTT client IDs start with this")
	iothub := flag.String("iothub", "", "Azure IoT Hub host name (name.azure-devices.net): one connection per device, as the device, with a SAS token from IOTHUB_GROUP_KEY")
	flag.Parse()

	renameSet := map[string]bool{}
	for _, d := range strings.Split(*renamed, ",") {
		if d = strings.TrimSpace(d); d != "" {
			renameSet[d] = true
		}
	}
	renameAt := time.Now().Add(*renameAfter)
	textSet := map[string]bool{}
	for _, d := range strings.Split(*textPressure, ",") {
		if d = strings.TrimSpace(d); d != "" {
			textSet[d] = true
		}
	}

	if *devices < 1 || *sites < 1 || *conns < 1 {
		log.Fatal("devices, sites and conns must be at least 1")
	}
	if *qos != 0 && *qos != 1 {
		log.Fatal("qos must be 0 or 1")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}

	tlsCfg, err := tlsConfig(*caFile, *certFile, *keyFile)
	if err != nil {
		log.Fatal(err)
	}
	groupKey := os.Getenv("IOTHUB_GROUP_KEY")
	if *iothub != "" {
		if groupKey == "" {
			log.Fatal("-iothub needs IOTHUB_GROUP_KEY")
		}
		*conns = *devices // IoT Hub: each device on its own connection, as itself
	}
	clients := make([]mqtt.Client, *conns)
	for i := range clients {
		opts := mqtt.NewClientOptions().
			AddBroker(*broker).
			SetClientID(fmt.Sprintf("%s-%d-%d", *clientPrefix, os.Getpid(), i)).
			SetAutoReconnect(true).
			SetConnectRetry(true).
			SetConnectRetryInterval(2 * time.Second)
		if tlsCfg != nil {
			opts.SetTLSConfig(tlsCfg)
		}
		if *iothub != "" {
			id := fmt.Sprintf("dev-%05d", i)
			opts.SetClientID(id).
				SetUsername(*iothub + "/" + id + "/?api-version=2021-04-12").
				SetPassword(sasToken(*iothub+"/devices/"+id, deviceKey(groupKey, id), time.Now().Add(24*time.Hour)))
		}
		c := mqtt.NewClient(opts)
		if t := c.Connect(); t.WaitTimeout(10*time.Second) && t.Error() != nil {
			log.Fatalf("connect %s: %v", *broker, t.Error())
		}
		clients[i] = c
	}
	defer func() {
		for _, c := range clients {
			c.Disconnect(250)
		}
	}()

	var sent, failed atomic.Uint64
	var wg sync.WaitGroup
	for i := 0; i < *devices; i++ {
		d := &device{
			id:   fmt.Sprintf("dev-%05d", i),
			site: fmt.Sprintf("site-%02d", i%*sites),
			base: 18 + rand.Float64()*8,
		}
		client := clients[i%*conns]
		// Spread first readings over one interval so the fleet does not publish in bursts.
		offset := time.Duration(rand.Int64N(int64(*interval)))
		wg.Add(1)
		go func() {
			defer wg.Done()
			fw := firmware{
				renamed:      func(now time.Time) bool { return renameSet[d.id] && !now.Before(renameAt) },
				textPressure: textSet[d.id],
			}
			run(ctx, client, d, *topicFmt, *interval, offset, byte(*qos), fw, &sent, &failed)
		}()
	}

	report := time.NewTicker(10 * time.Second)
	defer report.Stop()
	start := time.Now()
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			log.Printf("stopped after %s: %d sent, %d failed", time.Since(start).Round(time.Second), sent.Load(), failed.Load())
			return
		case <-report.C:
			log.Printf("%d sent, %d failed", sent.Load(), failed.Load())
		}
	}
}

// firmware describes what a device's firmware gets wrong, on purpose.
type firmware struct {
	renamed      func(time.Time) bool // at a given time, sends temperature instead of temp_c
	textPressure bool                 // sends pressure_kpa as a string, e.g. "101.3"
}

// run publishes one device's readings.
func run(ctx context.Context, c mqtt.Client, d *device, topicFmt string, every, offset time.Duration, qos byte, fw firmware, sent, failed *atomic.Uint64) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(offset):
	}
	tick := time.NewTicker(every)
	defer tick.Stop()
	topic := strings.NewReplacer("{site}", d.site, "{device}", d.id).Replace(topicFmt)
	for {
		d.seq++
		now := time.Now().UTC()
		phase := float64(now.Unix()%3600) / 3600 * 2 * math.Pi
		body, err := json.Marshal(reading{
			DeviceID:  d.id,
			Site:      d.site,
			Seq:       d.seq,
			TS:        now.Format(time.RFC3339Nano),
			TempC:     round(d.base+2*math.Sin(phase)+rand.NormFloat64()*0.3, 2),
			PressureK: round(101.3+rand.NormFloat64()*0.8, 2),
			Vibration: round(math.Abs(1.5+rand.NormFloat64()*0.5), 3),
		})
		if err == nil && fw.renamed(now) {
			body, err = renameField(body, "temp_c", "temperature")
		}
		if err == nil && fw.textPressure {
			body, err = quoteField(body, "pressure_kpa")
		}
		if err != nil {
			failed.Add(1)
		} else if t := c.Publish(topic, qos, false, body); !t.WaitTimeout(5*time.Second) || t.Error() != nil {
			failed.Add(1)
		} else {
			sent.Add(1)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func renameField(body []byte, from, to string) ([]byte, error) {
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, err
	}
	m[to] = m[from]
	delete(m, from)
	return json.Marshal(m)
}

// quoteField turns a number field into a string, as firmware that formats
// its own JSON sometimes does.
func quoteField(body []byte, name string) ([]byte, error) {
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, err
	}
	if v, ok := m[name].(float64); ok {
		m[name] = strconv.FormatFloat(v, 'f', -1, 64)
	}
	return json.Marshal(m)
}

// tlsConfig is nil when no TLS file is given: the broker URL's scheme then
// decides (ssl:// and mqtts:// use the system's roots).
func tlsConfig(ca, cert, key string) (*tls.Config, error) {
	if ca == "" && cert == "" {
		return nil, nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("%s: no certificate", ca)
		}
	}
	if cert != "" {
		pair, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			return nil, err
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return cfg, nil
}

// deviceKey derives a device's symmetric key from a group key, as a DPS
// group enrollment does.
func deviceKey(groupKey, device string) string {
	k, _ := base64.StdEncoding.DecodeString(groupKey)
	m := hmac.New(sha256.New, k)
	m.Write([]byte(device))
	return base64.StdEncoding.EncodeToString(m.Sum(nil))
}

// sasToken signs resource (host/devices/id) with a device key until expiry.
func sasToken(resource, key string, expiry time.Time) string {
	sr := url.QueryEscape(resource)
	se := strconv.FormatInt(expiry.Unix(), 10)
	k, _ := base64.StdEncoding.DecodeString(key)
	m := hmac.New(sha256.New, k)
	m.Write([]byte(sr + "\n" + se))
	sig := url.QueryEscape(base64.StdEncoding.EncodeToString(m.Sum(nil)))
	return "SharedAccessSignature sr=" + sr + "&sig=" + sig + "&se=" + se
}

func round(v float64, places int) float64 {
	p := math.Pow(10, float64(places))
	return math.Round(v*p) / p
}
