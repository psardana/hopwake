// Command ingestsim stands in for devices that post their readings to an
// ingest service: dev-01 to dev-05 over HTTP with a bearer token, dev-06 to
// dev-10 over CoAP, each a JSON reading every two seconds.
//
// Faults, from FAULT_AFTER (120 s) on: EXPIRED_DEVICES send last year's
// token, and CHATTY_DEVICES add a diagnostics block that makes each payload
// larger than the service takes over CoAP.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/udp"
	"github.com/plgd-dev/go-coap/v3/udp/client"
)

func main() {
	httpURL := flag.String("http", env("SIM_HTTP", "http://ingest:8080/v1/readings"), "the ingest service's HTTP endpoint")
	coapAddr := flag.String("coap", env("SIM_COAP", "ingest:5683"), "the ingest service's CoAP address")
	every := flag.Duration("every", 2*time.Second, "how often each device reads")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	faultAt := time.Now().Add(envDuration("FAULT_AFTER", 120*time.Second))
	expired, chatty := set(os.Getenv("EXPIRED_DEVICES")), set(os.Getenv("CHATTY_DEVICES"))

	var co *client.Conn
	var err error
	for i := 0; ; i++ {
		if co, err = udp.Dial(*coapAddr); err == nil {
			break
		} else if i > 60 {
			log.Fatal(err)
		}
		time.Sleep(2 * time.Second)
	}
	defer co.Close()
	hc := &http.Client{Timeout: 5 * time.Second}
	log.Printf("dev-01..05 posting to %s, dev-06..10 to coap://%s/readings, every %s", *httpURL, *coapAddr, *every)

	seq := make([]uint64, 10)
	t := time.NewTicker(*every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			for i := range 10 {
				dev := fmt.Sprintf("dev-%02d", i+1)
				seq[i]++
				x := float64(seq[i]) / 30
				r := map[string]any{"device": dev, "seq": seq[i], "time": now.UTC().Format(time.RFC3339Nano),
					"temperature_c":    math.Round((21+4*math.Sin(x+float64(i)))*100) / 100,
					"humidity_percent": math.Round(45 + 10*math.Cos(x+float64(i)))}
				fault := now.After(faultAt)
				if fault && chatty[dev] {
					r["diagnostics"] = map[string]any{"firmware": "3.1.0-rc2", "log": strings.Repeat("radio ok; ", 60)}
				}
				b, _ := json.Marshal(r)
				if i < 5 {
					token := "token-" + dev + "-2026"
					if fault && expired[dev] {
						token = "token-" + dev + "-2025"
					}
					go post(ctx, hc, *httpURL, token, b)
					continue
				}
				go func() {
					cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
					defer cancel()
					if resp, err := co.Post(cctx, "/readings", message.AppJSON, bytes.NewReader(b)); err == nil {
						co.ReleaseMessage(resp)
					}
				}()
			}
		}
	}
}

func post(ctx context.Context, hc *http.Client, url, token string, b []byte) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	if resp, err := hc.Do(req); err == nil {
		resp.Body.Close()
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
