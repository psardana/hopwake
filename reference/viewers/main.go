// Command viewers plays the people who keep a device's dashboard open: for
// each device it asks the dashboard (reference/dashboard) every few seconds.
package main

import (
	"context"
	"flag"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

func main() {
	dashboard := flag.String("dashboard", env("VIEWERS_DASHBOARD", "http://localhost:8082"), "dashboard base URL")
	devices := flag.String("devices", env("VIEWERS_DEVICES", ""), "comma-separated devices whose dashboard someone has open")
	every := flag.Duration("every", 2*time.Second, "how often an open dashboard refreshes")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	client := &http.Client{Timeout: 5 * time.Second}
	var ok, failed atomic.Uint64
	for _, d := range strings.Split(*devices, ",") {
		if d = strings.TrimSpace(d); d == "" {
			continue
		}
		go func() {
			t := time.NewTicker(*every)
			defer t.Stop()
			for {
				resp, err := client.Get(*dashboard + "/dashboard?device=" + url.QueryEscape(d))
				if err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
				if err == nil && resp.StatusCode == http.StatusOK {
					ok.Add(1)
				} else {
					failed.Add(1)
				}
				select {
				case <-ctx.Done():
					return
				case <-t.C:
				}
			}
		}()
	}
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			log.Printf("%d dashboards shown, %d failed", ok.Load(), failed.Load())
		}
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
