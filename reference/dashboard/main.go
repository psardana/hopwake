// Command dashboard stands in for the backend of a dashboard people open to
// see a device: it asks the readings API (reference/readingsapi) for the
// device's latest readings and answers with one tile per reading. It marks
// each reading it shows with the Hopwake hook (hook:dashboard.served), once
// per reading, under the same journey ID as the hops before.
//
//	GET /dashboard?device=dev-00001   {"device": "dev-00001", "shown_at", "tiles": [{"type", "time", "values"}]}
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/psardana/hopwake/pkg/hook"
	"github.com/psardana/hopwake/reference/latest"
)

// tile is one reading as the dashboard shows it.
type tile struct {
	Device string          `json:"device"`
	Type   string          `json:"type,omitempty"`
	Time   time.Time       `json:"time"`
	Values json.RawMessage `json:"values"`
}

func main() {
	listen := flag.String("listen", env("DASHBOARD_LISTEN", ":8082"), "HTTP address")
	api := flag.String("api", env("DASHBOARD_API", "http://localhost:8081"), "readings API base URL")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var hk *hook.Hook
	var err error
	if os.Getenv("HOPWAKE_OTLP_ENDPOINT") != "" {
		if hk, err = hook.New(ctx, hook.Config{Hop: "hook:dashboard.served", Service: "dashboard"}); err != nil {
			log.Fatal(err)
		}
		defer hk.Close(context.Background())
	}
	client := &http.Client{Timeout: 5 * time.Second}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /dashboard", func(w http.ResponseWriter, r *http.Request) {
		device := r.URL.Query().Get("device")
		if device == "" || len(device) > 128 {
			http.Error(w, "device is required", http.StatusBadRequest)
			return
		}
		resp, err := client.Get(*api + "/v1/readings?device=" + url.QueryEscape(device))
		if err != nil {
			http.Error(w, "readings API unavailable", http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			http.Error(w, "readings API: "+resp.Status, http.StatusBadGateway)
			return
		}
		var body struct {
			Readings []latest.Reading `json:"readings"`
		}
		if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&body); err != nil {
			http.Error(w, "readings API: bad answer", http.StatusBadGateway)
			return
		}
		tiles := make([]tile, 0, len(body.Readings))
		for _, x := range body.Readings {
			t := tile{Device: device, Type: x.Type, Time: x.Time, Values: x.Data}
			tiles = append(tiles, t)
			if hk == nil {
				continue
			}
			shown := hook.WithPayloadFunc(func() []byte { b, _ := json.Marshal(t); return b })
			if x.Seq > 0 {
				_ = hk.Mark(r.Context(), hook.Serve, device, x.Seq, shown)
			} else {
				_ = hk.MarkTime(r.Context(), hook.Serve, device, x.Type, x.Time, shown)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"device": device, "shown_at": time.Now().UTC(), "tiles": tiles})
	})
	srv := &http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { <-ctx.Done(); _ = srv.Shutdown(context.Background()) }()
	log.Printf("dashboard on %s, asking %s", *listen, *api)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
