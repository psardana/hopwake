// Command dashboardapi stands between the mobile apps and the measurement API,
// the way an app measurements proxy does: the apps ask by asset ID, the
// proxy finds the asset's device serial in the asset registry and asks the API
// for its latest values. It marks the readings it hands to an app served,
// through a Hopwake hook when HOPWAKE_OTLP_ENDPOINT is set.
//
//	GET /v1/assets/{assetId}/dashboard
package main

import (
	"context"
	"encoding/json"
	"flag"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/psardana/hopwake/pkg/hook"
	"github.com/psardana/hopwake/reference/assetreg"
	"github.com/psardana/hopwake/reference/served"
)

func main() {
	listen := flag.String("listen", env("DASHBOARD_LISTEN", ":8082"), "HTTP address")
	api := flag.String("api", env("DASHBOARD_API", "http://localhost:8081"), "measurement API base URL")
	masterPath := flag.String("master", env("DASHBOARD_ASSETS", "assets.csv"), "serial,assetId pairs")
	flag.Parse()
	master, err := assetreg.Load(*masterPath)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	marks := served.New(ctx, "hook:dashboardapi.served", "dashboardapi")
	defer marks.Close()
	client := &http.Client{Timeout: 5 * time.Second}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/assets/{assetId}/dashboard", func(w http.ResponseWriter, r *http.Request) {
		asset := r.PathValue("assetId")
		serial, ok := master.Serial(asset)
		if !ok {
			http.Error(w, "unknown asset", http.StatusNotFound)
			return
		}
		resp, err := client.Get(*api + "/v1/devices/" + serial + "/readings/latest")
		if err != nil {
			http.Error(w, "upstream unavailable", http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		var latest []struct {
			MessageType     string          `json:"message_type"`
			MeasurementTime time.Time       `json:"measurement_time"`
			Data            json.RawMessage `json:"data"`
		}
		if resp.StatusCode != http.StatusOK || json.Unmarshal(body, &latest) != nil {
			http.Error(w, "upstream error", http.StatusBadGateway)
			return
		}
		for _, x := range latest {
			marks.Mark(r.Context(), hook.Serve, serial, x.MessageType, x.MeasurementTime)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"assetId": asset, "latest": latest})
	})
	srv := &http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { <-ctx.Done(); _ = srv.Shutdown(context.Background()) }()
	log.Printf("dashboard API on %s, API %s", *listen, *api)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
