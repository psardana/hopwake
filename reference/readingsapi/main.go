// Command readingsapi serves each device's latest readings from the table its
// pipeline's store keeps (reference/latest), the way a pipeline's API serves
// what was stored. It marks each reading it serves with the Hopwake hook
// (hook:api.served), once per reading, under the same journey ID as the hops
// before: by sequence number when the device numbers its readings, else by
// message type and time.
//
//	GET /v1/readings?device=dev-00001   {"device": "dev-00001", "readings": [{"type", "seq", "time", "data"}]}
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/psardana/hopwake/pkg/hook"
	"github.com/psardana/hopwake/reference/latest"
)

func main() {
	listen := flag.String("listen", env("API_LISTEN", ":8081"), "HTTP address")
	dsn := flag.String("db", env("API_DB", "postgres://localhost:5432/readings"), "Postgres the store keeps the latest readings in")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := latest.Open(ctx, *dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	var hk *hook.Hook
	if os.Getenv("HOPWAKE_OTLP_ENDPOINT") != "" {
		if hk, err = hook.New(ctx, hook.Config{Hop: "hook:api.served", Service: "readings-api"}); err != nil {
			log.Fatal(err)
		}
		defer hk.Close(context.Background())
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /v1/readings", func(w http.ResponseWriter, r *http.Request) {
		device := r.URL.Query().Get("device")
		if device == "" || len(device) > 128 {
			http.Error(w, "device is required", http.StatusBadRequest)
			return
		}
		rs, err := db.Get(r.Context(), device)
		if err != nil {
			http.Error(w, "store unavailable", http.StatusBadGateway)
			return
		}
		if len(rs) == 0 {
			http.Error(w, "no readings for this device", http.StatusNotFound)
			return
		}
		for _, x := range rs {
			mark(r.Context(), hk, x)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"device": device, "readings": rs})
	})
	srv := &http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { <-ctx.Done(); _ = srv.Shutdown(context.Background()) }()
	log.Printf("readings API on %s", *listen)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

// mark marks one reading served; the hook marks each reading once, and sends
// the reading as served only while Hopwake watches its device.
func mark(ctx context.Context, hk *hook.Hook, x latest.Reading) {
	if hk == nil {
		return
	}
	served := hook.WithPayloadFunc(func() []byte { b, _ := json.Marshal(x); return b })
	if x.Seq > 0 {
		_ = hk.Mark(ctx, hook.Serve, x.Device, x.Seq, served)
		return
	}
	_ = hk.MarkTime(ctx, hook.Serve, x.Device, x.Type, x.Time, served)
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
