// Command webhooksink stands in for a team's webhook endpoint, to check
// Hopwake's alerts end to end (ADR 0034): it keeps the last 200 JSON bodies
// posted to /hook and lists them at GET /received.
package main

import (
	"encoding/json"
	"flag"
	"io"
	"log"
	"net/http"
	"sync"
	"time"
)

func main() {
	listen := flag.String("listen", ":8099", "address to listen on")
	flag.Parse()
	var mu sync.Mutex
	var got []json.RawMessage
	http.HandleFunc("POST /hook", func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil || !json.Valid(b) {
			http.Error(w, "want JSON", http.StatusBadRequest)
			return
		}
		var head struct {
			Event, Project, Service, State string
			Devices                        []string
		}
		_ = json.Unmarshal(b, &head)
		log.Printf("%s %s: %d devices, %s at %q", head.Project, head.Event, len(head.Devices), head.State, head.Service)
		mu.Lock()
		got = append(got, b)
		if len(got) > 200 {
			got = got[len(got)-200:]
		}
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	http.HandleFunc("GET /received", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(got)
	})
	srv := &http.Server{Addr: *listen, ReadHeaderTimeout: 5 * time.Second}
	log.Printf("webhook sink on %s", *listen)
	log.Fatal(srv.ListenAndServe())
}
