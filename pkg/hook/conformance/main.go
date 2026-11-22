// Command conformance runs the hook conformance script (docs/hooks.md) with
// the Go hook. Run it under hookcheck:
//
//	go run ./cmd/hookcheck -- go run ./pkg/hook/conformance
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"time"

	"github.com/psardana/hopwake/pkg/hook"
)

func main() {
	ctx := context.Background()
	h, err := hook.New(ctx, hook.Config{Tenant: os.Getenv("HOPWAKE_TENANT"), Hop: os.Getenv("HOPWAKE_HOP"), Service: "conformance-go"})
	if err != nil {
		log.Fatal(err)
	}
	must := func(err error) {
		if err != nil {
			log.Fatal(err)
		}
	}
	at := time.Date(2026, 11, 18, 10, 0, 0, 750_000_000, time.UTC)
	const typ = "telemetry.measurements.Measurement"
	must(h.Mark(ctx, hook.Store, "dev-00042", 1683))
	must(h.MarkBoot(ctx, hook.Store, "dev-00042", "7", 12))
	must(h.Mark(ctx, hook.Serve, "dev-00042", 1683))
	must(h.Mark(ctx, hook.Serve, "dev-00042", 1683)) // the same reading served again: not sent
	must(h.MarkTime(ctx, hook.Store, "SN00000042", typ, at))
	must(h.MarkTimeTeach(ctx, hook.Store, "SN00000042", "assetId", "100042", typ, at))
	// The alias list arrives shortly after the hook starts.
	deadline := time.Now().Add(15 * time.Second)
	for {
		err := h.MarkTimeAlias(ctx, hook.Serve, "assetId", "100042", typ, at)
		if err == nil {
			break
		}
		if !errors.Is(err, hook.ErrUnknownAlias) || time.Now().After(deadline) {
			log.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := h.MarkTimeAlias(ctx, hook.Serve, "assetId", "999999", typ, at); !errors.Is(err, hook.ErrUnknownAlias) {
		log.Fatalf("an unknown alias gave %v, want ErrUnknownAlias", err)
	}
	// Payload samples: SN00000042 is watched once the capture list arrives.
	for !h.Watching("SN00000042") {
		if time.Now().After(deadline) {
			log.Fatal("SN00000042 never watched")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if h.Watching("SN00000043") {
		log.Fatal("SN00000043 watched")
	}
	sample := []byte(`{"device_id":"SN00000042","owner":{"email":"ops@example.org","site":"north"},"readings":[{"gps":"52.5,13.4","w":1200},{"gps":"52.6,13.5","w":800}],"power_w":2000}`)
	at2 := at.Add(500 * time.Millisecond)
	must(h.MarkTime(ctx, hook.Store, "SN00000042", typ, at2, hook.WithPayload(sample)))
	must(h.MarkTime(ctx, hook.Store, "SN00000043", typ, at2, hook.WithPayloadFunc(func() []byte {
		log.Fatal("the payload of a device not watched was built")
		return nil
	})))
	// A reason goes only with a drop mark.
	must(h.Mark(ctx, hook.Receive, "dev-00042", 1684, hook.WithReason("not sent")))
	must(h.Mark(ctx, hook.Drop, "dev-00042", 1685, hook.WithReason("humidity_percent 140 is outside 0 to 100")))
	must(h.Mark(ctx, hook.Route, "dev-00042", 1686))
	day := time.Date(2026, 11, 18, 0, 0, 0, 0, time.UTC)
	must(h.MarkWindow(ctx, hook.Window{Op: "delta", Key: "100042", Start: day, End: day.AddDate(0, 0, 1),
		InputHop: "hook:series.stored", Inputs: 276, Devices: []string{"assetId:100042"}, Output: `{"total_kwh":4.2}`}))
	must(h.Close(ctx))
}
