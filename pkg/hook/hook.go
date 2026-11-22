// Package hook lets a service in the pipeline say that it stored or served
// a reading, for hops no tap can watch from outside, such as a database
// write or an HTTP response.
//
// A hook sends the same hop events a tap does, keyed by the same derived
// journey ID, to Hopwake's collector:
//
//	h, err := hook.New(ctx, hook.Config{Tenant: "reference", Hop: "hook:recorder.stored"})
//	...
//	h.Mark(ctx, hook.Store, device, seq)
//
// When Hopwake is not running, marks are dropped quietly; the service is
// never slowed or stopped by its hook. A reading is marked served only the
// first time, however often it is asked for.
//
// Hooks in other languages follow the same contract; see docs/hooks.md.
package hook

import (
	"context"
	"errors"
	"os"
	"sync"
	"time"

	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"

	"github.com/psardana/hopwake/internal/alias"
	"github.com/psardana/hopwake/internal/capture"
	"github.com/psardana/hopwake/internal/hop"
	"github.com/psardana/hopwake/internal/journey"
)

// What a hook can say happened to a reading.
const (
	Store = hop.OpStore
	Serve = hop.OpServe
	// Receive: the service took the reading in, such as an ingest service
	// that accepted a device's request.
	Receive = hop.OpReceive
	// Route: the service passed the reading on, and where it went
	// acknowledged it, such as a worker whose publish a stream confirmed.
	Route = hop.OpRoute
	// Drop: the service refused or lost the reading; say why with WithReason.
	Drop = hop.OpDrop
)

// Config says where marks go and what they are called.
type Config struct {
	Tenant   string // as in the rules file; default $HOPWAKE_TENANT
	Hop      string // the hop name, matching a hook source: "hook:" + match
	Endpoint string // Hopwake's OTLP/HTTP endpoint; default $HOPWAKE_OTLP_ENDPOINT, else http://localhost:4318
	Service  string // the service name on the spans; default the hop name
	// TimePrecision must match the rules file's time_precision, so marks
	// made by time agree with the taps' journey IDs.
	TimePrecision time.Duration
	// Aliases is the journey service's base URL, for marks made under an
	// alias such as an asset ID (see MarkTimeAlias); default $HOPWAKE_API.
	Aliases string
}

// Hook sends marks for one hop.
type Hook struct {
	cfg     Config
	tp      *sdktrace.TracerProvider
	rec     *hop.Recorder
	aliases *alias.Resolver
	capture *capture.List // watched devices and the redact list, for payload samples

	mu     sync.Mutex
	served map[string]struct{} // journey IDs already marked served
}

// servedLimit bounds the memory of served readings; past it the hook
// forgets and starts again, at worst marking a reading served twice.
const servedLimit = 100_000

// firstServe reports whether a serve mark for the journey should be sent.
func (h *Hook) firstServe(op hop.Op, id string) bool {
	if op != Serve {
		return true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.served[id]; ok {
		return false
	}
	if len(h.served) >= servedLimit {
		h.served = map[string]struct{}{}
	}
	h.served[id] = struct{}{}
	return true
}

// New starts a hook. It does not contact Hopwake until the first marks are sent.
func New(ctx context.Context, c Config) (*Hook, error) {
	if c.Tenant == "" {
		c.Tenant = os.Getenv("HOPWAKE_TENANT")
	}
	if c.Tenant == "" || c.Hop == "" {
		return nil, errors.New("hook: tenant and hop are required")
	}
	if c.Endpoint == "" {
		c.Endpoint = os.Getenv("HOPWAKE_OTLP_ENDPOINT")
	}
	if c.Endpoint == "" {
		c.Endpoint = "http://localhost:4318"
	}
	if c.Service == "" {
		c.Service = c.Hop
	}
	opts := []otlptracehttp.Option{otlptracehttp.WithEndpointURL(c.Endpoint + "/v1/traces")}
	if t := os.Getenv("HOPWAKE_TOKEN"); t != "" {
		// The hook's token, with the writer role for its project.
		opts = append(opts, otlptracehttp.WithHeaders(map[string]string{"Authorization": "Bearer " + t}))
	}
	exp, err := otlptracehttp.New(ctx, opts...)
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(
		// A full queue drops marks rather than block the service.
		sdktrace.WithBatcher(exp, sdktrace.WithMaxQueueSize(65536)),
		sdktrace.WithIDGenerator(hop.IDGenerator()),
		sdktrace.WithResource(resource.NewSchemaless(semconv.ServiceName(c.Service))),
	)
	if c.TimePrecision == 0 {
		c.TimePrecision, _ = time.ParseDuration(os.Getenv("HOPWAKE_TIME_PRECISION"))
	}
	h := &Hook{cfg: c, tp: tp, rec: hop.NewRecorder(tp), served: map[string]struct{}{}}
	if c.Aliases == "" {
		c.Aliases = os.Getenv("HOPWAKE_API")
	}
	if c.Aliases != "" {
		h.aliases = alias.NewResolver(context.Background(), c.Aliases, os.Getenv("HOPWAKE_TOKEN"), 5*time.Second)
		h.capture = capture.NewList(context.Background(), c.Aliases, os.Getenv("HOPWAKE_TOKEN"), 5*time.Second)
	}
	return h, nil
}

// Option adds to one mark.
type Option func(*markOpts)

type markOpts struct {
	payload func() []byte
	reason  string
}

// WithReason says why the service dropped the reading (a Drop mark), such as
// "humidity_percent 140 is outside 0 to 100". Hopwake shows it as the reason
// the reading stopped at this hop.
func WithReason(reason string) Option {
	return func(o *markOpts) { o.reason = reason }
}

func reasonOf(op hop.Op, opts []Option) string {
	if op != hop.OpDrop {
		return ""
	}
	var o markOpts
	for _, f := range opts {
		f(&o)
	}
	return o.reason
}

// WithPayload hands the hook the reading as the service holds it at this
// hop, as JSON: the row it stored, the response it served. The hook sends
// it only while the device is watched, redacted as the project says;
// otherwise it is ignored.
func WithPayload(payload []byte) Option {
	return func(o *markOpts) { o.payload = func() []byte { return payload } }
}

// WithPayloadFunc is WithPayload for payloads worth building only when the
// device is watched: f is called only then.
func WithPayloadFunc(f func() []byte) Option {
	return func(o *markOpts) { o.payload = f }
}

// Watching reports whether a mark for the device would carry its payload
// now.
func (h *Hook) Watching(device string) bool { return h.capture.Watching(device, time.Now()) }

// sample is the payload to attach to a mark of the device, if any.
func (h *Hook) sample(device string, opts []Option) string {
	var o markOpts
	for _, f := range opts {
		f(&o)
	}
	if o.payload == nil || !h.Watching(device) {
		return ""
	}
	p, _ := h.capture.Prepare(device, o.payload(), time.Now())
	return p
}

// Mark says what happened to one reading, now.
func (h *Hook) Mark(ctx context.Context, op hop.Op, device string, seq uint64, opts ...Option) error {
	return h.MarkBoot(ctx, op, device, "", seq, opts...)
}

// MarkBoot is Mark for sources that name a boot field.
func (h *Hook) MarkBoot(ctx context.Context, op hop.Op, device, boot string, seq uint64, opts ...Option) error {
	k := journey.Key{Tenant: h.cfg.Tenant, Device: device, Boot: boot, Seq: seq}
	if !h.firstServe(op, k.ID()) {
		return nil
	}
	return h.rec.Record(ctx, hop.Event{
		JourneyID:   k.ID(),
		Tenant:      h.cfg.Tenant,
		Device:      device,
		Seq:         seq,
		Hop:         h.cfg.Hop,
		System:      "hook",
		Op:          op,
		Correlation: hop.Derived,
		At:          time.Now(),
		Payload:     h.sample(device, opts),
		Reason:      reasonOf(op, opts),
	})
}

// MarkTime is Mark for readings that carry no sequence number: they are
// known by their device, message type and the time the device gave them,
// exactly as a tap derives their journey ID.
func (h *Hook) MarkTime(ctx context.Context, op hop.Op, device, messageType string, at time.Time, opts ...Option) error {
	return h.markTime(ctx, op, device, "", messageType, at, opts)
}

// MarkTimeTeach is MarkTime at a hop that knows both the device and another
// name it goes by further down, such as the asset ID a store keys it by.
// Hopwake learns the pair, so later hops can mark readings under the alias.
func (h *Hook) MarkTimeTeach(ctx context.Context, op hop.Op, device, aliasKind, aliasValue, messageType string, at time.Time, opts ...Option) error {
	return h.markTime(ctx, op, device, alias.Format(aliasKind, aliasValue), messageType, at, opts)
}

// ErrUnknownAlias means Hopwake has not learned which device an alias names.
var ErrUnknownAlias = errors.New("hook: unknown alias")

// MarkTimeAlias is MarkTime for a hop that knows the device only by an alias,
// such as an asset ID. The hook resolves it to the device through the pairs
// Hopwake learned upstream.
func (h *Hook) MarkTimeAlias(ctx context.Context, op hop.Op, aliasKind, aliasValue, messageType string, at time.Time, opts ...Option) error {
	if h.aliases == nil {
		return ErrUnknownAlias
	}
	device, ok := h.aliases.Device(aliasKind, aliasValue)
	if !ok {
		return ErrUnknownAlias
	}
	return h.markTime(ctx, op, device, alias.Format(aliasKind, aliasValue), messageType, at, opts)
}

func (h *Hook) markTime(ctx context.Context, op hop.Op, device, aliasOf, messageType string, at time.Time, opts []Option) error {
	k := journey.Key{Tenant: h.cfg.Tenant, Device: device, Type: messageType, Time: journey.FormatTime(at, h.cfg.TimePrecision)}
	if !h.firstServe(op, k.ID()) {
		return nil
	}
	return h.rec.Record(ctx, hop.Event{
		JourneyID:   k.ID(),
		Tenant:      h.cfg.Tenant,
		Device:      device,
		Hop:         h.cfg.Hop,
		System:      "hook",
		Op:          op,
		Correlation: hop.Derived,
		At:          time.Now(),
		MessageType: messageType,
		Alias:       aliasOf,
		Payload:     h.sample(device, opts),
		Reason:      reasonOf(op, opts),
	})
}

// Window is one aggregated output a job made, and what it was built from.
type Window struct {
	Op         string    // sum, delta, avg, median, ...
	Key        string    // what the output is grouped by, e.g. a system and a day
	Start, End time.Time // the window
	InputHop   string    // the hop its inputs were read at, e.g. "hook:series.stored"
	Inputs     int       // how many readings went in
	// Devices are the devices whose readings went in, by ID or as an alias
	// ("assetId:100046") when the job knows them by another name.
	Devices []string
	Output  string // the output, short (cut at 2 KB)
}

// MarkWindow says the job produced one aggregated output. Mark a window
// again when late readings change it: the newest mark counts.
func (h *Hook) MarkWindow(ctx context.Context, w Window) error {
	return h.rec.RecordWindow(ctx, hop.Window{
		Tenant: h.cfg.Tenant, Hop: h.cfg.Hop, Op: w.Op, Key: w.Key, Start: w.Start, End: w.End,
		InputHop: w.InputHop, Inputs: w.Inputs, Devices: w.Devices, DeviceCount: len(w.Devices), Output: w.Output,
	})
}

// Close sends what is queued and stops the hook.
func (h *Hook) Close(ctx context.Context) error { return h.tp.Shutdown(ctx) }
