// Package resolve reads the payloads of one source, whatever their format:
// it names each message's type, turns the payload into JSON with its shape,
// and says what the format itself knows of the reading (its schema version,
// and for some formats its device and time). The tap numbers and records the
// reading the same way afterwards, for every format.
//
// One Resolver per source, built by a Set from the rules file's sources:
//
//	format json (or none)  the payload is JSON; the type from type_from
//	format protobuf        proto-by-type: .proto files, the type from proto
//	format registry        the schema each record names, from a registry
//	format sparkplug       spec: the Sparkplug B namespace and births
//	format lorawan         a LoRaWAN gateway's uplink: the frame header as JSON
package resolve

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/psardana/hopwake/internal/journey"
	"github.com/psardana/hopwake/internal/lorawan"
	"github.com/psardana/hopwake/internal/protodec"
	"github.com/psardana/hopwake/internal/schemareg"
	"github.com/psardana/hopwake/internal/shape"
	"github.com/psardana/hopwake/internal/sparkplug"
)

// Message is one message as a source delivers it.
type Message struct {
	Topic   string
	Payload []byte
	// Header returns a Kafka header or MQTT 5 user property by name; nil
	// where messages carry none.
	Header func(string) string
}

// Result is what a resolver read from one message.
type Result struct {
	// Skip: the message is no reading (such as Sparkplug STATE).
	Skip bool
	// Unreachable: the schema source cannot be reached, so the message
	// cannot be read now; the tap counts it as missed.
	Unreachable error

	Type      string      // the message type, "" where the source names none
	Body      []byte      // the payload as JSON; nil while Lazy
	Shape     shape.Shape // its fields and types
	SchemaRef string      // the schema version it was read with, if any
	Err       string      // why the payload does not decode or fit its schema

	// Lazy: a Protobuf payload, decoded only when needed. The tap numbers
	// the reading from its wire bytes with Decoder and decodes it in full
	// only to record it.
	Lazy    bool
	Decoder *protodec.Decoder

	// Device and TimeMs are set where the format itself names the device
	// and the reading's time (Sparkplug B).
	Device string
	TimeMs uint64
}

// A Resolver reads the messages of one source.
type Resolver interface {
	Resolve(ctx context.Context, m Message) Result
}

// Set holds one resolver per source. Sources that share .proto files, a
// registry or the Sparkplug namespace share the decoder, client or reader.
type Set struct {
	by map[string]Resolver
}

// NewSet builds the resolvers for every source in rules; logf reports what
// it loaded.
func NewSet(rules *journey.Config, logf func(string, ...any)) (*Set, error) {
	set := &Set{by: map[string]Resolver{}}
	decoders := map[string]*protodec.Decoder{}
	registries := map[string]*schemareg.Client{}
	var spark *sparkplug.Reader
	for _, s := range rules.Sources {
		switch s.Format {
		case "protobuf":
			p := rules.ProtoPath(s)
			d := decoders[p]
			if d == nil {
				var err error
				if d, err = protodec.Load(p); err != nil {
					return nil, err
				}
				for f, why := range d.Skipped {
					logf("%s: skipped %s: %s", p, f, why)
				}
				logf("%s: %d message types", p, len(d.Types()))
				decoders[p] = d
			}
			set.by[s.HopName()] = protobuf{dec: d, typ: s.Proto.Type, typeFrom: s.Proto.TypeFrom}
		case "registry":
			c := registries[s.Registry.URL]
			if c == nil {
				c = schemareg.New(s.Registry.URL, s.Registry.User, s.Registry.Password())
				registries[s.Registry.URL] = c
				logf("schemas for %s from the registry at %s", s.HopName(), s.Registry.URL)
			}
			set.by[s.HopName()] = registry{c: c}
		case "sparkplug":
			// Births name the metrics of later data: one reader keeps them
			// for every Sparkplug source.
			if spark == nil {
				spark = sparkplug.NewReader()
			}
			set.by[s.HopName()] = sparkplugB{r: spark}
		case "lorawan":
			set.by[s.HopName()] = loraUplink{}
		case "", "json":
			set.by[s.HopName()] = jsonPayload{typeFrom: s.TypeFrom}
		default:
			return nil, fmt.Errorf("%s: no resolver for format %q", s.HopName(), s.Format)
		}
	}
	return set, nil
}

// For returns the resolver of a source.
func (s *Set) For(src journey.Source) Resolver { return s.by[src.HopName()] }

// jsonPayload: the payload is JSON already (or text that is not, which the
// tap then cannot number).
type jsonPayload struct{ typeFrom string }

func (j jsonPayload) Resolve(_ context.Context, m Message) Result {
	r := Result{Body: m.Payload, Shape: shape.Of(m.Payload)}
	if j.typeFrom != "" && m.Header != nil {
		r.Type = m.Header(j.typeFrom)
	}
	return r
}

// protobuf: proto-by-type, the type fixed or named in a header.
type protobuf struct {
	dec      *protodec.Decoder
	typ      string
	typeFrom string
}

func (p protobuf) Resolve(_ context.Context, m Message) Result {
	r := Result{Body: m.Payload, Type: p.typ, Decoder: p.dec}
	if p.typeFrom != "" && m.Header != nil {
		r.Type = m.Header(p.typeFrom)
	}
	if r.Type == "" {
		r.Err = "no message type in " + p.typeFrom
		return r
	}
	r.Lazy = true
	return r
}

// registry: each record names its schema, read once by ID.
type registry struct{ c *schemareg.Client }

func (g registry) Resolve(ctx context.Context, m Message) Result {
	res, err := g.c.Decode(ctx, m.Payload)
	switch {
	case errors.Is(err, schemareg.ErrUnreachable):
		return Result{Unreachable: err}
	case err != nil:
		return Result{Body: m.Payload, Err: err.Error(), SchemaRef: res.Ref()}
	}
	return Result{Body: res.JSON, Shape: res.Shape, Type: res.Type, SchemaRef: res.Ref()}
}

// sparkplugB: the spec resolver. The namespace names the device and the
// message type, the payload the time, and births the metrics.
type sparkplugB struct{ r *sparkplug.Reader }

func (s sparkplugB) Resolve(_ context.Context, m Message) Result {
	tp, ok := sparkplug.ParseTopic(m.Topic)
	if !ok {
		return Result{Skip: true} // STATE and other non-reading topics
	}
	r := Result{Body: m.Payload, Type: "sparkplug." + tp.Type, Device: tp.ID()}
	msg, err := s.r.Decode(tp, m.Payload)
	switch {
	case err != nil:
		r.Err = err.Error()
	case msg.Timestamp == 0:
		r.Err = "sparkplug: " + tp.Type + " without a timestamp"
	default:
		r.Body, r.Shape, r.TimeMs = msg.JSON(), msg.Shape(), msg.Timestamp
	}
	return r
}

// loraUplink: a LoRaWAN gateway's uplink, as a ChirpStack gateway bridge
// publishes it in JSON. The frame's payload is encrypted; its header names
// the device's network address and frame counter, which become the body the
// source's device_field and seq_field read (devAddr, fCnt). Frames that are no
// data uplink, such as join requests, are no reading.
type loraUplink struct{}

const loraType = "lorawan.uplink"

func (loraUplink) Resolve(_ context.Context, m Message) Result {
	u, err := lorawan.Read(m.Payload)
	switch {
	case errors.Is(err, lorawan.ErrNotData):
		return Result{Skip: true}
	case err != nil:
		return Result{Body: m.Payload, Type: loraType, Err: err.Error()}
	}
	b, _ := json.Marshal(u)
	return Result{Body: b, Shape: shape.Of(b), Type: loraType}
}
