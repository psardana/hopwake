package journey

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/psardana/hopwake/internal/mapping"
)

// Config says, per source, where a hop finds the device and the sequence
// number of a message. It is read from YAML:
//
//	tenant: reference
//	sources:
//	  - name: raw readings
//	    kind: mqtt
//	    match: plant/+/+/telemetry
//	    device_from_topic: plant/+/{device}/telemetry
//	    seq_field: seq
//	  - name: normalised readings
//	    kind: kafka
//	    match: telemetry.normalized
//	    device_field: device
//	    seq_field: seq
//	route:
//	  - hop: mqtt:plant/+/+/telemetry
//	  - hop: kafka:telemetry.normalized
//	    via: normaliser
//
// Route lists the hops a reading should pass, in order, by HopName. A step
// may name the service that carries readings to it from the step before
// (via), so a stop between two hops can be reported as a stop at that
// service. A step may also be written as just the hop name.
type Config struct {
	Tenant  string   `yaml:"tenant"`
	Sources []Source `yaml:"sources"`
	Route   []Step   `yaml:"route"`
	// Routes are routes chosen by message type, for sources that name each
	// message's type (see Source.Proto). A message follows every route one of
	// whose type prefixes matches its type; Route, if set, is the route for
	// messages no typed route covers.
	Routes []TypedRoute `yaml:"routes"`
	// IgnoreTypes are type prefixes the pipeline sends that no route follows
	// on purpose, such as Sparkplug births: they are not reported as types
	// that match no route.
	IgnoreTypes []string `yaml:"ignore_types"`
	// TimePrecision rounds a reading's own time down before it becomes part
	// of a journey ID, so hops that keep the time less precisely (a store
	// that keeps whole seconds) still agree. Zero keeps it as given.
	TimePrecision time.Duration `yaml:"time_precision"`
	// Spans maps spans from services that already trace onto hops, when they
	// carry the device and sequence number as attributes.
	Spans []SpanRule `yaml:"spans"`
	// Redact lists dotted field paths whose values a tap replaces before it
	// sends the payload of a watched device anywhere.
	Redact []string `yaml:"redact"`

	// ProfileFiles are device-kind profiles (see Profile), relative to the
	// rules file. Devices assigns them to devices by ID pattern.
	ProfileFiles []string     `yaml:"profiles"`
	Devices      []DeviceKind `yaml:"devices"`

	// Alerts tells people when a device stops; nil sends nothing.
	Alerts *Alerts `yaml:"alerts"`

	// Groups name where readings say which group a device belongs to, such
	// as its plant or site: a label beside the device, never part of the
	// journey ID. The fleet can be seen by group, and a group whose devices
	// fail together gets one verdict and one alert.
	Groups []Group `yaml:"groups"`

	Dir      string              `yaml:"-"` // the rules file's directory; schema paths are relative to it
	profiles map[string]*Profile // by name, base included
}

// SpanRule says which spans from an instrumented service stand for a hop.
type SpanRule struct {
	Name       string `yaml:"name"`
	Service    string `yaml:"service"`     // resource service.name
	Span       string `yaml:"span"`        // span name; empty matches any span of the service
	DeviceAttr string `yaml:"device_attr"` // attribute holding the device
	SeqAttr    string `yaml:"seq_attr"`    // attribute holding the sequence number
	BootAttr   string `yaml:"boot_attr"`   // optional, like boot_field on sources
	Hop        string `yaml:"hop"`         // the hop name: "span:" and a name
}

// SpanRule returns the rule for a span, if any matches.
func (c *Config) SpanRule(service, span string) (SpanRule, bool) {
	for _, r := range c.Spans {
		if r.Service == service && (r.Span == "" || r.Span == span) {
			return r, true
		}
	}
	return SpanRule{}, false
}

// TypedRoute is a route for messages whose type starts with one of Types,
// compared by dotted components ("telemetry.measurements" matches
// "telemetry.measurements.BasicMeasurement" but not "telemetry.measurementsX").
type TypedRoute struct {
	Name  string   `yaml:"name"`
	Types []string `yaml:"types"` // empty: every type (the untyped route)
	Steps []Step   `yaml:"steps"`
	// Color is the channel's color in the journey view, "#rrggbb";
	// optional, routes without one take a color by their order.
	Color string `yaml:"color"`
}

// Labels maps each hop that has a label to it.
func (r TypedRoute) Labels() map[string]string {
	out := map[string]string{}
	for _, s := range r.Steps {
		if s.Label != "" {
			out[s.Hop] = s.Label
		}
	}
	return out
}

// Hops returns the route's hop names in order.
func (r TypedRoute) Hops() []string {
	out := make([]string, len(r.Steps))
	for i, s := range r.Steps {
		out[i] = s.Hop
	}
	return out
}

// RequiredHops returns the hops every reading on the route should reach.
func (r TypedRoute) RequiredHops() []string {
	var out []string
	for _, s := range r.Steps {
		if !s.Optional {
			out = append(out, s.Hop)
		}
	}
	return out
}

// JudgedHops returns the hops a device's readings are judged on: the
// required hops, preceded by the leading optional hops the device reports
// (reported says whether it does).
func (r TypedRoute) JudgedHops(reported func(hop string) bool) []string {
	var out []string
	for _, s := range r.Steps {
		if !s.Optional {
			break
		}
		if reported != nil && reported(s.Hop) {
			out = append(out, s.Hop)
		}
	}
	return append(out, r.RequiredHops()...)
}

// LongestHold is the longest time readings may wait at any hop of any
// route, or 0.
func (c *Config) LongestHold() time.Duration {
	var d time.Duration
	for _, r := range c.AllRoutes() {
		for _, h := range r.Holds() {
			d = max(d, h)
		}
	}
	return d
}

// Holds maps each hop where readings may wait to how long they may.
func (r TypedRoute) Holds() map[string]time.Duration {
	out := map[string]time.Duration{}
	for _, s := range r.Steps {
		if s.Holds > 0 {
			out[s.Hop] = s.Holds
		}
	}
	return out
}

// Late is how much longer than the grace readings may take on a route
// before they are judged: the most any of its hops is late by design. That is
// a step's takes, plus, for a hop a store source reads, how often the tap
// asks the store and how long it waits (every + lag), since the tap sees a
// row only that long after it arrived.
func (c *Config) Late(rt TypedRoute) time.Duration {
	var most time.Duration
	for _, st := range rt.Steps {
		d := st.Takes
		for _, src := range c.Sources {
			if src.Store != nil && src.HopName() == st.Hop {
				every, lag := src.Store.Interval()
				d += every + lag
			}
		}
		most = max(most, d)
	}
	return most
}

// Optional returns the route's optional hops.
func (r TypedRoute) Optional() []string {
	out := []string{}
	for _, s := range r.Steps {
		if s.Optional {
			out = append(out, s.Hop)
		}
	}
	return out
}

// Covers reports whether the route is for messages of type t.
func (r TypedRoute) Covers(t string) bool {
	if len(r.Types) == 0 {
		return true
	}
	for _, p := range r.Types {
		if t == p || strings.HasPrefix(t, p+".") {
			return true
		}
	}
	return false
}

// Ignored says whether no route follows type t on purpose (IgnoreTypes).
func (c *Config) Ignored(t string) bool {
	return TypedRoute{Types: c.IgnoreTypes}.Covers(t) && len(c.IgnoreTypes) > 0
}

// AllRoutes returns every route: the typed ones, then the untyped one if set.
func (c *Config) AllRoutes() []TypedRoute {
	out := append([]TypedRoute(nil), c.Routes...)
	if len(c.Route) > 0 {
		out = append(out, TypedRoute{Name: "all", Steps: c.Route})
	}
	return out
}

// RoutesFor returns the routes a message of type t follows: every typed route
// that covers it, or else the untyped route. An empty type (a source that
// names no type) follows the untyped route, or every typed route if there is
// none.
func (c *Config) RoutesFor(t string) []TypedRoute {
	var out []TypedRoute
	if t != "" {
		for _, r := range c.Routes {
			if len(r.Types) > 0 && r.Covers(t) {
				out = append(out, r)
			}
		}
	}
	if len(out) == 0 && len(c.Route) > 0 {
		return []TypedRoute{{Name: "all", Steps: c.Route}}
	}
	if len(out) == 0 && t == "" {
		return c.Routes
	}
	return out
}

// primary is the route the single-route views use: the untyped route, or the
// first typed one.
func (c *Config) primary() []Step {
	if len(c.Route) > 0 {
		return c.Route
	}
	if len(c.Routes) > 0 {
		return c.Routes[0].Steps
	}
	return nil
}

// allSteps lists the steps of every route, for lookups by hop.
func (c *Config) allSteps() []Step {
	var out []Step
	for _, r := range c.AllRoutes() {
		out = append(out, r.Steps...)
	}
	return out
}

// Step is one hop of the route.
type Step struct {
	Hop string `yaml:"hop"`
	Via string `yaml:"via"` // the service between the previous hop and this one; optional
	// Label is the hop's name in the journey view, in plain words
	// ("Measurements topic"); optional, the view shortens the hop name
	// without one.
	Label string `yaml:"label"`
	// Mapping is how the service maps fields from the previous hop, as a
	// person confirmed it: output field → "input", "input + 273.15", ...
	Mapping map[string]string `yaml:"mapping"`
	// Optional steps at the end of a route happen only on demand, such as
	// serving a reading to someone who asks for it. They are shown when they
	// happen but never make a verdict. Optional steps at the start are hops
	// only some devices report, such as a device marking its own sends: a
	// device is judged from them once it has reported one.
	Optional bool `yaml:"optional"`
	// Holds is how long readings may wait at this hop before they go on,
	// as at an edge gateway that keeps them while its uplink is down.
	// Readings waiting here are held, not lost, until this much time has
	// passed; once they go on, the wait is told as late.
	Holds time.Duration `yaml:"holds"`
	// Takes is how much longer than usual readings may take to reach this
	// hop, as at a store that takes them in in batches.
	Takes time.Duration `yaml:"takes"`
}

// RequiredHops returns the hops every reading should reach, in order.
func (c *Config) RequiredHops() []string {
	var out []string
	for _, s := range c.primary() {
		if !s.Optional {
			out = append(out, s.Hop)
		}
	}
	return out
}

// Mapping returns the confirmed mapping into hop, parsed; nil if none.
func (c *Config) Mapping(hop string) map[string]mapping.Expr {
	for _, s := range c.allSteps() {
		if s.Hop == hop && len(s.Mapping) > 0 {
			return s.parsedMapping()
		}
	}
	return nil
}

// Mapping returns the confirmed mapping into hop on this route, parsed; nil
// if none. Channels sharing a hop can map different fields into it.
func (r TypedRoute) Mapping(hop string) map[string]mapping.Expr {
	for _, s := range r.Steps {
		if s.Hop == hop && len(s.Mapping) > 0 {
			return s.parsedMapping()
		}
	}
	return nil
}

func (s Step) parsedMapping() map[string]mapping.Expr {
	out := map[string]mapping.Expr{}
	for f, x := range s.Mapping {
		if e, err := mapping.ParseExpr(x); err == nil {
			out[f] = e
		}
	}
	return out
}

// UnmarshalYAML accepts a step as a plain hop name or as a mapping.
func (s *Step) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		s.Hop = n.Value
		return nil
	}
	type plain Step
	var p plain
	if err := n.Decode(&p); err != nil {
		return err
	}
	*s = Step(p)
	return nil
}

// Hops returns the route's hop names in order.
func (c *Config) Hops() []string {
	steps := c.primary()
	out := make([]string, len(steps))
	for i, s := range steps {
		out[i] = s.Hop
	}
	return out
}

// Via returns the service that carries readings to hop, if the route names one.
func (c *Config) Via(hop string) string {
	for _, s := range c.allSteps() {
		if s.Hop == hop && s.Via != "" {
			return s.Via
		}
	}
	return ""
}

// HopName is how hop events name the place a source is read: kind, a colon,
// then the match, e.g. "kafka:telemetry.raw".
func (s Source) HopName() string { return s.Kind + ":" + s.Match }

// Verify is how a group source checks its sink's store: a read-only
// Postgres connection string from the environment, and a query that returns
// a row when the reading is there, given the device ($1) and its sequence
// number ($2).
type Verify struct {
	PostgresEnv string `yaml:"postgres_env"`
	Query       string `yaml:"query"`
}

// DroppedHop is where the last sightings keep a hook's drop marks (a reading
// the service refused or lost), apart from the readings it took: hop#dropped.
func DroppedHop(hop string) string { return hop + "#dropped" }

// UnwrittenHop is where the tap records readings a group committed past that
// its store does not have (verify): beside the group's hop, the way a
// dead-letter topic is, so they never count as having reached it.
func UnwrittenHop(groupHop string) string { return groupHop + "#unwritten" }

// UnnumberedHop is where the tap records readings it took in at a hop but
// could not number, such as a sequence field holding an object after a
// gateway changed its encoding: beside the hop, so they never count as
// readings that reached it, with why in their reason.
func UnnumberedHop(hop string) string { return hop + unnumbered }

const unnumbered = "#unnumbered"

// NumberedHop is the hop an UnnumberedHop sits beside, and whether h is one.
func NumberedHop(h string) (string, bool) { return strings.CutSuffix(h, unnumbered) }

// Rejecting maps each hop that refuses readings to the route hop they then
// never reach: dead-letter sources, and the unwritten hop of each group
// source that checks its store.
func (c *Config) Rejecting() map[string]string {
	out := map[string]string{}
	for _, s := range c.Sources {
		if s.Kind == "hook" {
			out[DroppedHop(s.HopName())] = s.HopName()
		}
	}
	for _, dl := range c.DeadLetters() {
		out[dl.HopName()] = dl.Rejects
	}
	for _, s := range c.Sources {
		if s.Kind == "group" && s.Verify != nil {
			out[UnwrittenHop(s.HopName())] = s.HopName()
		}
	}
	return out
}

// TeachAlias is a source's teach_alias: the alias kind, such as devAddr, and
// the field of the reading that holds it.
type TeachAlias struct {
	Kind  string `yaml:"kind"`
	Field string `yaml:"field"`
}

// Taught is the alias pair a source with teach_alias reads from a reading's
// JSON, as kind:value, or "" when it has none.
func (s Source) Taught(body []byte) string {
	if s.TeachAlias == nil || len(body) == 0 {
		return ""
	}
	d := json.NewDecoder(bytes.NewReader(body))
	d.UseNumber()
	var doc any
	if d.Decode(&doc) != nil {
		return ""
	}
	v, ok := Lookup(doc, s.TeachAlias.Field)
	if !ok {
		return ""
	}
	if text := scalar(v); text != "" {
		return s.TeachAlias.Kind + ":" + text
	}
	return ""
}

// Group says where a reading names a group its device belongs to: a level of
// its topic or subject ({group} in FromTopic, written like the source's
// topic), or a field of its payload.
type Group struct {
	Name      string      `yaml:"name"`
	FromTopic string      `yaml:"from_topic"`
	Field     string      `yaml:"field"`
	AlertWhen *GroupAlert `yaml:"alert_when"`
}

// GroupAlert says when a group's devices count as failing together: at least
// Share of the group's devices, and at least MinDevices of them, stopped or
// silent at the same place, starting within Within of each other.
type GroupAlert struct {
	Share      float64       `yaml:"share"`
	MinDevices int           `yaml:"min_devices"`
	Within     time.Duration `yaml:"within"`
}

// When returns the group's alert rule with its defaults: 80% of the group,
// at least 20 devices, within 5 minutes.
func (g Group) When() GroupAlert {
	w := GroupAlert{Share: 0.8, MinDevices: 20, Within: 5 * time.Minute}
	if a := g.AlertWhen; a != nil {
		if a.Share > 0 {
			w.Share = a.Share
		}
		if a.MinDevices > 0 {
			w.MinDevices = a.MinDevices
		}
		if a.Within > 0 {
			w.Within = a.Within
		}
	}
	return w
}

// GroupOf finds the group a reading names: from its topic (a NATS subject
// when subject is set), else from its payload's fields (lookup). "" when it
// names none.
func (g Group) GroupOf(topic string, subject bool, lookup func(path string) (any, bool)) string {
	if g.FromTopic != "" {
		pat := strings.Replace(g.FromTopic, "{group}", "{device}", 1)
		v, ok := deviceFromTopic(pat, topic)
		if subject {
			v, ok = deviceFromSubject(pat, topic)
		}
		if ok {
			return v
		}
		return ""
	}
	if g.Field != "" && lookup != nil {
		if v, ok := lookup(g.Field); ok {
			switch x := v.(type) {
			case string:
				return x
			case json.Number:
				return x.String()
			case float64:
				return strconv.FormatFloat(x, 'f', -1, 64)
			}
		}
	}
	return ""
}

// Source is one kind of message a tap reads.
type Source struct {
	Name            string `yaml:"name"`
	Kind            string `yaml:"kind"`  // "mqtt", "kafka", "kinesis", "eventhub", "rabbitmq", "nats", "jetstream", "pubsub", "hook", "device" or "group"
	Match           string `yaml:"match"` // MQTT topic filter, Kafka topic name, Kinesis stream, the event hub's name in the hop (eventhub), RabbitMQ exchange, NATS subject (nats), JetStream stream (jetstream), Pub/Sub topic ID (pubsub), or the name of a hook or device hop
	Topic           string `yaml:"topic"` // device sources: the MQTT topic filter device marks arrive on; group sources: the Kafka topic the group reads
	DeviceFromTopic string `yaml:"device_from_topic"`
	DeviceField     string `yaml:"device_field"`
	SeqField        string `yaml:"seq_field"`
	BootField       string `yaml:"boot_field"` // optional; every source of a route must agree on it

	// A dead-letter source holds readings a service rejected. Rejects names
	// the route hop those readings never reached, and ReasonHeader the Kafka
	// header that says why.
	Role         string `yaml:"role"` // empty, "dead-letter" or "aggregate"
	Rejects      string `yaml:"rejects"`
	ReasonHeader string `yaml:"reason_header"`

	// Schema is a JSON Schema file the source's payloads are declared to
	// follow, relative to the rules file. ValidateEvery checks one reading
	// in N (default 1, every reading).
	Schema        string `yaml:"schema"`
	ValidateEvery int    `yaml:"validate_every"`

	// An aggregate source holds outputs that stand for many readings. Each
	// output carries a window record in the WindowHeader Kafka header.
	WindowHeader string `yaml:"window_header"`

	// Format is the payload format: empty or "json", "protobuf" with Proto,
	// or "registry" with Registry: records in a schema registry's wire
	// format (Avro, Protobuf or JSON Schema), each naming its schema.
	Format   string        `yaml:"format"`
	Proto    *ProtoSpec    `yaml:"proto"`
	Registry *RegistrySpec `yaml:"registry"`
	// TypeFrom is a Kafka header or MQTT 5 user property naming a JSON
	// message's type, where routes go by type (Protobuf names it in proto).
	TypeFrom string `yaml:"type_from"`
	// Where the device, sequence number and boot counter are when they are
	// not in a JSON payload: a Kafka header or MQTT 5 user property, or the
	// Kafka record key.
	DeviceHeader  string `yaml:"device_header"`
	DeviceFromKey bool   `yaml:"device_from_key"`
	// TraceparentFrom is a Kafka header or MQTT 5 user property holding a
	// W3C traceparent the pipeline carries with each message. A message
	// that carries a valid one takes its trace ID as the journey ID
	// (correlation "propagated"); one that does not is derived as usual.
	// Turn it on for every hop of a route or for none, since a carried ID
	// and a derived one never match.
	TraceparentFrom string `yaml:"traceparent_from"`
	SeqFrom         string `yaml:"seq_from"`
	BootFrom        string `yaml:"boot_from"`
	// TimeField is a field holding the message's own timestamp, for sources
	// with no sequence number: the journey ID is then derived from the
	// device, the message type and that time.
	TimeField string `yaml:"time_field"`
	// DeviceAlias says the device found above is an alias of this kind, for
	// example "assetId": Hopwake resolves it to the device from the pairs it
	// learned upstream.
	DeviceAlias string `yaml:"device_alias"`
	// TeachAlias says a field of each reading holds another ID the device
	// goes by: the tap marks the reading with that pair, as a hook's
	// MarkTeach does, so a hop that names the device only by that ID
	// (device_alias) is followed without a hook. A LoRaWAN network server's
	// uplink event, for one, names a device by its DevEUI and its network
	// address.
	TeachAlias *TeachAlias `yaml:"teach_alias"`
	// Binding, on a rabbitmq source, is the routing-key pattern the tap's
	// own queue is bound to the exchange (match) with: "#" (every message)
	// unless set, or a pattern such as "plant.*.telemetry".
	Binding string `yaml:"binding"`
	// Subject, on a jetstream source, is the subject filter the tap reads the
	// stream (match) with: all the stream's subjects unless set.
	Subject string `yaml:"subject"`
	// OPCUA, on an opcua source, is the OPC UA servers and nodes the tap
	// subscribes to, read-only.
	OPCUA *OPCUASpec `yaml:"opcua"`
	// Store, on a store source, is a store the tap asks, read-only, which
	// readings arrived: for stores that take readings by themselves, where no
	// hook fits and no consumer group can be followed.
	Store *StoreSpec `yaml:"store"`
	// Subscription, on a pubsub source, is a subscription made for the tap
	// to read the topic (match) through; unless set, the tap makes one of its
	// own.
	Subscription string `yaml:"subscription"`
	// Verify, on a group source, checks a sink's store before believing its
	// commit: a reading the group committed past counts as written only once
	// the query finds it.
	Verify *Verify `yaml:"verify"`
	// AsType is the message type to count readings as, where the source
	// names none (or a different one) but carries readings that started as
	// that type.
	AsType string `yaml:"as_type"`
}

// OPCUASpec is what the tap reads from OPC UA servers, such as controllers
// behind a gateway: it subscribes to each node on each server (monitored
// items), as a user that may browse, read and subscribe, and never writes.
// Each change of a node's value is a reading, as JSON: {"device", "value",
// "source_time"}, the device being <server>/<node>, so the source's rule
// reads it like any other: device_field: device, and seq_field: value for a
// counter or time_field: source_time.
type OPCUASpec struct {
	Servers     []OPCUAServer `yaml:"servers"`
	Nodes       []string      `yaml:"nodes"`        // node IDs, such as ns=3;s=SlowUInt1
	User        string        `yaml:"user"`         // empty: anonymous
	PasswordEnv string        `yaml:"password_env"` // the environment variable holding the user's password
	Interval    time.Duration `yaml:"interval"`     // how often the server samples each node; 1s unless set
	// Security is none (the default), sign or sign_and_encrypt; with either
	// of the last two, the tap shows the server its application certificate
	// (TAP_OPCUA_CERT and TAP_OPCUA_KEY), which the server must trust.
	Security string `yaml:"security"`
	Policy   string `yaml:"policy"` // Basic256Sha256 (the default), Aes128_Sha256_RsaOaep or Aes256_Sha256_RsaPss
}

// Mode is the OPC UA security mode and policy the source asks for.
func (o *OPCUASpec) Mode() (mode, policy string) {
	switch o.Security {
	case "sign":
		mode = "Sign"
	case "sign_and_encrypt":
		mode = "SignAndEncrypt"
	default:
		return "None", "None"
	}
	if o.Policy == "" {
		return mode, "Basic256Sha256"
	}
	return mode, o.Policy
}

// OPCUAServer is one OPC UA server: the name its devices go by, and its
// endpoint.
type OPCUAServer struct {
	Name     string `yaml:"name"`
	Endpoint string `yaml:"endpoint"` // opc.tcp://host:port
}

// NodeName is the part of a node ID that names it in a device:
// ns=3;s=SlowUInt1 → SlowUInt1, ns=2;i=1001 → 1001.
func NodeName(id string) string {
	if i := strings.LastIndex(id, ";"); i >= 0 {
		id = id[i+1:]
	}
	if j := strings.Index(id, "="); j >= 0 && j <= 2 {
		id = id[j+1:]
	}
	return id
}

// StoreSpec is how the tap asks a store which readings arrived: a read-only
// connection string from the environment, and a query for one window of
// arrival time, written with {from} and {to} where the window's ends go. It
// returns one row per reading, with the columns the source's device_field,
// seq_field or time_field name, and optionally an "at" column: when the row
// arrived.
type StoreSpec struct {
	Driver   string        `yaml:"driver"`   // postgres, sqlserver, adx or bigquery
	DSNEnv   string        `yaml:"dsn_env"`  // the environment variable holding the connection string
	Database string        `yaml:"database"` // adx: the database
	Query    string        `yaml:"query"`
	Every    time.Duration `yaml:"every"` // how often to ask; 30s unless set
	Lag      time.Duration `yaml:"lag"`   // ask only for windows that ended this long ago, so rows still being written count; 30s unless set
}

// Interval returns how often to ask and how far behind, with their defaults.
func (s StoreSpec) Interval() (every, lag time.Duration) {
	every, lag = 30*time.Second, 30*time.Second
	if s.Every > 0 {
		every = s.Every
	}
	if s.Lag > 0 {
		lag = s.Lag
	}
	return every, lag
}

// ProtoSpec says how to decode a Protobuf source.
type ProtoSpec struct {
	Path     string `yaml:"path"`      // directory of .proto files, relative to the rules file
	TypeFrom string `yaml:"type_from"` // header or MQTT 5 user property naming each message's full type
	Type     string `yaml:"type"`      // or one fixed type for every message
}

// RegistrySpec says where a source's schemas are. The tap reads them with
// read-only access, once per schema ID.
type RegistrySpec struct {
	URL         string `yaml:"url"`
	User        string `yaml:"user"`
	PasswordEnv string `yaml:"password_env"` // the environment variable holding the password
}

// Password reads the registry password from PasswordEnv; "" when none is set.
func (r *RegistrySpec) Password() string {
	if r.PasswordEnv == "" {
		return ""
	}
	return os.Getenv(r.PasswordEnv)
}

// ProtoPath returns the source's .proto directory, resolved against the rules
// file's directory.
func (c *Config) ProtoPath(s Source) string {
	if s.Proto == nil || s.Proto.Path == "" || filepath.IsAbs(s.Proto.Path) || c.Dir == "" {
		if s.Proto == nil {
			return ""
		}
		return s.Proto.Path
	}
	return filepath.Join(c.Dir, s.Proto.Path)
}

// Aggregate reports whether the source holds aggregated outputs.
func (s Source) Aggregate() bool { return s.Role == "aggregate" }

// SchemaPath returns the source's schema file, resolved against the rules
// file's directory, or "" when it declares none.
func (c *Config) SchemaPath(s Source) string {
	if s.Schema == "" || filepath.IsAbs(s.Schema) || c.Dir == "" {
		return s.Schema
	}
	return filepath.Join(c.Dir, s.Schema)
}

// DeadLetter reports whether the source holds rejected readings.
func (s Source) DeadLetter() bool { return s.Role == "dead-letter" }

// DeadLetters returns the dead-letter sources.
func (c *Config) DeadLetters() []Source {
	var out []Source
	for _, s := range c.Sources {
		if s.DeadLetter() {
			out = append(out, s)
		}
	}
	return out
}

// LoadConfig reads and checks a rules file.
func LoadConfig(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c, err := ParseConfig(b)
	if err != nil {
		return nil, err
	}
	c.Dir = filepath.Dir(path)
	if err := c.loadProfiles(); err != nil {
		return nil, fmt.Errorf("journey rules: %w", err)
	}
	return c, nil
}

// ParseConfig parses and checks rules from YAML.
func ParseConfig(b []byte) (*Config, error) {
	var c Config
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("journey rules: %w", err)
	}
	if err := c.check(); err != nil {
		return nil, fmt.Errorf("journey rules: %w", err)
	}
	if err := c.Alerts.check(); err != nil {
		return nil, fmt.Errorf("journey rules: alerts: %w", err)
	}
	c.profiles = map[string]*Profile{Base.Name: &Base}
	if len(c.ProfileFiles) == 0 {
		// With no profile files, every device kind must be base.
		if err := c.checkKinds(); err != nil {
			return nil, fmt.Errorf("journey rules: %w", err)
		}
	}
	return &c, nil
}

func (c *Config) check() error {
	if c.Tenant == "" {
		return errors.New("tenant is required")
	}
	groupNames := map[string]bool{}
	for i, g := range c.Groups {
		where := fmt.Sprintf("group %d (%s)", i+1, g.Name)
		if !validGroupName(g.Name) || groupNames[g.Name] {
			return fmt.Errorf("%s: a group needs a name of its own: letters, digits, _ and -", where)
		}
		groupNames[g.Name] = true
		if (g.FromTopic == "") == (g.Field == "") {
			return fmt.Errorf("%s: set exactly one of from_topic and field", where)
		}
		if g.FromTopic != "" && strings.Count(g.FromTopic, "{group}") != 1 {
			return fmt.Errorf("%s: from_topic must contain {group} once", where)
		}
		if a := g.AlertWhen; a != nil && (a.Share < 0 || a.Share > 1 || a.MinDevices < 0 || a.Within < 0) {
			return fmt.Errorf("%s: alert_when needs share between 0 and 1, min_devices and within not negative", where)
		}
	}
	if len(c.Sources) == 0 {
		return errors.New("at least one source is required")
	}
	for i, s := range c.Sources {
		where := fmt.Sprintf("source %d (%s)", i+1, s.Name)
		switch s.Kind {
		case "mqtt", "kafka", "kinesis", "eventhub", "rabbitmq", "nats", "jetstream", "pubsub", "store", "opcua", "hook", "device", "group":
		default:
			return fmt.Errorf("%s: kind must be mqtt, kafka, kinesis, eventhub, rabbitmq, nats, jetstream, pubsub, store, opcua, hook, device or group, not %q", where, s.Kind)
		}
		if (s.OPCUA != nil) != (s.Kind == "opcua") {
			return fmt.Errorf("%s: an opcua source, and only an opcua source, needs opcua", where)
		}
		if o := s.OPCUA; o != nil {
			if len(o.Servers) == 0 || len(o.Nodes) == 0 {
				return fmt.Errorf("%s: opcua needs servers and nodes", where)
			}
			seen := map[string]bool{}
			for _, sv := range o.Servers {
				if sv.Name == "" || strings.ContainsAny(sv.Name, "/ ") || seen[sv.Name] || !strings.HasPrefix(sv.Endpoint, "opc.tcp://") {
					return fmt.Errorf("%s: each opcua server needs a name of its own (no / or spaces) and an opc.tcp:// endpoint", where)
				}
				seen[sv.Name] = true
			}
			if (o.User == "") != (o.PasswordEnv == "") {
				return fmt.Errorf("%s: opcua user and password_env go together", where)
			}
			switch o.Security {
			case "", "none", "sign", "sign_and_encrypt":
			default:
				return fmt.Errorf("%s: opcua security must be none, sign or sign_and_encrypt, not %q", where, o.Security)
			}
			switch o.Policy {
			case "", "Basic256Sha256", "Aes128_Sha256_RsaOaep", "Aes256_Sha256_RsaPss":
			default:
				return fmt.Errorf("%s: opcua policy must be Basic256Sha256, Aes128_Sha256_RsaOaep or Aes256_Sha256_RsaPss, not %q", where, o.Policy)
			}
			if o.Policy != "" && (o.Security == "" || o.Security == "none") {
				return fmt.Errorf("%s: an opcua policy needs security: sign or sign_and_encrypt", where)
			}
		}
		if (s.Store != nil) != (s.Kind == "store") {
			return fmt.Errorf("%s: a store source, and only a store source, needs store", where)
		}
		if st := s.Store; st != nil {
			switch st.Driver {
			case "postgres", "sqlserver", "adx", "bigquery":
			default:
				return fmt.Errorf("%s: store.driver must be postgres, sqlserver, adx or bigquery, not %q", where, st.Driver)
			}
			if st.DSNEnv == "" || !strings.Contains(st.Query, "{from}") || !strings.Contains(st.Query, "{to}") {
				return fmt.Errorf("%s: store needs dsn_env and a query with {from} and {to}, the ends of the window of arrival time", where)
			}
			if st.Driver == "adx" && st.Database == "" {
				return fmt.Errorf("%s: an adx store needs its database", where)
			}
			if s.DeviceFromTopic != "" || s.DeviceHeader != "" || s.DeviceFromKey || s.SeqFrom != "" || s.Format != "" || s.Role != "" {
				return fmt.Errorf("%s: a store source names its columns with device_field and seq_field or time_field", where)
			}
		}
		if s.Subscription != "" && s.Kind != "pubsub" {
			return fmt.Errorf("%s: subscription is for pubsub sources", where)
		}
		if s.Subject != "" && s.Kind != "jetstream" {
			return fmt.Errorf("%s: subject is for jetstream sources", where)
		}
		if s.Kind == "nats" && !validSubject(s.Match) {
			return fmt.Errorf("%s: match %q is not a NATS subject (tokens separated by dots, * for one token, > for the rest)", where, s.Match)
		}
		if s.Kind == "jetstream" && (strings.ContainsAny(s.Match, ".*> ") || (s.Subject != "" && !validSubject(s.Subject))) {
			return fmt.Errorf("%s: a jetstream source's match is the stream's name, and subject a NATS subject filter", where)
		}
		if s.Binding != "" && s.Kind != "rabbitmq" {
			return fmt.Errorf("%s: binding is for rabbitmq sources", where)
		}
		if s.Kind == "eventhub" {
			// One tap reads one event hub over AMQP, the one its connection
			// string names (TAP_EVENTHUB); match is the hop's name.
			for _, o := range c.Sources[:i] {
				if o.Kind == "eventhub" {
					return fmt.Errorf("%s: a rules file has at most one eventhub source", where)
				}
			}
		}
		if s.Match == "" {
			return fmt.Errorf("%s: match is required", where)
		}
		if s.Kind == "group" {
			// A consumer group, such as a Kafka Connect sink or a Flink job,
			// that reads a topic the tap reads too: readings reach it when
			// its committed offset passes them.
			if s.Topic == "" {
				return fmt.Errorf("%s: a group source needs the topic the group reads", where)
			}
			read := false
			for _, o := range c.Sources {
				read = read || (o.Kind == "kafka" && o.Match == s.Topic && !o.DeadLetter() && !o.Aggregate())
			}
			if !read {
				return fmt.Errorf("%s: the group reads %q, which no kafka source reads; the tap must read it too", where, s.Topic)
			}
			if s.DeviceField != "" || s.SeqField != "" || s.TimeField != "" || s.Role != "" || s.Schema != "" || s.Format != "" || s.DeviceHeader != "" || s.SeqFrom != "" || s.DeviceFromTopic != "" {
				return fmt.Errorf("%s: a group source takes only a name, match, topic and verify", where)
			}
			if v := s.Verify; v != nil && (v.PostgresEnv == "" || !strings.Contains(v.Query, "$1") || !strings.Contains(v.Query, "$2")) {
				return fmt.Errorf("%s: verify needs postgres_env and a query that takes the device ($1) and the sequence number ($2)", where)
			}
			continue
		}
		if s.Kind == "device" {
			// Devices mark their own sends in small messages on their own
			// MQTT topic; the device is the one the topic names.
			if s.Topic == "" || strings.Count(s.DeviceFromTopic, "{device}") != 1 {
				return fmt.Errorf("%s: a device source needs topic and device_from_topic with {device} once", where)
			}
			if !topicMatches(s.Topic, strings.Replace(s.DeviceFromTopic, "{device}", "x", 1)) {
				return fmt.Errorf("%s: device_from_topic %q does not fit topic %q", where, s.DeviceFromTopic, s.Topic)
			}
			if s.DeviceField != "" || s.SeqField != "" || s.TimeField != "" || s.Role != "" || s.Schema != "" || s.Format != "" || s.DeviceHeader != "" || s.SeqFrom != "" {
				return fmt.Errorf("%s: a device source takes only a name, match, topic and device_from_topic", where)
			}
			continue
		}
		if s.Topic != "" {
			return fmt.Errorf("%s: topic only applies to device sources", where)
		}
		if s.Kind == "hook" {
			// A service in the pipeline marks readings itself, with the device
			// and sequence number it already knows.
			if s.DeviceFromTopic != "" || s.DeviceField != "" || s.SeqField != "" || s.Role != "" || s.Schema != "" {
				return fmt.Errorf("%s: a hook source takes only a name and a match", where)
			}
			continue
		}
		if s.Aggregate() {
			// An aggregate stands for many readings: no device or sequence.
			if s.Kind != "kafka" || s.WindowHeader == "" {
				return fmt.Errorf("%s: an aggregate source must be kafka with a window_header", where)
			}
			if s.DeviceFromTopic != "" || s.DeviceField != "" || s.SeqField != "" || s.Schema != "" {
				return fmt.Errorf("%s: an aggregate source takes no device, seq or schema fields", where)
			}
			continue
		}
		if s.WindowHeader != "" {
			return fmt.Errorf("%s: window_header needs role: aggregate", where)
		}
		if s.Verify != nil {
			return fmt.Errorf("%s: verify is for group sources", where)
		}
		if t := s.TeachAlias; t != nil {
			if t.Kind == "" || t.Field == "" {
				return fmt.Errorf("%s: teach_alias needs a kind and a field", where)
			}
			if s.DeviceAlias != "" {
				return fmt.Errorf("%s: a source that names the device by an alias (device_alias) cannot teach one", where)
			}
		}
		if s.Format == "lorawan" && s.Kind != "mqtt" {
			return fmt.Errorf("%s: format lorawan reads a gateway bridge's MQTT topics", where)
		}
		if s.Format == "sparkplug" {
			// The Sparkplug B namespace names the device (group/edge[/device])
			// and the message type, and the payload carries the time.
			if s.Kind != "mqtt" {
				return fmt.Errorf("%s: format sparkplug reads MQTT topics", where)
			}
			if s.DeviceFromTopic != "" || s.DeviceField != "" || s.DeviceHeader != "" || s.DeviceFromKey || s.SeqField != "" || s.SeqFrom != "" || s.TimeField != "" || s.BootField != "" || s.BootFrom != "" || s.Proto != nil || s.Registry != nil || s.TypeFrom != "" {
				return fmt.Errorf("%s: format sparkplug takes the device, type and time from the Sparkplug namespace and payload; set none of the device, sequence, time, boot, proto or registry fields", where)
			}
			continue
		}
		devices := 0
		for _, set := range []bool{s.DeviceFromTopic != "", s.DeviceField != "", s.DeviceHeader != "", s.DeviceFromKey} {
			if set {
				devices++
			}
		}
		if devices != 1 {
			return fmt.Errorf("%s: set exactly one of device_from_topic, device_field, device_header and device_from_key", where)
		}
		if s.DeviceFromKey && s.Kind != "kafka" && s.Kind != "kinesis" && s.Kind != "rabbitmq" && s.Kind != "pubsub" {
			return fmt.Errorf("%s: device_from_key only applies to kafka, kinesis, rabbitmq and pubsub sources (the record key, the partition key, the routing key, or the ordering key)", where)
		}
		if s.TraceparentFrom != "" && s.Kind != "kafka" && s.Kind != "mqtt" && s.Kind != "nats" && s.Kind != "jetstream" && s.Kind != "pubsub" {
			return fmt.Errorf("%s: traceparent_from reads a Kafka or NATS header, a Pub/Sub attribute or an MQTT 5 user property; %s records carry none", where, s.Kind)
		}
		if s.Kind == "kinesis" && (s.DeviceHeader != "" || s.SeqFrom != "" || s.BootFrom != "" || s.TypeFrom != "" || (s.Proto != nil && s.Proto.TypeFrom != "")) {
			return fmt.Errorf("%s: Kinesis records carry no headers; take the device from the partition key or a field", where)
		}
		if s.Registry != nil && s.Format != "registry" {
			return fmt.Errorf("%s: registry needs format: registry", where)
		}
		switch s.Format {
		case "registry":
			if s.Registry == nil || s.Registry.URL == "" || s.Proto != nil {
				return fmt.Errorf("%s: format registry needs registry.url, and no proto", where)
			}
		case "", "json":
			if s.Proto != nil {
				return fmt.Errorf("%s: proto needs format: protobuf", where)
			}
		}
		if s.TypeFrom != "" && s.Format != "" && s.Format != "json" {
			return fmt.Errorf("%s: type_from is for JSON sources; Protobuf names it in proto, a registry in the schema", where)
		}
		switch s.Format {
		case "", "json", "registry", "lorawan":
		case "protobuf":
			if s.Proto == nil || s.Proto.Path == "" || (s.Proto.TypeFrom == "") == (s.Proto.Type == "") {
				return fmt.Errorf("%s: format protobuf needs proto.path and exactly one of proto.type_from and proto.type", where)
			}
		default:
			return fmt.Errorf("%s: format must be json, protobuf, registry, sparkplug or lorawan, not %q", where, s.Format)
		}
		if s.DeviceFromTopic != "" {
			if s.Kind != "mqtt" && s.Kind != "nats" && s.Kind != "jetstream" {
				return fmt.Errorf("%s: device_from_topic only applies to mqtt sources and NATS subjects (nats, jetstream)", where)
			}
			if strings.Count(s.DeviceFromTopic, "{device}") != 1 {
				return fmt.Errorf("%s: device_from_topic must contain {device} once", where)
			}
		}
		seqs := 0
		for _, set := range []bool{s.SeqField != "", s.SeqFrom != "", s.TimeField != ""} {
			if set {
				seqs++
			}
		}
		if seqs != 1 {
			return fmt.Errorf("%s: set exactly one of seq_field, seq_from and time_field", where)
		}
		if s.BootField != "" && s.BootFrom != "" {
			return fmt.Errorf("%s: set at most one of boot_field and boot_from", where)
		}
		if s.ValidateEvery < 0 {
			return fmt.Errorf("%s: validate_every must be 1 or more", where)
		}
		if s.ValidateEvery > 0 && s.Schema == "" {
			return fmt.Errorf("%s: validate_every needs a schema", where)
		}
		switch s.Role {
		case "":
			if s.Rejects != "" || s.ReasonHeader != "" {
				return fmt.Errorf("%s: rejects and reason_header need role: dead-letter", where)
			}
		case "dead-letter":
			if s.Kind != "kafka" && s.Kind != "rabbitmq" && s.Kind != "nats" && s.Kind != "jetstream" && s.Kind != "pubsub" && s.ReasonHeader != "" {
				return fmt.Errorf("%s: reason_header only applies to kafka, rabbitmq, nats, jetstream and pubsub sources", where)
			}
		default:
			return fmt.Errorf("%s: role must be empty, dead-letter or aggregate, not %q", where, s.Role)
		}
	}
	for i, r := range c.Spans {
		where := fmt.Sprintf("span rule %d (%s)", i+1, r.Name)
		if r.Service == "" || r.DeviceAttr == "" || r.SeqAttr == "" {
			return fmt.Errorf("%s: service, device_attr and seq_attr are required", where)
		}
		if !strings.HasPrefix(r.Hop, "span:") || len(r.Hop) == len("span:") {
			return fmt.Errorf("%s: hop must be \"span:\" and a name, not %q", where, r.Hop)
		}
	}
	known := map[string]bool{}
	for _, s := range c.Sources {
		known[s.HopName()] = true
	}
	for _, r := range c.Spans {
		known[r.Hop] = true
	}
	seen := map[string]bool{}
	names := map[string]bool{}
	for _, r := range c.AllRoutes() {
		where := "route"
		if r.Name != "all" || len(r.Types) > 0 {
			where = fmt.Sprintf("route %q", r.Name)
			if r.Name == "" || names[r.Name] {
				return fmt.Errorf("routes: each typed route needs a unique name")
			}
			names[r.Name] = true
			if len(r.Types) == 0 {
				return fmt.Errorf("%s: types is required (route: is the route for every type)", where)
			}
		}
		if r.Color != "" && !isColor(r.Color) {
			return fmt.Errorf("%s: color %q is not a #rrggbb color", where, r.Color)
		}
		if err := checkSteps(where, r.Steps, known); err != nil {
			return err
		}
		for _, st := range r.Steps {
			seen[st.Hop] = true
		}
	}
	for _, s := range c.Sources {
		if s.Aggregate() && seen[s.HopName()] {
			return fmt.Errorf("route: %q is an aggregate source and cannot be a hop of the route", s.HopName())
		}
	}
	for _, s := range c.DeadLetters() {
		if seen[s.HopName()] {
			return fmt.Errorf("route: %q is a dead-letter source and cannot be a hop of the route", s.HopName())
		}
		i := -1
		for _, r := range c.AllRoutes() {
			for k, st := range r.Steps {
				if st.Hop == s.Rejects && k > i {
					i = k
				}
			}
		}
		if i < 1 {
			return fmt.Errorf("source %s: rejects must name a route hop after the first, not %q", s.Name, s.Rejects)
		}
	}
	return nil
}

// DeviceSources returns the device sources whose marks arrive on topic, and
// the device the topic names.
func (c *Config) DeviceSources(topic string) (srcs []Source, device string) {
	for _, s := range c.Sources {
		if s.Kind != "device" || !topicMatches(s.Topic, topic) {
			continue
		}
		d, ok := deviceFromTopic(s.DeviceFromTopic, topic)
		if !ok || d == "" {
			continue
		}
		srcs, device = append(srcs, s), d
	}
	return srcs, device
}

// Source returns the source a message on a topic belongs to, if any.
func (c *Config) Source(kind, topic string) (Source, bool) {
	for _, s := range c.Sources {
		if s.Kind != kind {
			continue
		}
		if (kind == "mqtt" && topicMatches(s.Match, topic)) || (kind == "nats" && subjectMatches(s.Match, topic)) ||
			((kind == "kafka" || kind == "kinesis" || kind == "eventhub" || kind == "rabbitmq" || kind == "jetstream" || kind == "pubsub" || kind == "store" || kind == "opcua") && s.Match == topic) {
			return s, true
		}
	}
	return Source{}, false
}

// Rule returns the extraction rule for a message on a topic, if a source
// of that kind matches it. The first matching source wins.
// required reports whether any of the steps is required.
func required(steps []Step) bool {
	for _, s := range steps {
		if !s.Optional {
			return true
		}
	}
	return false
}

// isColor reports whether s is a color written as #rrggbb.
func isColor(s string) bool {
	if len(s) != 7 || s[0] != '#' {
		return false
	}
	return strings.Trim(strings.ToLower(s[1:]), "0123456789abcdef") == ""
}

// checkSteps checks one route's steps.
func checkSteps(where string, steps []Step, known map[string]bool) error {
	if len(steps) == 0 {
		return fmt.Errorf("%s: no steps", where)
	}
	if !required(steps) {
		return fmt.Errorf("%s: at least one hop must be required", where)
	}
	seen := map[string]bool{}
	for i, st := range steps {
		h := st.Hop
		// A first hop has nothing before it. Only a hook there may name a
		// via: the service that marks it, which can refuse readings itself.
		if i == 0 && (len(st.Mapping) > 0 || (st.Via != "" && !strings.HasPrefix(h, "hook:"))) {
			return fmt.Errorf("%s: the first hop %q has nothing before it, so it cannot have via or mapping (via only when a hook marks it)", where, h)
		}
		// Optional hops come first (hops only some devices report) or last
		// (hops that happen on demand), around at least one required hop.
		if !st.Optional && i > 0 && steps[i-1].Optional && required(steps[:i]) {
			return fmt.Errorf("%s: %q follows an optional hop; optional hops come first or last", where, h)
		}
		if st.Holds < 0 {
			return fmt.Errorf("%s: %q holds a negative time", where, h)
		}
		if st.Takes < 0 {
			return fmt.Errorf("%s: %q takes a negative time", where, h)
		}
		if st.Holds > 0 && !required(steps[i+1:]) {
			return fmt.Errorf("%s: %q holds readings, but no required hop comes after it for them to go on to", where, h)
		}
		for f, x := range st.Mapping {
			if _, err := mapping.ParseExpr(x); err != nil {
				return fmt.Errorf("%s: %s: %s: %w", where, h, f, err)
			}
		}
		if !known[h] {
			return fmt.Errorf("%s: %q is not a source (use kind:match)", where, h)
		}
		if seen[h] {
			return fmt.Errorf("%s: %q appears twice", where, h)
		}
		seen[h] = true
	}
	return nil
}

func (c *Config) Rule(kind, topic string) (Rule, bool) {
	s, ok := c.Source(kind, topic)
	if !ok {
		return Rule{}, false
	}
	return c.RuleOf(s), true
}

// RuleOf returns a source's extraction rule.
func (c *Config) RuleOf(s Source) Rule {
	return Rule{Tenant: c.Tenant, TopicPattern: s.DeviceFromTopic, Subject: s.Kind == "nats" || s.Kind == "jetstream", DeviceField: s.DeviceField, SeqField: s.SeqField, BootField: s.BootField,
		DeviceHeader: s.DeviceHeader, DeviceFromKey: s.DeviceFromKey, SeqFrom: s.SeqFrom, BootFrom: s.BootFrom, TimeField: s.TimeField,
		TimePrecision: c.TimePrecision}
}

// validGroupName is a group's name: what silences and the API name it by.
func validGroupName(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for _, r := range s {
		if !(r == '_' || r == '-' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z') {
			return false
		}
	}
	return true
}

// subjectMatches applies NATS subject rules: * matches one token, > one or
// more at the end.
func subjectMatches(filter, subject string) bool {
	f := strings.Split(filter, ".")
	t := strings.Split(subject, ".")
	for i, part := range f {
		if part == ">" {
			return len(t) > i
		}
		if i >= len(t) || (part != "*" && part != t[i]) {
			return false
		}
	}
	return len(f) == len(t)
}

// validSubject reports whether s is a NATS subject or subject filter: no
// empty token, no spaces, and > only as the last token.
func validSubject(s string) bool {
	if s == "" || strings.ContainsAny(s, " \t") {
		return false
	}
	toks := strings.Split(s, ".")
	for i, t := range toks {
		if t == "" || (strings.ContainsAny(t, "*>") && len(t) > 1) || (t == ">" && i != len(toks)-1) {
			return false
		}
	}
	return true
}

// topicMatches applies MQTT filter rules: + matches one level, # the rest.
func topicMatches(filter, topic string) bool {
	f := strings.Split(filter, "/")
	t := strings.Split(topic, "/")
	for i, part := range f {
		if part == "#" {
			return true
		}
		if i >= len(t) || (part != "+" && part != t[i]) {
			return false
		}
	}
	return len(f) == len(t)
}
