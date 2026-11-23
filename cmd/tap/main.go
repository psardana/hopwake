// Command tap watches MQTT topics and Kafka topics from the outside and emits
// a hop event for every reading it sees.
//
// It never sits in the data path: it subscribes to MQTT like any other client
// and reads Kafka in its own consumer group. Each message's journey ID is
// derived from the device and sequence number found by the rules file, and
// the hop event goes out over OTLP.
//
// Every few seconds it also reports its own health per hop: whether it was
// connected, how many messages it read, how many it had to drop and how far
// behind it was. The journey service uses this so that a reading the tap
// missed is not reported as a reading the pipeline lost.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"maps"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/paho"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kversion"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"

	"github.com/psardana/hopwake/internal/alias"
	"github.com/psardana/hopwake/internal/amqpvalue"
	"github.com/psardana/hopwake/internal/capture"
	"github.com/psardana/hopwake/internal/devmark"
	"github.com/psardana/hopwake/internal/hop"
	"github.com/psardana/hopwake/internal/journey"
	"github.com/psardana/hopwake/internal/resolve"
	"github.com/psardana/hopwake/internal/schema"
	"github.com/psardana/hopwake/internal/shape"
	"github.com/psardana/hopwake/internal/tlsfiles"
)

// health keeps per-hop counts for one reporting interval.
type health struct {
	mu   sync.Mutex
	hops map[string]*hopHealth
}

type hopHealth struct {
	seen, unparsed, missed int
	maxDelay               time.Duration
	totalSeen, totalMissed int
}

func (h *health) get(hopName string) *hopHealth {
	x, ok := h.hops[hopName]
	if !ok {
		x = &hopHealth{}
		h.hops[hopName] = x
	}
	return x
}

func (h *health) saw(hopName string, delay time.Duration, parsed bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	x := h.get(hopName)
	if !parsed {
		x.unparsed++
		return
	}
	x.seen++
	x.totalSeen++
	if delay > x.maxDelay {
		x.maxDelay = delay
	}
}

func (h *health) miss(hopName string) {
	h.mu.Lock()
	x := h.get(hopName)
	x.missed++
	x.totalMissed++
	h.mu.Unlock()
}

// take returns this interval's counts and starts a new interval.
func (h *health) take(hopName string) hopHealth {
	h.mu.Lock()
	defer h.mu.Unlock()
	x := h.get(hopName)
	out := *x
	x.seen, x.unparsed, x.missed, x.maxDelay = 0, 0, 0, 0
	return out
}

// message is one MQTT message waiting for the tap.
type message struct {
	topic   string
	payload []byte
	props   paho.UserProperties // MQTT 5 user properties
	at      time.Time
}

func main() {
	rulesPath := flag.String("rules", env("TAP_RULES", "reference/journey-rules.yaml"), "journey ID rules")
	broker := flag.String("mqtt", env("TAP_MQTT", ""), "MQTT broker URL; empty skips MQTT sources")
	brokers := flag.String("kafka", env("TAP_KAFKA", ""), "Kafka bootstrap servers; empty skips Kafka sources")
	kinesisRegion := flag.String("kinesis-region", env("TAP_KINESIS_REGION", env("AWS_REGION", "")), "AWS region of the Kinesis streams; empty skips Kinesis sources. Credentials come the usual AWS way (environment, profile, role)")
	kinesisEndpoint := flag.String("kinesis-endpoint", env("TAP_KINESIS_ENDPOINT", ""), "Kinesis endpoint URL, for a local stand-in; empty uses AWS's")
	group := flag.String("group", env("TAP_GROUP", "hopwake-tap"), `Kafka consumer group of the tap; "none" reads without one, needing only read rights`)
	every := flag.Duration("health-every", 5*time.Second, "how often the tap reports its own health per hop")
	queue := flag.Int("mqtt-queue", int(envUint("TAP_MQTT_QUEUE", 20000)), "MQTT messages the tap may hold before it drops and counts them")
	groupKeep := flag.Int("group-keep", int(envUint("TAP_GROUP_KEEP", 200000)), "records per Kafka partition the tap keeps for consumer-group hops; a group further behind than this is counted as the tap's own misses")
	sample := flag.Uint64("sample", envUint("TAP_SAMPLE", 1), "send hop events for one reading in N (counters always cover all); watched devices, rejections and schema breaks are always sent")
	countsEvery := flag.Duration("counts-every", 5*time.Second, "how often the tap sends per-device counters")
	control := flag.String("control", env("TAP_CONTROL", ""), "journey service URL to read the watch list from; empty captures no payloads")
	// Reading a production broker and cluster: credentials, TLS, and ways
	// to need no more than read rights.
	mqttUser := flag.String("mqtt-user", env("TAP_MQTT_USER", ""), "MQTT username")
	mqttCA := flag.String("mqtt-ca", env("TAP_MQTT_CA", ""), "PEM file of the CA that signed the broker's certificate, for mqtts:// or ssl:// brokers")
	mqttShare := flag.String("mqtt-share", env("TAP_MQTT_SHARE", ""), "subscribe as a member of this MQTT 5 shared subscription group, so several taps split the messages")
	kafkaSASL := flag.String("kafka-sasl", env("TAP_KAFKA_SASL", ""), "Kafka SASL mechanism: PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512; empty for none")
	kafkaUser := flag.String("kafka-user", env("TAP_KAFKA_USER", ""), "Kafka SASL username")
	kafkaTLS := flag.Bool("kafka-tls", env("TAP_KAFKA_TLS", "") == "true", "connect to Kafka over TLS")
	kafkaMax := flag.String("kafka-max-version", env("TAP_KAFKA_MAX_VERSION", ""), `highest Kafka version to speak, such as "2.4"; empty for the newest the brokers offer (Azure Event Hubs: 2.4)`)
	kafkaCA := flag.String("kafka-ca", env("TAP_KAFKA_CA", ""), "PEM file of the CA that signed the brokers' certificates")
	// Client certificates, for brokers that authenticate clients by TLS
	// (Strimzi users of type tls, Mosquitto with require_certificate).
	mqttCert := flag.String("mqtt-cert", env("TAP_MQTT_CERT", ""), "PEM client certificate for MQTT; needs -mqtt-key")
	mqttKey := flag.String("mqtt-key", env("TAP_MQTT_KEY", ""), "PEM private key of the MQTT client certificate")
	kafkaCert := flag.String("kafka-cert", env("TAP_KAFKA_CERT", ""), "PEM client certificate for Kafka; needs -kafka-key")
	kafkaKey := flag.String("kafka-key", env("TAP_KAFKA_KEY", ""), "PEM private key of the Kafka client certificate")
	flag.Parse()
	if *group == "none" {
		*group = ""
	}
	// Passwords only from the environment, never on the command line.
	mqttPassword, kafkaPassword := os.Getenv("TAP_MQTT_PASSWORD"), os.Getenv("TAP_KAFKA_PASSWORD")

	rules, err := journey.LoadConfig(*rulesPath)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Hop events go to OTEL_EXPORTER_OTLP_ENDPOINT (default http://localhost:4318),
	// with the tap's token.
	var expOpts []otlptracehttp.Option
	if t := os.Getenv("TAP_TOKEN"); t != "" {
		expOpts = append(expOpts, otlptracehttp.WithHeaders(map[string]string{"Authorization": "Bearer " + t}))
	}
	exp, err := otlptracehttp.New(ctx, expOpts...)
	if err != nil {
		log.Fatalf("otlp: %v", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp, sdktrace.WithMaxQueueSize(65536), sdktrace.WithMaxExportBatchSize(4096)),
		sdktrace.WithIDGenerator(hop.IDGenerator()),
		sdktrace.WithResource(resource.NewSchemaless(semconv.ServiceName("hopwake-tap"))),
	)
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tp.Shutdown(c)
	}()
	rec := hop.NewRecorder(tp)
	hl := &health{hops: map[string]*hopHealth{}}
	host, _ := os.Hostname()
	tapID := fmt.Sprintf("%s/%d", host, os.Getpid())

	// Declared schemas, per hop, and a counter for checking one reading in N.
	validators := map[string]*schema.Validator{}
	checked := map[string]*atomic.Uint64{}
	for _, s := range rules.Sources {
		if p := rules.SchemaPath(s); p != "" && !s.DeadLetter() {
			v, err := schema.Load(p)
			if err != nil {
				log.Fatal(err)
			}
			validators[s.HopName()] = v
			checked[s.HopName()] = &atomic.Uint64{}
			log.Printf("%s: checking against %s, one reading in %d", s.HopName(), p, max(s.ValidateEvery, 1))
		}
	}

	watched := &watchList{}
	var aliases *alias.Resolver
	if *control != "" {
		go watched.follow(ctx, strings.TrimRight(*control, "/")+"/api/watches", 5*time.Second)
		aliases = alias.NewResolver(ctx, *control, os.Getenv("TAP_TOKEN"), 5*time.Second)
	}

	ctr := &counters{hops: map[string]map[string]hop.Count{}, from: time.Now()}

	var announced sync.Map // hop + fingerprint → struct{}: shapes whose fields were already sent
	// header returns a message header by name; nil for MQTT.
	// One resolver per source reads its format: JSON, Protobuf by type, a
	// schema registry's records, or Sparkplug B.
	resolvers, err := resolve.NewSet(rules, log.Printf)
	if err != nil {
		log.Fatal(err)
	}
	var registryDownLogged atomic.Int64

	// header returns a Kafka header or MQTT 5 user property by name; key is
	// the Kafka record key.
	// Consumer groups followed on topics the tap reads (group sources): a
	// reading reaches a group when its committed offset passes the record.
	groupTopics := map[string][]string{}
	var groupHops []string
	for _, s := range rules.Sources {
		if s.Kind == "group" {
			groupTopics[s.Match] = append(groupTopics[s.Match], s.Topic)
			groupHops = append(groupHops, s.HopName())
		}
	}
	var groups *groupFollower
	if len(groupTopics) > 0 {
		groups = newGroupFollower(groupTopics, *groupKeep)
	}
	// Sinks whose store the tap checks before believing their commits.
	verifiers := map[string]*verifier{}
	for _, s := range rules.Sources {
		if s.Kind == "group" && s.Verify != nil {
			v, err := newVerifier(ctx, s.HopName(), s.Verify)
			if err != nil {
				log.Printf("%s: not checking the store: %v", s.HopName(), err)
				continue
			}
			defer v.pool.Close()
			verifiers[s.HopName()] = v
			log.Printf("%s: checking the store before believing the sink's commits", s.HopName())
		}
	}

	// groupsOf finds the groups a reading names its device in (rules:
	// groups), from its topic or its JSON payload.
	groupsOf := func(topic string, subject bool, body []byte) map[string]string {
		if len(rules.Groups) == 0 {
			return nil
		}
		var doc any
		parsed := false
		lookup := func(path string) (any, bool) {
			if !parsed {
				parsed = true
				if len(body) > 0 {
					dec := json.NewDecoder(bytes.NewReader(body))
					dec.UseNumber()
					_ = dec.Decode(&doc)
				}
			}
			return journey.Lookup(doc, path)
		}
		out := map[string]string{}
		for _, g := range rules.Groups {
			if v := g.GroupOf(topic, subject, lookup); v != "" {
				out[g.Name] = v
			}
		}
		return out
	}

	// observeFrom reads one message of a source: topic is where it was
	// published (an MQTT topic, a NATS subject, a Kafka topic...).
	observeFrom := func(src journey.Source, topic string, payload []byte, header func(string) string, recordKey []byte, delay time.Duration, at *recordAt) {
		kind := src.Kind
		if src.Aggregate() {
			var raw string
			if header != nil {
				raw = header(src.WindowHeader)
			}
			w, err := parseWindow(raw)
			if err != nil {
				hl.saw(src.HopName(), delay, false)
				return
			}
			w.Tenant, w.Hop, w.Output, w.At = rules.Tenant, src.HopName(), string(payload), time.Now()
			// An aggregate's record time is its window's event time, not when it
			// was written, so it says nothing about how far behind the tap is.
			hl.saw(src.HopName(), 0, rec.RecordWindow(ctx, w) == nil)
			return
		}
		// Protobuf payloads are decoded to JSON, so everything after this
		// works the same for every format. A Protobuf reading is first
		// numbered from its wire bytes (lazy), and decoded only when it is
		// recorded or something reads its content: most readings are counted
		// and dropped by sampling, and decoding is the tap's main cost.
		res := resolvers.For(src).Resolve(ctx, resolve.Message{Topic: topic, Payload: payload, Header: header})
		if res.Skip {
			return
		}
		if res.Unreachable != nil {
			// Without its schema a record cannot be numbered; count it as not
			// followed, so tap health shows the gap, and carry on.
			if now := time.Now().Unix(); registryDownLogged.Load() < now-60 {
				registryDownLogged.Store(now)
				log.Printf("%s: %v; readings there are not followed until it is back", src.HopName(), res.Unreachable)
			}
			hl.miss(src.HopName())
			return
		}
		body, msgType, decodeErr, schemaRef, sh := res.Body, res.Type, res.Err, res.SchemaRef, res.Shape
		lazy, decodeType, dec := res.Lazy, res.Type, res.Decoder
		if lazy && src.TeachAlias != nil {
			// Teaching an alias reads a field of the content.
			lazy = false
			if r, derr := dec.Decode(decodeType, payload); derr != nil {
				decodeErr = derr.Error()
			} else {
				body, sh = r.JSON, r.Shape
			}
		}
		rule := rules.RuleOf(src)
		if src.AsType != "" {
			msgType = src.AsType
		}
		meta := journey.Meta{Header: header, Key: recordKey, Type: msgType}
		var key journey.Key
		var err error
		if res.Device != "" {
			// The format names the device; the payload's own time numbers it.
			key = journey.Key{Tenant: rules.Tenant, Device: res.Device, Type: msgType}
			if res.TimeMs != 0 {
				key.Time = journey.FormatTime(time.UnixMilli(int64(res.TimeMs)), rules.TimePrecision)
			}
		} else if lazy {
			var scanned map[string]any
			if scanned, err = dec.Scan(decodeType, payload, rule.Paths()...); err == nil {
				key, err = rule.ExtractFields(topic, scanned, meta)
			}
			if err != nil {
				// Not numbered from the wire bytes alone (a field behind a
				// repeated one, or bad bytes): decode in full, as always.
				lazy = false
				if res, derr := dec.Decode(decodeType, payload); derr != nil {
					decodeErr = derr.Error()
				} else {
					body, sh = res.JSON, res.Shape
				}
				key, err = rule.ExtractMeta(topic, body, meta)
			}
		} else {
			key, err = rule.ExtractMeta(topic, body, meta)
		}
		if decodeErr != "" {
			// A message that does not decode cannot be numbered from its
			// content. Its journey ID comes from the device and the bytes, so
			// the same bad message is one journey at every hop.
			dev, derr := rule.Device(topic, meta)
			if res.Device != "" {
				dev, derr = res.Device, nil
			}
			if derr != nil {
				hl.saw(src.HopName(), delay, false)
				return
			}
			sum := sha256.Sum256(payload)
			key, err = journey.Key{Tenant: rules.Tenant, Device: dev, Type: msgType, Time: "undecodable:" + hex.EncodeToString(sum[:8])}, nil
			sh = shape.New([]shape.Field{{Path: "$", Type: "binary"}})
		}
		if err != nil {
			// A reading from a known device that cannot be numbered, such as
			// a sequence field holding an object after a gateway changed its
			// encoding: recorded beside the hop with why, so it is told
			// apart from a reading the hop never had.
			var un *journey.UnnumberedError
			if errors.As(err, &un) && !src.DeadLetter() {
				sum := sha256.Sum256(payload)
				k := journey.Key{Tenant: rules.Tenant, Device: un.Device, Type: msgType, Time: "unnumbered:" + hex.EncodeToString(sum[:8])}
				side := journey.UnnumberedHop(src.HopName())
				ctr.add(side, k.Device, true)
				ok := true
				if sampled(k.ID(), *sample) || watched.has(k.Device, time.Now()) {
					ok = rec.Record(ctx, hop.Event{JourneyID: k.ID(), Tenant: k.Tenant, Device: k.Device, Hop: side, System: kind,
						Destination: topic, Op: hop.OpError, Reason: un.Why, Bytes: len(payload), At: time.Now(), MessageType: msgType}) == nil
				}
				hl.saw(src.HopName(), delay, ok)
				return
			}
			hl.saw(src.HopName(), delay, false)
			return
		}
		// Downstream of an identity change the device goes by another name;
		// resolve it to the device the upstream hops know.
		aliasOf := ""
		if src.DeviceAlias != "" {
			dev, ok := "", false
			if aliases != nil {
				dev, ok = aliases.Device(src.DeviceAlias, key.Device)
			}
			if !ok {
				hl.saw(src.HopName(), delay, false)
				return
			}
			aliasOf = alias.Format(src.DeviceAlias, key.Device)
			key.Device = dev
		}
		if src.TeachAlias != nil {
			aliasOf = src.Taught(body)
		}
		jid, corr := journeyID(src, key, header)
		if groups != nil {
			if at != nil && !src.DeadLetter() && groups.follows(topic) {
				groups.remember(topic, at.part, readRecord{offset: at.offset, jid: jid, corr: corr, device: key.Device, seq: key.Seq, msgType: msgType})
			}
			if src.DeadLetter() && strings.HasPrefix(src.Rejects, "group:") {
				groups.reject(src.Rejects, jid, time.Now())
			}
		}
		child := ""
		if lazy {
			isWatched := watched.has(key.Device, time.Now())
			needBody := isWatched || validators[src.HopName()] != nil
			if !needBody && !src.DeadLetter() && !sampled(jid, *sample) {
				ctr.add(src.HopName(), key.Device, false)
				hl.saw(src.HopName(), delay, true)
				return
			}
			// Recorded: decode for errors and the shape, and to JSON only when
			// the content is read.
			if needBody {
				if res, derr := dec.Decode(decodeType, payload); derr != nil {
					decodeErr = derr.Error()
				} else {
					body, sh = res.JSON, res.Shape
				}
			} else if s, derr := dec.Check(decodeType, payload); derr != nil {
				decodeErr = derr.Error()
			} else {
				sh = s
			}
			if decodeErr != "" {
				sh = shape.New([]shape.Field{{Path: "$", Type: "binary"}})
			} else if child = rules.ChildOutside(key.Device, msgType, topic, header); child == "" {
				if cf := rules.ChildFields(key.Device, msgType); len(cf) > 0 {
					f, _ := dec.Scan(decodeType, payload, cf...)
					child = journey.ChildFrom(f, cf)
				}
			}
		} else if child = rules.ChildOutside(key.Device, msgType, topic, header); child == "" {
			child = rules.ChildOf(key.Device, msgType, body)
		}
		fields := ""
		if _, done := announced.LoadOrStore(src.HopName()+" "+sh.Fingerprint, struct{}{}); !done {
			fields = sh.String()
		}
		op, reason := hop.OpReceive, ""
		if decodeErr != "" {
			op, reason = hop.OpError, decodeErr
		} else if v := validators[src.HopName()]; v != nil && checked[src.HopName()].Add(1)%uint64(max(src.ValidateEvery, 1)) == 0 {
			if err := v.Check(body); err != nil {
				op, reason = hop.OpError, err.Error()
			}
		}
		if src.DeadLetter() {
			op, reason = hop.OpDrop, "rejected"
			if header != nil && src.ReasonHeader != "" {
				if r := strings.TrimSpace(header(src.ReasonHeader)); r != "" {
					reason = r
				}
			} else if header != nil && src.Kind == "pubsub" {
				// Pub/Sub says no reason, only how often it tried and where.
				if n := header("CloudPubSubDeadLetterSourceDeliveryCount"); n != "" {
					reason = fmt.Sprintf("Pub/Sub gave up after %s deliveries to %s", n, header("CloudPubSubDeadLetterSourceSubscription"))
				}
			}
		}
		ctr.add(src.HopName(), key.Device, op != hop.OpReceive)
		payloadCopy := ""
		isWatched := watched.has(key.Device, time.Now())
		if isWatched {
			payloadCopy, _ = capture.Prepare(body, rules.Redact)
		}
		if op == hop.OpReceive && !isWatched && !sampled(jid, *sample) {
			hl.saw(src.HopName(), delay, true)
			return
		}
		err = rec.Record(ctx, hop.Event{
			JourneyID:   jid,
			Tenant:      key.Tenant,
			Device:      key.Device,
			Seq:         key.Seq,
			Hop:         src.HopName(),
			System:      kind,
			Destination: topic,
			Op:          op,
			Reason:      reason,
			Correlation: corr,
			Bytes:       len(payload),
			At:          time.Now(),
			ShapeFP:     sh.Fingerprint,
			ShapeFields: fields,
			Payload:     payloadCopy,
			MessageType: msgType,
			Alias:       aliasOf,
			Child:       child,
			SchemaRef:   schemaRef,
			Groups:      groupsOf(topic, kind == "nats" || kind == "jetstream", body),
		})
		hl.saw(src.HopName(), delay, err == nil)
	}

	// emitStore marks one reading a store said arrived (store sources), at the
	// time the store says it arrived.
	emitStore := func(src journey.Source, fields map[string]any, at time.Time) {
		// A row is seen up to every + lag after it arrived, by design: only
		// what goes past that is the tap behind.
		every, lag := src.Store.Interval()
		delay := max(time.Since(at)-every-lag, 0)
		key, err := rules.RuleOf(src).ExtractFields("", fields, journey.Meta{})
		if err != nil {
			hl.saw(src.HopName(), 0, false)
			return
		}
		jid := key.ID()
		ctr.add(src.HopName(), key.Device, false)
		body, _ := json.Marshal(fields)
		payloadCopy := ""
		isWatched := watched.has(key.Device, time.Now())
		if isWatched {
			payloadCopy, _ = capture.Prepare(body, rules.Redact)
		}
		if !isWatched && !sampled(jid, *sample) {
			hl.saw(src.HopName(), delay, true)
			return
		}
		err = rec.Record(ctx, hop.Event{JourneyID: jid, Tenant: key.Tenant, Device: key.Device, Seq: key.Seq, Hop: src.HopName(),
			System: "store", Destination: src.Match, Op: hop.OpStore, Correlation: hop.Derived, At: at, Payload: payloadCopy,
			Groups: groupsOf("", false, body)})
		hl.saw(src.HopName(), delay, err == nil)
	}

	observe := func(kind, topic string, payload []byte, header func(string) string, recordKey []byte, delay time.Duration, at *recordAt) {
		if src, ok := rules.Source(kind, topic); ok {
			observeFrom(src, topic, payload, header, recordKey, delay, at)
		}
	}

	// Device marks: what a device says it did, on its own MQTT topic. The
	// device is the one the topic names, so a device can only mark itself.
	deviceMarks := func(topic string, payload []byte, srcs []journey.Source, device string, delay time.Duration) {
		msg, err := devmark.Parse(payload)
		if err != nil {
			hl.saw(srcs[0].HopName(), delay, false)
			return
		}
		if msg.Dropped > 0 {
			log.Printf("%s: the device dropped %d marks it could not keep", device, msg.Dropped)
		}
		for _, m := range msg.Marks {
			var src *journey.Source
			for i := range srcs {
				if srcs[i].Match == m.Hop {
					src = &srcs[i]
				}
			}
			if src == nil {
				hl.saw(srcs[0].HopName(), delay, false)
				continue
			}
			e, err := m.Event(rules.Tenant, device, src.HopName(), rules.TimePrecision, time.Now().Add(-delay))
			if err != nil {
				hl.saw(src.HopName(), delay, false)
				continue
			}
			e.Destination = topic
			e.Bytes = len(payload)
			ctr.add(src.HopName(), device, false)
			if !watched.has(device, time.Now()) && !sampled(e.JourneyID, *sample) {
				hl.saw(src.HopName(), delay, true)
				continue
			}
			hl.saw(src.HopName(), delay, rec.Record(ctx, e) == nil)
		}
	}

	var mqttHops, kafkaHops, kinesisHops, eventHubHops, rabbitHops, natsHops []string
	var rabbitSources []rabbitSource
	var natsCore, natsStreams, pubsubSources, storeSources, opcuaSources []journey.Source
	var pubsubHops []string
	var mqttFilters, kafkaTopics, kinesisStreams []string
	eventHubHop := ""
	for _, s := range rules.Sources {
		switch s.Kind {
		case "device":
			if !slices.Contains(mqttFilters, s.Topic) {
				mqttFilters = append(mqttFilters, s.Topic)
			}
			mqttHops = append(mqttHops, s.HopName())
		case "mqtt":
			mqttFilters = append(mqttFilters, s.Match)
			mqttHops = append(mqttHops, s.HopName())
		case "kafka":
			kafkaTopics = append(kafkaTopics, s.Match)
			kafkaHops = append(kafkaHops, s.HopName())
		case "kinesis":
			kinesisStreams = append(kinesisStreams, s.Match)
			kinesisHops = append(kinesisHops, s.HopName())
		case "eventhub":
			eventHubHop = s.Match
			eventHubHops = append(eventHubHops, s.HopName())
		case "rabbitmq":
			binding := s.Binding
			if binding == "" {
				binding = "#"
			}
			rabbitSources = append(rabbitSources, rabbitSource{exchange: s.Match, binding: binding})
			rabbitHops = append(rabbitHops, s.HopName())
		case "nats":
			natsCore = append(natsCore, s)
			natsHops = append(natsHops, s.HopName())
		case "jetstream":
			natsStreams = append(natsStreams, s)
			natsHops = append(natsHops, s.HopName())
		case "pubsub":
			pubsubSources = append(pubsubSources, s)
			pubsubHops = append(pubsubHops, s.HopName())
		case "store":
			storeSources = append(storeSources, s)
		case "opcua":
			opcuaSources = append(opcuaSources, s)
		}
	}

	var mqttUp, kafkaUp, kinesisUp, eventHubUp, rabbitUp, natsUp, pubsubUp, groupUp, trimLogged atomic.Bool
	mqttDown := map[string]bool{} // hops whose connection dropped during the interval
	var downMu sync.Mutex
	markDown := func(hops []string) {
		downMu.Lock()
		for _, h := range hops {
			mqttDown[h] = true
		}
		downMu.Unlock()
	}

	if *broker != "" && len(mqttFilters) > 0 {
		// MQTT delivers whether or not the tap keeps up. Messages wait in a
		// bounded queue; when it is full the tap drops them and says so.
		inbox := make(chan message, *queue)
		go func() {
			for m := range inbox {
				if srcs, device := rules.DeviceSources(m.topic); len(srcs) > 0 {
					deviceMarks(m.topic, m.payload, srcs, device, time.Since(m.at))
					continue
				}
				props := m.props
				observe("mqtt", m.topic, m.payload, func(name string) string { return props.Get(name) }, nil, time.Since(m.at), nil)
			}
		}()
		u, err := url.Parse(*broker)
		if err != nil {
			log.Fatalf("mqtt: %v", err)
		}
		subs := make([]paho.SubscribeOptions, 0, len(mqttFilters))
		for _, f := range mqttFilters {
			if *mqttShare != "" {
				f = "$share/" + *mqttShare + "/" + f
			}
			subs = append(subs, paho.SubscribeOptions{Topic: f, QoS: 0}) // QoS 0: the tap must never slow the broker down
		}
		tlsCfg, err := tlsfiles.Config(*mqttCA, *mqttCert, *mqttKey)
		if err != nil {
			log.Fatalf("mqtt: %v", err)
		}
		// MQTT 5, so the tap sees user properties such as a message type.
		cm, err := autopaho.NewConnection(ctx, autopaho.ClientConfig{
			ServerUrls:                    []*url.URL{u},
			TlsCfg:                        tlsCfg,
			ConnectUsername:               *mqttUser,
			ConnectPassword:               []byte(mqttPassword),
			KeepAlive:                     30,
			CleanStartOnInitialConnection: true,
			SessionExpiryInterval:         0,
			ReconnectBackoff:              autopaho.NewConstantBackoff(2 * time.Second),
			OnConnectionUp: func(cm *autopaho.ConnectionManager, _ *paho.Connack) {
				go func() {
					ack, err := cm.Subscribe(ctx, &paho.Subscribe{Subscriptions: subs})
					if err != nil {
						log.Printf("mqtt subscribe: %v", err)
						return
					}
					// A broker that refuses a filter (no read right) says so per filter.
					for i, code := range ack.Reasons {
						if code >= 0x80 && i < len(subs) {
							log.Printf("mqtt: the broker refused %s (reason 0x%02x); check the tap's read rights", subs[i].Topic, code)
						}
					}
					mqttUp.Store(true)
					log.Printf("mqtt: watching %s", strings.Join(mqttFilters, ", "))
				}()
			},
			OnConnectionDown: func() bool {
				mqttUp.Store(false)
				markDown(mqttHops)
				return true
			},
			OnConnectError: func(err error) { log.Printf("mqtt: %v", err) },
			ClientConfig: paho.ClientConfig{
				// Unique per tap: in containers every tap is pid 1, and two
				// clients with one ID make the broker drop each in turn.
				ClientID: env("TAP_MQTT_CLIENT_ID", mqttClientID()),
				OnPublishReceived: []func(paho.PublishReceived) (bool, error){func(pr paho.PublishReceived) (bool, error) {
					p := pr.Packet
					var props paho.UserProperties
					if p.Properties != nil {
						props = p.Properties.User
					}
					select {
					case inbox <- message{topic: p.Topic, payload: p.Payload, props: props, at: time.Now()}:
					default:
						if src, ok := rules.Source("mqtt", p.Topic); ok {
							hl.miss(src.HopName())
						} else if srcs, _ := rules.DeviceSources(p.Topic); len(srcs) > 0 {
							hl.miss(srcs[0].HopName())
						}
					}
					return true, nil
				}},
			},
		})
		if err != nil {
			log.Fatalf("mqtt: %v", err)
		}
		defer func() {
			c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = cm.Disconnect(c)
		}()
	}

	var kafkaClient *kgo.Client
	if *brokers != "" && len(kafkaTopics) > 0 {
		opts := []kgo.Opt{
			kgo.SeedBrokers(strings.Split(*brokers, ",")...),
			kgo.ConsumeTopics(kafkaTopics...),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		}
		if *group != "" {
			opts = append(opts, kgo.ConsumerGroup(*group),
				kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) { kafkaUp.Store(true) }))
		}
		// Without a group the tap reads every partition itself and commits
		// nothing: it needs only read and describe rights on the topics.
		if m, err := saslMechanism(*kafkaSASL, *kafkaUser, kafkaPassword); err != nil {
			log.Fatalf("kafka: %v", err)
		} else if m != nil {
			opts = append(opts, kgo.SASL(m))
		}
		if *kafkaMax != "" {
			v := kversion.FromString(*kafkaMax)
			if v == nil {
				log.Fatalf("kafka: -kafka-max-version %q is no Kafka version", *kafkaMax)
			}
			opts = append(opts, kgo.MaxVersions(v))
		}
		if *kafkaTLS || *kafkaCA != "" || *kafkaCert != "" {
			cfg, err := tlsfiles.Config(*kafkaCA, *kafkaCert, *kafkaKey)
			if err != nil {
				log.Fatalf("kafka: %v", err)
			}
			if cfg == nil {
				cfg = &tls.Config{MinVersion: tls.VersionTLS12}
			}
			opts = append(opts, kgo.DialTLSConfig(cfg))
		}
		kc, err := kgo.NewClient(opts...)
		if err != nil {
			log.Fatalf("kafka: %v", err)
		}
		defer kc.Close()
		kafkaClient = kc
		if *group == "" {
			log.Printf("kafka: watching %s without a consumer group, committing nothing", strings.Join(kafkaTopics, ", "))
			go func() {
				for ctx.Err() == nil && !kafkaUp.Load() {
					if err := kc.Ping(ctx); err == nil {
						kafkaUp.Store(true)
						return
					}
					time.Sleep(2 * time.Second)
				}
			}()
		} else {
			log.Printf("kafka: watching %s in group %s", strings.Join(kafkaTopics, ", "), *group)
		}
		go func() {
			for ctx.Err() == nil {
				fetches := kc.PollFetches(ctx)
				fetches.EachError(func(t string, p int32, err error) {
					if ctx.Err() == nil {
						log.Printf("kafka %s/%d: %v", t, p, err)
					}
				})
				fetches.EachRecord(func(r *kgo.Record) {
					// How long the record sat in Kafka before the tap read it.
					delay := time.Since(r.Timestamp)
					observe("kafka", r.Topic, r.Value, func(name string) string {
						for _, h := range r.Headers {
							if h.Key == name {
								// Event Hubs passes on AMQP-encoded properties as they are.
								return amqpvalue.Text(h.Value)
							}
						}
						return ""
					}, r.Key, delay, &recordAt{part: r.Partition, offset: r.Offset})
				})
			}
		}()
	}

	if groups != nil {
		if kafkaClient == nil {
			log.Printf("the rules follow consumer groups, but the tap reads no Kafka; they are not followed")
		} else {
			log.Printf("kafka: following consumer groups %s by their committed offsets", strings.Join(slices.Sorted(maps.Keys(groupTopics)), ", "))
			emit := func(r reached, at time.Time, written bool) {
				e := hop.Event{JourneyID: r.jid, Tenant: rules.Tenant, Device: r.device, Seq: r.seq, Hop: r.hop,
					System: "kafka", Destination: r.topic, Op: hop.OpReceive, Correlation: r.corr, At: at, MessageType: r.msgType}
				if !written {
					e.Hop, e.Op, e.Reason = journey.UnwrittenHop(r.hop), hop.OpDrop, "committed, but the store has no row for it"
				}
				hl.saw(r.hop, 0, rec.Record(ctx, e) == nil)
			}
			go followGroups(ctx, groups, kafkaClient, 2*time.Second, &groupUp, func(r reached) {
				now := time.Now()
				ctr.add(r.hop, r.device, false)
				if !watched.has(r.device, now) && !sampled(r.jid, *sample) {
					hl.saw(r.hop, 0, true)
					return
				}
				if v := verifiers[r.hop]; v != nil && v.check(ctx, r.device, r.seq, func(found bool) { emit(r, now, found) }) {
					return
				}
				emit(r, now, true)
			}, func(groupHop string, n int64) {
				// The group lags further than the tap keeps records: those
				// readings are the tap's own misses, not the sink's losses.
				for range n {
					hl.miss(groupHop)
				}
				if trimLogged.CompareAndSwap(false, true) {
					log.Printf("%s: the group is more than %d records behind the tap; set TAP_GROUP_KEEP higher to follow it", groupHop, *groupKeep)
				}
			})
		}
	}

	if *kinesisRegion != "" && len(kinesisStreams) > 0 {
		kr, err := newKinesisReader(ctx, *kinesisRegion, *kinesisEndpoint, kinesisStreams, func(stream string, data, key []byte, delay time.Duration) {
			observe("kinesis", stream, data, nil, key, delay, nil)
		}, &kinesisUp)
		if err != nil {
			log.Fatalf("kinesis: %v", err)
		}
		go kr.run(ctx)
	}

	// RabbitMQ exchanges, through queues of the tap's own. The URL holds the
	// password, so it comes only from the environment.
	rabbitURL := os.Getenv("TAP_RABBITMQ")
	if len(rabbitSources) > 0 && rabbitURL != "" {
		rr := &rabbitReader{url: rabbitURL, sources: rabbitSources, queueMax: int(envUint("TAP_RABBITMQ_QUEUE", 100000)), up: &rabbitUp,
			observe: func(exchange string, body []byte, header func(string) string, key []byte, delay time.Duration) {
				observe("rabbitmq", exchange, body, header, key, delay, nil)
			}}
		go rr.run(ctx)
	} else if len(rabbitSources) > 0 {
		log.Printf("the rules have rabbitmq sources but TAP_RABBITMQ is empty; they are not read")
	}

	// NATS subjects and JetStream streams. The URL may hold the password, so
	// it comes only from the environment; TAP_NATS_CREDS names a credentials
	// file instead.
	natsURL := os.Getenv("TAP_NATS")
	if len(natsHops) > 0 && natsURL != "" {
		nr := &natsReader{url: natsURL, creds: os.Getenv("TAP_NATS_CREDS"), name: env("TAP_NATS_NAME", "hopwake-tap"),
			core: natsCore, streams: natsStreams, pending: int(envUint("TAP_NATS_PENDING", 100000)), up: &natsUp,
			observe: func(src journey.Source, subject string, body []byte, header func(string) string, delay time.Duration) {
				observeFrom(src, subject, body, header, nil, delay, nil)
			},
			missed: func(hop string, n int) {
				for range n {
					hl.miss(hop)
				}
			}}
		go nr.run(ctx)
	} else if len(natsHops) > 0 {
		log.Printf("the rules have nats or jetstream sources but TAP_NATS is empty; they are not read")
	}

	// Google Cloud Pub/Sub topics, through subscriptions of the tap's own.
	// Credentials come the usual Google Cloud way; PUBSUB_EMULATOR_HOST
	// points it at the emulator.
	pubsubProject := os.Getenv("TAP_PUBSUB_PROJECT")
	if len(pubsubSources) > 0 && pubsubProject != "" {
		pr := &pubsubReader{project: pubsubProject, name: env("TAP_PUBSUB_NAME", "hopwake-tap"), sources: pubsubSources, up: &pubsubUp,
			observe: func(src journey.Source, body []byte, header func(string) string, key []byte, delay time.Duration) {
				observeFrom(src, src.Match, body, header, key, delay, nil)
			}}
		go pr.run(ctx)
	} else if len(pubsubSources) > 0 {
		log.Printf("the rules have pubsub sources but TAP_PUBSUB_PROJECT is empty; they are not read")
	}

	// Stores asked which readings arrived, each on its own schedule; a store
	// that cannot be reached at start is tried again by its reader.
	storeUp := map[string]*atomic.Bool{}
	for _, src := range storeSources {
		up := &atomic.Bool{}
		storeUp[src.HopName()] = up
		sr, err := newStoreReader(src, emitStore, up)
		if err != nil {
			log.Printf("%v; it is not asked", err)
			continue
		}
		log.Printf("%s: asking the %s store which readings arrived", src.HopName(), src.Store.Driver)
		go sr.run(ctx)
	}

	// OPC UA servers, read-only.
	for _, src := range opcuaSources {
		up := &atomic.Bool{}
		storeUp[src.HopName()] = up
		or := &opcuaReader{src: src, up: up, observe: func(src journey.Source, topic string, body []byte, delay time.Duration) {
			observeFrom(src, topic, body, nil, nil, delay, nil)
		}}
		go or.run(ctx)
	}

	// An event hub over AMQP, such as Azure IoT Hub's built-in endpoint. The
	// connection string is a secret, so it comes only from the environment.
	eventHubConn := os.Getenv("TAP_EVENTHUB")
	if eventHubHop != "" && eventHubConn != "" {
		er, err := newEventHubReader(eventHubConn, os.Getenv("TAP_EVENTHUB_GROUP"), func(data []byte, header func(string) string, delay time.Duration) {
			observe("eventhub", eventHubHop, data, header, nil, delay, nil)
		}, &eventHubUp)
		if err != nil {
			log.Fatalf("event hub: %v", err)
		}
		go er.run(ctx)
	} else if eventHubHop != "" {
		log.Printf("the rules have an eventhub source but TAP_EVENTHUB is empty; it is not read")
	}

	// A hop's health is reported only once its source has connected the first
	// time: before that the tap was not running there, which is no news, and
	// reporting "not connected" would read as a blind tap at every start. A
	// tap that stops reporting later still shows up as missing reports.
	started := map[*atomic.Bool]bool{}
	report := func(hops []string, up *atomic.Bool) {
		if !started[up] {
			if !up.Load() {
				for _, h := range hops {
					hl.take(h)
				}
				return
			}
			started[up] = true
		}
		for _, h := range hops {
			x := hl.take(h)
			downMu.Lock()
			wasDown := mqttDown[h]
			delete(mqttDown, h)
			downMu.Unlock()
			_ = rec.RecordHealth(ctx, hop.Health{
				Tenant: rules.Tenant, Hop: h, Tap: tapID,
				Connected: up.Load() && !wasDown,
				Seen:      x.seen, Missed: x.missed, MaxDelay: x.maxDelay,
				Every: *every, Sample: *sample, At: time.Now(),
			})
		}
	}
	go func() {
		t := time.NewTicker(*countsEvery)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				from, to, byHop := ctr.take()
				for h, m := range byHop {
					_ = rec.RecordCounts(ctx, rules.Tenant, h, from, to, m)
				}
			}
		}
	}()
	if *sample > 1 {
		log.Printf("sending hop events for one reading in %d; counters cover all", *sample)
	}

	tick := time.NewTicker(*every)
	defer tick.Stop()
	logTick := time.NewTicker(30 * time.Second)
	defer logTick.Stop()
	for {
		select {
		case <-ctx.Done():
			logTotals(hl)
			return
		case <-tick.C:
			if *broker != "" {
				report(mqttHops, &mqttUp)
			}
			if *brokers != "" {
				report(kafkaHops, &kafkaUp)
			}
			if *kinesisRegion != "" {
				report(kinesisHops, &kinesisUp)
			}
			if eventHubConn != "" {
				report(eventHubHops, &eventHubUp)
			}
			if groups != nil {
				report(groupHops, &groupUp)
			}
			if rabbitURL != "" && len(rabbitHops) > 0 {
				report(rabbitHops, &rabbitUp)
			}
			if natsURL != "" && len(natsHops) > 0 {
				report(natsHops, &natsUp)
			}
			if pubsubProject != "" && len(pubsubHops) > 0 {
				report(pubsubHops, &pubsubUp)
			}
			for hop, up := range storeUp {
				report([]string{hop}, up)
			}
		case <-logTick.C:
			logTotals(hl)
		}
	}
}

func logTotals(hl *health) {
	hl.mu.Lock()
	defer hl.mu.Unlock()
	hops := make([]string, 0, len(hl.hops))
	for h := range hl.hops {
		hops = append(hops, h)
	}
	sort.Strings(hops)
	parts := make([]string, 0, len(hops))
	for _, h := range hops {
		parts = append(parts, fmt.Sprintf("%s %d (missed %d)", h, hl.hops[h].totalSeen, hl.hops[h].totalMissed))
	}
	log.Printf("hop events since start: %s", strings.Join(parts, ", "))
}

// journeyID is the trace ID of the traceparent a message carries, where its
// source reads one, and otherwise the ID derived from the reading's key.
func journeyID(src journey.Source, key journey.Key, header func(string) string) (string, hop.Correlation) {
	if src.TraceparentFrom != "" && header != nil {
		if id, ok := journey.FromTraceparent(header(src.TraceparentFrom)); ok {
			return id, hop.Propagated
		}
	}
	return key.ID(), hop.Derived
}

// mqttClientID names the tap's MQTT client after its host, its process and
// a random suffix, so taps never share an ID.
func mqttClientID() string {
	host, _ := os.Hostname()
	var b [4]byte
	_, _ = rand.Read(b[:])
	id := fmt.Sprintf("hopwake-tap-%s-%d-%s", host, os.Getpid(), hex.EncodeToString(b[:]))
	if len(id) > 64 {
		id = id[len(id)-64:]
	}
	return id
}

// saslMechanism returns the Kafka SASL mechanism to log in with; nil for none.
func saslMechanism(name, user, password string) (sasl.Mechanism, error) {
	switch strings.ToUpper(name) {
	case "":
		return nil, nil
	case "PLAIN":
		return plain.Auth{User: user, Pass: password}.AsMechanism(), nil
	case "SCRAM-SHA-256":
		return scram.Auth{User: user, Pass: password}.AsSha256Mechanism(), nil
	case "SCRAM-SHA-512":
		return scram.Auth{User: user, Pass: password}.AsSha512Mechanism(), nil
	}
	return nil, fmt.Errorf("unknown SASL mechanism %q", name)
}

// sampled decides from the journey ID whether a reading's hop events are
// sent, so every hop and every tap makes the same choice.
func sampled(journeyID string, n uint64) bool {
	if n <= 1 || len(journeyID) < 8 {
		return true
	}
	x, err := strconv.ParseUint(journeyID[:8], 16, 64)
	return err != nil || x%n == 0
}

// counters counts every message per hop and device between flushes.
type counters struct {
	mu   sync.Mutex
	hops map[string]map[string]hop.Count
	from time.Time
}

func (c *counters) add(hopName, device string, isError bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m := c.hops[hopName]
	if m == nil {
		m = map[string]hop.Count{}
		c.hops[hopName] = m
	}
	x := m[device]
	x.N++
	if isError {
		x.Errors++
	}
	x.Last = time.Now()
	m[device] = x
}

func (c *counters) take() (from, to time.Time, byHop map[string]map[string]hop.Count) {
	c.mu.Lock()
	defer c.mu.Unlock()
	from, to, byHop = c.from, time.Now(), c.hops
	c.hops, c.from = map[string]map[string]hop.Count{}, to
	return from, to, byHop
}

func envUint(key string, fallback uint64) uint64 {
	if v, err := strconv.ParseUint(os.Getenv(key), 10, 64); err == nil && v > 0 {
		return v
	}
	return fallback
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
