// Package sparkplug reads Sparkplug B: its topic namespace and its payloads,
// as the Sparkplug specification (3.0) defines them. It needs no .proto file:
// the payload's few fields are read straight from the wire by their numbers.
//
// A Sparkplug edge node announces its metrics, and the devices behind it
// announce theirs, in birth messages (NBIRTH, DBIRTH), each metric with a name
// and an optional numeric alias. Data messages (NDATA, DDATA) may then carry
// the alias alone. A Reader keeps the births it has seen, so it can name the
// metrics of later data messages. A data message whose aliases the current
// session's births did not define is an error, with that reason; but before
// the reader has seen a node's NBIRTH it cannot know the aliases (it started
// after the birth), so it names such metrics "alias:N" and is not in error.
package sparkplug

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/psardana/hopwake/internal/shape"
)

// Namespace is the topic prefix of Sparkplug B.
const Namespace = "spBv1.0"

// Topic is a parsed Sparkplug topic: spBv1.0/group/TYPE/edge[/device].
type Topic struct {
	Group, Type, Edge, Device string
}

// ParseTopic reads a Sparkplug B topic. STATE topics (spBv1.0/STATE/host) are
// host applications', not readings, and are not parsed.
func ParseTopic(topic string) (Topic, bool) {
	p := strings.Split(topic, "/")
	if len(p) < 4 || len(p) > 5 || p[0] != Namespace {
		return Topic{}, false
	}
	t := Topic{Group: p[1], Type: p[2], Edge: p[3]}
	if len(p) == 5 {
		t.Device = p[4]
	}
	switch t.Type {
	case "NBIRTH", "NDATA", "NDEATH", "NCMD":
		return t, t.Device == ""
	case "DBIRTH", "DDATA", "DDEATH", "DCMD":
		return t, t.Device != ""
	}
	return Topic{}, false
}

// ID is the device the message is about: group/edge for the edge node itself,
// group/edge/device for a device behind it.
func (t Topic) ID() string {
	if t.Device == "" {
		return t.Group + "/" + t.Edge
	}
	return t.Group + "/" + t.Edge + "/" + t.Device
}

// node is the edge node a message belongs to: aliases are unique per node.
func (t Topic) node() string { return t.Group + "/" + t.Edge }

// Message is a decoded payload, as JSON readings would carry it.
type Message struct {
	Timestamp uint64         `json:"timestamp,omitempty"` // ms since the Unix epoch, when the payload has one
	Seq       *uint64        `json:"seq,omitempty"`       // 0 to 255, wrapping, per edge node
	Metrics   map[string]any `json:"metrics,omitempty"`   // by name
	BdSeq     *uint64        `json:"bdSeq,omitempty"`     // births and deaths: the session it belongs to
	// Unnamed: some metrics carried aliases from a birth the reader did not
	// see (it started later); they are named "alias:N". A host application
	// asks the edge node for a rebirth then.
	Unnamed bool `json:"-"`
}

// ErrUnknownAlias means a data message used an alias that the births of its
// node's current session did not define.
var ErrUnknownAlias = errors.New("sparkplug: unknown metric alias")

// Reader decodes payloads and keeps the births it has seen. It is safe for
// concurrent use.
type Reader struct {
	mu      sync.Mutex
	aliases map[string]map[uint64]string // node -> alias -> metric name
	session map[string]bool              // nodes whose current session's NBIRTH was seen
}

// NewReader returns a Reader with no births seen yet.
func NewReader() *Reader {
	return &Reader{aliases: map[string]map[uint64]string{}, session: map[string]bool{}}
}

// Decode reads one payload published on topic t. A birth replaces what the
// reader knew of that node's aliases (an NBIRTH starts a new session, so it
// forgets the devices' too); a data message is named from them.
func (r *Reader) Decode(t Topic, payload []byte) (Message, error) {
	raw, err := parsePayload(payload)
	if err != nil {
		return Message{}, err
	}
	m := Message{Timestamp: raw.timestamp, Seq: raw.seq, Metrics: map[string]any{}}
	r.mu.Lock()
	defer r.mu.Unlock()
	node := t.node()
	if t.Type == "NBIRTH" {
		r.aliases[node] = map[uint64]string{}
		r.session[node] = true
	}
	names := r.aliases[node]
	birth := t.Type == "NBIRTH" || t.Type == "DBIRTH"
	var unknown []string
	for _, mt := range raw.metrics {
		name := mt.name
		switch {
		case birth && mt.alias != nil && name != "":
			if names == nil {
				names = map[uint64]string{}
				r.aliases[node] = names
			}
			names[*mt.alias] = name
		case name == "" && mt.alias != nil:
			n, ok := names[*mt.alias]
			switch {
			case ok:
				name = n
			case r.session[node]:
				unknown = append(unknown, strconv.FormatUint(*mt.alias, 10))
				continue
			default:
				// Born before the reader started: it cannot know the name.
				name = "alias:" + strconv.FormatUint(*mt.alias, 10)
				m.Unnamed = true
			}
		}
		if name == "" {
			continue
		}
		if name == "bdSeq" {
			if v, ok := mt.value.(json.Number); ok {
				if n, err := strconv.ParseUint(string(v), 10, 64); err == nil {
					m.BdSeq = &n
				}
			}
		}
		m.Metrics[name] = mt.value
	}
	if len(unknown) > 0 {
		return m, fmt.Errorf("%w: %s %s used alias %s, which no birth of this session defined", ErrUnknownAlias, t.Type, t.ID(), strings.Join(unknown, ", "))
	}
	return m, nil
}

// JSON writes the message as the JSON the rest of Hopwake reads.
func (m Message) JSON() []byte {
	b, _ := json.Marshal(m)
	return b
}

// Shape lists the message's fields: its metrics by name, with their types.
func (m Message) Shape() shape.Shape {
	fields := []shape.Field{}
	if m.Timestamp != 0 {
		fields = append(fields, shape.Field{Path: "timestamp", Type: "number"})
	}
	if m.Seq != nil {
		fields = append(fields, shape.Field{Path: "seq", Type: "number"})
	}
	for name, v := range m.Metrics {
		t := "string"
		switch v.(type) {
		case json.Number:
			t = "number"
		case bool:
			t = "boolean"
		case nil:
			t = "null"
		}
		fields = append(fields, shape.Field{Path: "metrics." + name, Type: t})
	}
	return shape.New(fields)
}

type metric struct {
	name  string
	alias *uint64
	value any
}

type payload struct {
	timestamp uint64
	seq       *uint64
	metrics   []metric
}

// parsePayload reads the fields of a Sparkplug B Payload message:
// timestamp (1), metrics (2), seq (3); uuid (4) and body (5) are skipped.
func parsePayload(b []byte) (payload, error) {
	var p payload
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return p, errors.New("sparkplug: not a Sparkplug B payload")
		}
		b = b[n:]
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return p, errors.New("sparkplug: not a Sparkplug B payload")
		}
		v := b[:m]
		b = b[m:]
		switch {
		case num == 1 && typ == protowire.VarintType:
			p.timestamp, _ = protowire.ConsumeVarint(v)
		case num == 3 && typ == protowire.VarintType:
			s, _ := protowire.ConsumeVarint(v)
			p.seq = &s
		case num == 2 && typ == protowire.BytesType:
			inner, _ := protowire.ConsumeBytes(v)
			mt, err := parseMetric(inner)
			if err != nil {
				return p, err
			}
			p.metrics = append(p.metrics, mt)
		}
	}
	return p, nil
}

// parseMetric reads a Metric: name (1), alias (2), datatype (4), is_null (7)
// and its value (10 to 16). Datasets, templates and extensions (17 to 19) are
// kept as their type's name.
func parseMetric(b []byte) (metric, error) {
	var mt metric
	var datatype uint64
	var isNull bool
	var raw []byte
	var rawNum protowire.Number
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return mt, errors.New("sparkplug: bad metric")
		}
		b = b[n:]
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return mt, errors.New("sparkplug: bad metric")
		}
		v := b[:m]
		b = b[m:]
		switch num {
		case 1:
			s, _ := protowire.ConsumeBytes(v)
			mt.name = string(s)
		case 2:
			a, _ := protowire.ConsumeVarint(v)
			mt.alias = &a
		case 4:
			datatype, _ = protowire.ConsumeVarint(v)
		case 7:
			x, _ := protowire.ConsumeVarint(v)
			isNull = x != 0
		default:
			if num >= 10 && num <= 19 {
				raw, rawNum = v, num
			}
		}
	}
	if isNull || raw == nil {
		return mt, nil
	}
	mt.value = metricValue(rawNum, raw, datatype)
	return mt, nil
}

// Sparkplug B datatypes that change how a value field reads.
const (
	Int8, Int16, Int32, Int64 = 1, 2, 3, 4
	UInt32, UInt64            = 7, 8
	Float, Double, Boolean    = 9, 10, 11
	String                    = 12
)

func metricValue(num protowire.Number, b []byte, datatype uint64) any {
	switch num {
	case 10: // int_value: uint32 on the wire; signed types are two's complement
		v, _ := protowire.ConsumeVarint(b)
		switch datatype {
		case Int8:
			return json.Number(strconv.FormatInt(int64(int8(v)), 10))
		case Int16:
			return json.Number(strconv.FormatInt(int64(int16(v)), 10))
		case Int32:
			return json.Number(strconv.FormatInt(int64(int32(v)), 10))
		}
		return json.Number(strconv.FormatUint(uint64(uint32(v)), 10))
	case 11: // long_value
		v, _ := protowire.ConsumeVarint(b)
		if datatype == Int64 {
			return json.Number(strconv.FormatInt(int64(v), 10))
		}
		return json.Number(strconv.FormatUint(v, 10))
	case 12: // float_value
		v, _ := protowire.ConsumeFixed32(b)
		return number(float64(math.Float32frombits(v)), 32)
	case 13: // double_value
		v, _ := protowire.ConsumeFixed64(b)
		return number(math.Float64frombits(v), 64)
	case 14: // boolean_value
		v, _ := protowire.ConsumeVarint(b)
		return v != 0
	case 15: // string_value
		s, _ := protowire.ConsumeBytes(b)
		return string(s)
	case 16: // bytes_value
		s, _ := protowire.ConsumeBytes(b)
		return base64.StdEncoding.EncodeToString(s)
	case 17:
		return "dataset"
	case 18:
		return "template"
	}
	return nil
}

func number(f float64, bits int) any {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil
	}
	return json.Number(strconv.FormatFloat(f, 'g', -1, bits))
}

// Metric is one metric to encode: a birth names it (and may give an alias), a
// data message may carry the alias alone. Value is int64, uint64, float64,
// bool or string, written in the field its Datatype calls for.
type Metric struct {
	Name     string
	Alias    *uint64
	Datatype uint64
	Value    any
}

// Encode writes a Sparkplug B payload, for simulators and tests.
func Encode(timestamp uint64, seq *uint64, metrics []Metric) []byte {
	var b []byte
	b = protowire.AppendTag(b, 1, protowire.VarintType)
	b = protowire.AppendVarint(b, timestamp)
	for _, m := range metrics {
		var mb []byte
		if m.Name != "" {
			mb = protowire.AppendTag(mb, 1, protowire.BytesType)
			mb = protowire.AppendString(mb, m.Name)
		}
		if m.Alias != nil {
			mb = protowire.AppendTag(mb, 2, protowire.VarintType)
			mb = protowire.AppendVarint(mb, *m.Alias)
		}
		mb = protowire.AppendTag(mb, 4, protowire.VarintType)
		mb = protowire.AppendVarint(mb, m.Datatype)
		switch v := m.Value.(type) {
		case int64:
			if m.Datatype == Int64 || m.Datatype == UInt64 {
				mb = protowire.AppendTag(mb, 11, protowire.VarintType)
				mb = protowire.AppendVarint(mb, uint64(v))
			} else {
				mb = protowire.AppendTag(mb, 10, protowire.VarintType)
				mb = protowire.AppendVarint(mb, uint64(uint32(v)))
			}
		case uint64:
			mb = protowire.AppendTag(mb, 11, protowire.VarintType)
			mb = protowire.AppendVarint(mb, v)
		case float64:
			if m.Datatype == Float {
				mb = protowire.AppendTag(mb, 12, protowire.Fixed32Type)
				mb = protowire.AppendFixed32(mb, math.Float32bits(float32(v)))
			} else {
				mb = protowire.AppendTag(mb, 13, protowire.Fixed64Type)
				mb = protowire.AppendFixed64(mb, math.Float64bits(v))
			}
		case bool:
			mb = protowire.AppendTag(mb, 14, protowire.VarintType)
			mb = protowire.AppendVarint(mb, protowire.EncodeBool(v))
		case string:
			mb = protowire.AppendTag(mb, 15, protowire.BytesType)
			mb = protowire.AppendString(mb, v)
		case nil:
			mb = protowire.AppendTag(mb, 7, protowire.VarintType)
			mb = protowire.AppendVarint(mb, 1)
		}
		b = protowire.AppendTag(b, 2, protowire.BytesType)
		b = protowire.AppendBytes(b, mb)
	}
	if seq != nil {
		b = protowire.AppendTag(b, 3, protowire.VarintType)
		b = protowire.AppendVarint(b, *seq)
	}
	return b
}

// RebirthTopic is where a host application asks an edge node to publish its
// births again (an NCMD with Rebirth set), and RebirthRequest the payload.
func RebirthTopic(group, edge string) string {
	return Namespace + "/" + group + "/NCMD/" + edge
}

// RebirthRequest asks an edge node for its births again.
func RebirthRequest(timestamp uint64) []byte {
	return Encode(timestamp, nil, []Metric{{Name: "Node Control/Rebirth", Datatype: Boolean, Value: true}})
}
