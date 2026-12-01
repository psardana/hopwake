// Package schemareg decodes records written in a schema registry's wire
// format: a zero byte, the schema's ID as four big-endian bytes, then the
// payload (Confluent and Apicurio's compatible mode). It reads each schema
// once, by ID, with read-only access, and decodes Avro, Protobuf and JSON
// Schema payloads to JSON, so everything after a decode works as for JSON.
//
// It never blocks for long: a registry that does not answer is not asked
// again for a while, and decoding reports it as ErrUnreachable.
package schemareg

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hamba/avro/v2"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/psardana/hopwake/internal/protodec"
	"github.com/psardana/hopwake/internal/shape"
)

// Errors a decode can end in.
var (
	ErrNotFramed   = errors.New("not in the registry's wire format")
	ErrUnreachable = errors.New("schema registry unreachable")
)

// Result is one decoded record.
type Result struct {
	JSON     []byte
	Shape    shape.Shape
	Type     string // the record's type: the Avro record's or Protobuf message's full name, else the subject
	SchemaID int
	Subject  string
	Version  int
}

// Ref says which schema a record used, e.g. "readings-value v2 (id 7)".
func (r Result) Ref() string {
	if r.Subject == "" {
		return fmt.Sprintf("id %d", r.SchemaID)
	}
	return fmt.Sprintf("%s v%d (id %d)", r.Subject, r.Version, r.SchemaID)
}

// Client reads schemas from one registry.
type Client struct {
	base       string
	user, pass string
	http       *http.Client

	mu        sync.Mutex
	byID      map[int]*schema
	downUntil time.Time
}

type schema struct {
	kind    string // AVRO, PROTOBUF or JSON
	avro    avro.Schema
	proto   protoreflect.FileDescriptor
	subject string
	version int
	err     error // a schema that cannot be used, remembered
}

// New makes a client for the registry at base, e.g. http://registry:8081.
func New(base, user, pass string) *Client {
	return &Client{base: strings.TrimRight(base, "/"), user: user, pass: pass,
		http: &http.Client{Timeout: 3 * time.Second}, byID: map[int]*schema{}}
}

// Decode decodes one record.
func (c *Client) Decode(ctx context.Context, payload []byte) (Result, error) {
	if len(payload) < 5 || payload[0] != 0 {
		return Result{}, ErrNotFramed
	}
	id := int(binary.BigEndian.Uint32(payload[1:5]))
	sc, err := c.schema(ctx, id)
	if err != nil {
		return Result{SchemaID: id}, err
	}
	res := Result{SchemaID: id, Subject: sc.subject, Version: sc.version, Type: sc.subject}
	body := payload[5:]
	switch sc.kind {
	case "AVRO":
		var v any
		if err := avro.Unmarshal(sc.avro, body, &v); err != nil {
			return res, fmt.Errorf("decode avro (schema %d): %s", id, firstLine(err.Error()))
		}
		if n, ok := sc.avro.(avro.NamedSchema); ok {
			res.Type = n.FullName()
		}
		js, err := json.Marshal(v)
		if err != nil {
			return res, fmt.Errorf("decode avro (schema %d): %v", id, err)
		}
		res.JSON, res.Shape = js, shape.Of(js)
	case "PROTOBUF":
		path, rest, err := messageIndexes(body)
		if err != nil {
			return res, fmt.Errorf("decode protobuf (schema %d): %v", id, err)
		}
		md, err := protodec.Message(sc.proto, path)
		if err != nil {
			return res, err
		}
		d, _, _ := protoDecoder(sc)
		r, err := d.Decode(string(md.FullName()), rest)
		if err != nil {
			return res, err
		}
		res.JSON, res.Shape, res.Type = r.JSON, r.Shape, string(md.FullName())
	case "JSON":
		if !json.Valid(body) {
			return res, fmt.Errorf("decode json (schema %d): not JSON", id)
		}
		res.JSON, res.Shape = body, shape.Of(body)
	default:
		return res, fmt.Errorf("schema %d: type %s is not supported", id, sc.kind)
	}
	return res, nil
}

// protoDecoder wraps a compiled file for protodec's Decode.
func protoDecoder(sc *schema) (*protodec.Decoder, protoreflect.FileDescriptor, error) {
	return protodec.FromFile(sc.proto), sc.proto, nil
}

// messageIndexes reads Confluent's Protobuf message indexes: a zigzag
// varint count, then that many zigzag varints; a single 0 byte means [0].
func messageIndexes(b []byte) ([]int, []byte, error) {
	n, k := protowire.ConsumeVarint(b)
	if k < 0 {
		return nil, nil, errors.New("bad message index count")
	}
	b = b[k:]
	count := protowire.DecodeZigZag(n)
	if count == 0 {
		return []int{0}, b, nil
	}
	if count < 0 || count > 32 {
		return nil, nil, fmt.Errorf("bad message index count %d", count)
	}
	out := make([]int, count)
	for i := range out {
		v, k := protowire.ConsumeVarint(b)
		if k < 0 {
			return nil, nil, errors.New("bad message index")
		}
		out[i] = int(protowire.DecodeZigZag(v))
		b = b[k:]
	}
	return out, b, nil
}

// schema returns the schema with the ID, reading it once.
func (c *Client) schema(ctx context.Context, id int) (*schema, error) {
	c.mu.Lock()
	if sc, ok := c.byID[id]; ok {
		c.mu.Unlock()
		return sc, sc.err
	}
	if time.Now().Before(c.downUntil) {
		c.mu.Unlock()
		return nil, ErrUnreachable
	}
	c.mu.Unlock()

	sc, err := c.fetch(ctx, id)
	c.mu.Lock()
	defer c.mu.Unlock()
	if errors.Is(err, ErrUnreachable) {
		c.downUntil = time.Now().Add(10 * time.Second)
		return nil, err
	}
	if err != nil {
		sc = &schema{err: err}
	}
	c.byID[id] = sc
	return sc, sc.err
}

type registered struct {
	Schema     string `json:"schema"`
	SchemaType string `json:"schemaType"`
	References []struct {
		Name    string `json:"name"`
		Subject string `json:"subject"`
		Version int    `json:"version"`
	} `json:"references"`
}

func (c *Client) fetch(ctx context.Context, id int) (*schema, error) {
	var r registered
	if err := c.get(ctx, "/schemas/ids/"+strconv.Itoa(id), &r); err != nil {
		return nil, err
	}
	sc := &schema{kind: r.SchemaType}
	if sc.kind == "" {
		sc.kind = "AVRO"
	}
	var versions []struct {
		Subject string `json:"subject"`
		Version int    `json:"version"`
	}
	if err := c.get(ctx, "/schemas/ids/"+strconv.Itoa(id)+"/versions", &versions); err == nil && len(versions) > 0 {
		sc.subject, sc.version = versions[0].Subject, versions[0].Version
	}
	switch sc.kind {
	case "AVRO":
		s, err := avro.Parse(r.Schema)
		if err != nil {
			return nil, fmt.Errorf("schema %d: %s", id, firstLine(err.Error()))
		}
		sc.avro = s
	case "PROTOBUF":
		sources := map[string]string{"schema.proto": r.Schema}
		if err := c.references(ctx, r, sources, 0); err != nil {
			return nil, err
		}
		_, f, err := protodec.FromSources("schema.proto", sources)
		if err != nil {
			return nil, fmt.Errorf("schema %d: %v", id, err)
		}
		sc.proto = f
	}
	return sc, nil
}

// references adds the files a Protobuf schema imports, recursively.
func (c *Client) references(ctx context.Context, r registered, into map[string]string, depth int) error {
	if depth > 8 {
		return errors.New("schema references nest too deep")
	}
	for _, ref := range r.References {
		if _, ok := into[ref.Name]; ok {
			continue
		}
		var sub registered
		if err := c.get(ctx, "/subjects/"+url.PathEscape(ref.Subject)+"/versions/"+strconv.Itoa(ref.Version), &sub); err != nil {
			return err
		}
		into[ref.Name] = sub.Schema
		if err := c.references(ctx, sub, into, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) get(ctx context.Context, path string, v any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path, nil)
	if err != nil {
		return err
	}
	if c.user != "" {
		req.SetBasicAuth(c.user, c.pass)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrUnreachable, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode >= 500 {
		return fmt.Errorf("%w: %s", ErrUnreachable, resp.Status)
	}
	if resp.StatusCode != http.StatusOK {
		// Registries answer with {"error_code": ..., "message": "..."}.
		var e struct {
			Message string `json:"message"`
		}
		if json.Unmarshal(b, &e) == nil && e.Message != "" {
			return errors.New(strings.ToLower(e.Message[:1]) + e.Message[1:] + " in the registry")
		}
		return fmt.Errorf("registry %s: %s %s", path, resp.Status, firstLine(string(bytes.TrimSpace(b))))
	}
	return json.Unmarshal(b, v)
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}
