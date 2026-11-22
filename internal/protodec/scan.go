package protodec

import (
	"encoding/base64"
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Scan reads the fields at the given dotted paths (".proto" field names, as
// in the JSON that Decode gives) straight from the wire bytes, without
// decoding the whole message. Values come as Decode's JSON would read:
// json.Number for numbers (64-bit integers as text, as Protobuf's JSON writes
// them), string for text, bytes (base64), enum names and Timestamps (RFC 3339),
// and bool. A path that is not set, goes through a
// repeated field or a map, or ends on a message other than a Timestamp is
// left out; the caller then decodes in full. Scan does not check that the
// message is valid: required fields and malformed bytes elsewhere are only
// found by Decode.
func (d *Decoder) Scan(typeName string, payload []byte, paths ...string) (map[string]any, error) {
	md, ok := d.types[typeName]
	if !ok {
		return nil, ErrUnknownType
	}
	out := make(map[string]any, len(paths))
	for _, p := range paths {
		fds, ok := resolve(md, p)
		if !ok {
			continue
		}
		if v, ok := scanPath(payload, fds); ok {
			out[p] = v
		}
	}
	return out, nil
}

// resolve turns a dotted path into the field descriptors along it.
func resolve(md protoreflect.MessageDescriptor, path string) ([]protoreflect.FieldDescriptor, bool) {
	var out []protoreflect.FieldDescriptor
	cur := md
	parts := strings.Split(path, ".")
	for i, name := range parts {
		if cur == nil {
			return nil, false
		}
		fd := cur.Fields().ByName(protoreflect.Name(name))
		if fd == nil || fd.IsList() || fd.IsMap() {
			return nil, false
		}
		out = append(out, fd)
		cur = nil
		if fd.Kind() == protoreflect.MessageKind && i < len(parts)-1 {
			cur = fd.Message()
		}
	}
	return out, true
}

// scanPath finds the last occurrence of the path's first field in b (the
// latest reading wins in Protobuf) and reads the rest of the path inside it.
func scanPath(b []byte, fds []protoreflect.FieldDescriptor) (any, bool) {
	fd := fds[0]
	var hit []byte
	var hitTyp protowire.Type
	found := false
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, false
		}
		b = b[n:]
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return nil, false
		}
		if num == fd.Number() {
			hit, hitTyp, found = b[:m], typ, true
		}
		b = b[m:]
	}
	if !found {
		return nil, false
	}
	if len(fds) > 1 {
		inner, n := protowire.ConsumeBytes(hit)
		if hitTyp != protowire.BytesType || n < 0 {
			return nil, false
		}
		return scanPath(inner, fds[1:])
	}
	return value(fd, hitTyp, hit)
}

// value reads one field value the way Decode's JSON shows it.
func value(fd protoreflect.FieldDescriptor, typ protowire.Type, b []byte) (any, bool) {
	num := func(s string) (any, bool) { return json.Number(s), true }
	switch typ {
	case protowire.VarintType:
		v, n := protowire.ConsumeVarint(b)
		if n < 0 {
			return nil, false
		}
		switch fd.Kind() {
		case protoreflect.BoolKind:
			return v != 0, true
		case protoreflect.Int32Kind:
			return num(strconv.FormatInt(int64(int32(v)), 10))
		case protoreflect.Int64Kind:
			return strconv.FormatInt(int64(v), 10), true
		case protoreflect.Uint32Kind:
			return num(strconv.FormatUint(uint64(uint32(v)), 10))
		case protoreflect.Uint64Kind:
			return strconv.FormatUint(v, 10), true
		case protoreflect.Sint32Kind:
			return num(strconv.FormatInt(int64(int32(protowire.DecodeZigZag(v&math.MaxUint32))), 10))
		case protoreflect.Sint64Kind:
			return strconv.FormatInt(protowire.DecodeZigZag(v), 10), true
		case protoreflect.EnumKind:
			if ev := fd.Enum().Values().ByNumber(protoreflect.EnumNumber(int32(v))); ev != nil {
				return string(ev.Name()), true
			}
			return num(strconv.FormatInt(int64(int32(v)), 10))
		}
	case protowire.Fixed32Type:
		v, n := protowire.ConsumeFixed32(b)
		if n < 0 {
			return nil, false
		}
		switch fd.Kind() {
		case protoreflect.FloatKind:
			return float(float64(math.Float32frombits(v)), 32)
		case protoreflect.Fixed32Kind:
			return num(strconv.FormatUint(uint64(v), 10))
		case protoreflect.Sfixed32Kind:
			return num(strconv.FormatInt(int64(int32(v)), 10))
		}
	case protowire.Fixed64Type:
		v, n := protowire.ConsumeFixed64(b)
		if n < 0 {
			return nil, false
		}
		switch fd.Kind() {
		case protoreflect.DoubleKind:
			return float(math.Float64frombits(v), 64)
		case protoreflect.Fixed64Kind:
			return strconv.FormatUint(v, 10), true
		case protoreflect.Sfixed64Kind:
			return strconv.FormatInt(int64(v), 10), true
		}
	case protowire.BytesType:
		v, n := protowire.ConsumeBytes(b)
		if n < 0 {
			return nil, false
		}
		switch fd.Kind() {
		case protoreflect.StringKind:
			return string(v), true
		case protoreflect.BytesKind:
			return base64.StdEncoding.EncodeToString(v), true
		case protoreflect.MessageKind:
			if fd.Message().FullName() == "google.protobuf.Timestamp" {
				return timestamp(v)
			}
		}
	}
	return nil, false
}

func float(f float64, bits int) (any, bool) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, false
	}
	return json.Number(strconv.FormatFloat(f, 'g', -1, bits)), true
}

// timestamp reads a google.protobuf.Timestamp as RFC 3339 in UTC.
func timestamp(b []byte) (any, bool) {
	var secs, nanos int64
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 || typ != protowire.VarintType {
			return nil, false
		}
		b = b[n:]
		v, m := protowire.ConsumeVarint(b)
		if m < 0 {
			return nil, false
		}
		b = b[m:]
		switch num {
		case 1:
			secs = int64(v)
		case 2:
			nanos = int64(int32(v))
		}
	}
	return time.Unix(secs, nanos).UTC().Format(time.RFC3339Nano), true
}
