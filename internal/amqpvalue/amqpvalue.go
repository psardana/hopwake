// Package amqpvalue reads header values that were written as AMQP 1.0 typed
// values. Azure Event Hubs hands the application properties and annotations
// of messages sent over AMQP to Kafka readers as headers holding the AMQP
// encoding, not the text: IoT Hub's iothub-connection-device-id arrives as
// 0xa1, a length byte, then the device ID.
package amqpvalue

import (
	"encoding/binary"
	"strconv"
	"time"
	"unicode/utf8"
)

// Text returns a header value as text: the value an AMQP-encoded string,
// symbol, binary, integer or timestamp holds, or the bytes as they are.
//
// Only values that are not valid UTF-8 are read as AMQP, and only when one
// whole AMQP value fills them, so plain text headers never change. Every
// constructor read here is a byte from 0x80 up, which cannot start UTF-8.
func Text(b []byte) string {
	if len(b) == 0 || utf8.Valid(b) {
		return string(b)
	}
	if s, ok := decode(b); ok {
		return s
	}
	return string(b)
}

func decode(b []byte) (string, bool) {
	body := b[1:]
	switch b[0] {
	case 0xa0, 0xa1, 0xa3: // vbin8, str8-utf8, sym8: one length byte
		if len(body) >= 1 && int(body[0]) == len(body)-1 {
			return string(body[1:]), true
		}
	case 0xb0, 0xb1, 0xb3: // vbin32, str32-utf8, sym32: four length bytes
		if len(body) >= 4 && int(binary.BigEndian.Uint32(body)) == len(body)-4 {
			return string(body[4:]), true
		}
	case 0x80: // ulong
		if len(body) == 8 {
			return strconv.FormatUint(binary.BigEndian.Uint64(body), 10), true
		}
	case 0x81: // long
		if len(body) == 8 {
			return strconv.FormatInt(int64(binary.BigEndian.Uint64(body)), 10), true
		}
	case 0x83: // timestamp: milliseconds since the Unix epoch
		if len(body) == 8 {
			return time.UnixMilli(int64(binary.BigEndian.Uint64(body))).UTC().Format(time.RFC3339Nano), true
		}
	}
	return "", false
}
