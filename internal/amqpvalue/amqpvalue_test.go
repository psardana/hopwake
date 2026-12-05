package amqpvalue

import "testing"

func TestText(t *testing.T) {
	cases := map[string]string{
		"\xa1\tdev-00005":                      "dev-00005",                // what IoT Hub routing hands Kafka readers
		"\xa3\x09Telemetry":                    "Telemetry",                // symbol
		"\xb1\x00\x00\x00\x03abc":              "abc",                      // str32
		"\x83\x00\x00\x01\xa1\xf4\xebS\xc0":    "2026-11-19T17:47:05.536Z", // timestamp, as IoT Hub enqueued it
		"\x81\xff\xff\xff\xff\xff\xff\xff\xfe": "-2",
		"\x80\x00\x00\x00\x00\x00\x00\x00\x2a": "42",
		"dev-00005":                            "dev-00005",   // plain text stays
		"\xa1\x05dev":                          "\xa1\x05dev", // the length does not fit: left alone
		"":                                     "",
	}
	for in, want := range cases {
		if got := Text([]byte(in)); got != want {
			t.Errorf("%q: got %q, want %q", in, got, want)
		}
	}
}
