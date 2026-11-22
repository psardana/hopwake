import unittest

from series_ingest.gofmt import go_float, go_sprint, json_float, to_json
from series_ingest.records import NS, lookup, parse_int64, parse_rfc3339, time_of, to_datetime


class GoFormatTest(unittest.TestCase):
    def test_sprint_floats(self):
        # fmt.Sprint of what json.Unmarshal gives, checked against Go.
        cases = {
            100020: "100020",
            999999: "999999",
            1000000: "1e+06",
            4294967295: "4.294967295e+09",
            123456.5: "123456.5",
            0.0001: "0.0001",
            0.00001: "1e-05",
            1e21: "1e+21",
            1e20: "1e+20",
            -0.0: "-0",
            1e-7: "1e-07",
            1.5e300: "1.5e+300",
            3.4028234663852886e38: "3.4028234663852886e+38",
            0.1: "0.1",
            21.0: "21",
        }
        for v, want in cases.items():
            self.assertEqual(go_float(float(v)), want, v)

    def test_sprint_other(self):
        self.assertEqual(go_sprint("SN00000020"), "SN00000020")
        self.assertEqual(go_sprint(True), "true")
        self.assertEqual(go_sprint(None), "<nil>")
        self.assertEqual(go_sprint({"b": 1, "a": [1, "x"]}), "map[a:[1 x] b:1]")
        self.assertEqual(go_sprint([1, 2.5]), "[1 2.5]")

    def test_json_float(self):
        cases = {21.0: "21", 1e-7: "1e-7", 1.5e-7: "1.5e-7", 1e21: "1e+21", 1e20: "100000000000000000000",
                 0.1: "0.1", 1e-6: "0.000001", 123.25: "123.25", -2.5e-9: "-2.5e-9", -0.0: "-0"}
        for v, want in cases.items():
            self.assertEqual(json_float(v), want, v)

    def test_to_json(self):
        self.assertEqual(to_json({"a": 1, "b": [21.0, "x", True, None]}), '{"a":1,"b":[21,"x",true,null]}')


class LookupTest(unittest.TestCase):
    doc = {"a": {"b": [{"c": 1}, {"c": 2}]}, "assetId": 100042}

    def test_paths(self):
        self.assertEqual(lookup(self.doc, "assetId"), (100042, True))
        self.assertEqual(lookup(self.doc, "a.b[1].c"), (2, True))
        self.assertEqual(lookup(self.doc, "a.b[+0].c"), (1, True))
        self.assertEqual(lookup(self.doc, "a.b[2].c"), (None, False))
        self.assertEqual(lookup(self.doc, "a.b[-1]"), (None, False))
        self.assertEqual(lookup(self.doc, "a.x"), (None, False))
        self.assertEqual(lookup(self.doc, "assetId.x"), (None, False))


class TimeTest(unittest.TestCase):
    def test_rfc3339(self):
        # Unix nanoseconds as Go's time.Parse(time.RFC3339Nano, ...) gives them; None where it fails.
        cases = {
            "2024-01-02T03:04:05Z": 1704164645000000000,
            "2024-01-02T03:04:05.123456789+02:00": 1704157445123456789,
            "2024-01-02T03:04:05,5Z": 1704164645500000000,
            "2024-01-02T03:04:05.1234567891Z": 1704164645123456789,
            "2024-01-02T03:04:05.000Z": 1704164645000000000,
            "2024-01-02T03:04:05+24:00": 1704078245000000000,
            "2024-01-02T03:04:05+23:59": 1704078305000000000,
            "2024-01-02T03:04:05+23:60": 1704078245000000000,
            "2024-01-02T03:04:05-00:30": 1704166445000000000,
            "2024-02-29T00:00:00Z": 1709164800000000000,
            "0000-01-01T00:00:00Z": -62167219200 * NS,
            "2024-01-02t03:04:05Z": None,
            "2024-01-02T03:04:05z": None,
            "2024-1-02T03:04:05Z": None,
            "2024-01-02T24:00:00Z": None,
            "2024-02-30T03:04:05Z": None,
            "2023-02-29T00:00:00Z": None,
            "2024-00-10T00:00:00Z": None,
            "2024-01-00T00:00:00Z": None,
            "2024-01-02T03:04:60Z": None,
            "2024-01-02T03:04:05+25:00": None,
            "2024-01-02T03:04:05+99:99": None,
            "2024-01-02T03:04:05.Z": None,
            "2024-01-02T03:04:05+0200": None,
            "2024-01-02T03:04:05.5": None,
            "2024-01-02 03:04:05Z": None,
        }
        for s, want in cases.items():
            self.assertEqual(parse_rfc3339(s), want, s)

    def test_parse_int64(self):
        cases = {"+5": 5, "-5": -5, "05": 5, "-0": 0, " 5": None, "5_0": None, "": None,
                 "9223372036854775807": 9223372036854775807, "9223372036854775808": None, "١": None}
        for s, want in cases.items():
            self.assertEqual(parse_int64(s), want, s)

    def test_time_of(self):
        fields = "measured_at,timestamp,time"
        # uint64 seconds arrive as text: time.Unix(n, 0)
        self.assertEqual(time_of({"time": "1731900000"}, "time"), 1731900000 * NS)
        self.assertEqual(time_of({"time": 1731900000}, "time"), 1731900000 * NS)
        self.assertEqual(time_of({"time": 1731900000.9}, "time"), 1731900000 * NS)
        self.assertEqual(time_of({"measured_at": "2024-11-18T03:20:00.5Z"}, fields), 1731900000500000000)
        # first field that holds a time wins; others are passed over
        self.assertEqual(time_of({"measured_at": "soon", "timestamp": True, "time": "7"}, fields), 7 * NS)
        self.assertEqual(time_of({"timestamp": "8", "time": "7"}, " time , timestamp"), 7 * NS)
        self.assertIsNone(time_of({"time": "18446744073709551615"}, "time"))
        self.assertIsNone(time_of({"other": 1}, fields))
        # Go's zero time counts as none
        self.assertIsNone(time_of({"time": "-62135596800"}, "time"))
        self.assertIsNone(time_of({"time": "0001-01-01T00:00:00Z"}, "time"))

    def test_to_datetime(self):
        self.assertEqual(to_datetime(1704164645123456789).isoformat(), "2024-01-02T03:04:05.123456+00:00")
        self.assertEqual(to_datetime(-1).isoformat(), "1969-12-31T23:59:59.999999+00:00")
        with self.assertRaises(OverflowError):
            to_datetime(10**20 * NS)


if __name__ == "__main__":
    unittest.main()
