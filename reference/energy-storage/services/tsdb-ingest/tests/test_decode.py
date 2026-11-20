import json
import os
import unittest
from pathlib import Path

from tsdb_ingest.decode import DecodeError, Decoder, UnknownType, load_manifest
from tsdb_ingest.records import BAD, NS, ROW, SKIPPED, Reader, SkipFault, time_of

DESCRIPTORS = os.environ.get("TSDB_DESCRIPTORS") or str(Path(__file__).resolve().parent.parent / "protos.desc")
POINT = "energy.series.SeriesPoint"
MEASUREMENT = "energy.measurements.Measurement"


def load():
    manifest = load_manifest(os.path.splitext(DESCRIPTORS)[0] + ".json")
    return Decoder(DESCRIPTORS, own_files=set(manifest["files"]) - set(manifest["skipped"]))


class DecoderTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dec = load()

    def sample(self, **fields):
        msg = self.dec.message_class(POINT)()
        for k, v in fields.items():
            setattr(msg, k, v)
        return msg.SerializePartialToString()

    def test_types(self):
        types = self.dec.types()
        self.assertIn(POINT, types)
        self.assertIn(MEASUREMENT, types)
        self.assertNotIn("google.protobuf.Timestamp", types)  # standard imports are not decodable types, as in Go

    def test_series_point(self):
        doc, text = self.dec.decode(POINT, self.sample(system_id=100042, time=1731900000, case_temp_c=21.5, soc_percent=21.0, mode=0))
        # uint64 as text, float32 by its shortest digits, set zero values kept (proto2 presence)
        self.assertEqual(doc, {"system_id": 100042, "time": "1731900000", "case_temp_c": 21.5, "soc_percent": 21.0, "mode": 0})
        self.assertEqual(json.loads(text), doc)
        self.assertIn('"soc_percent":21,', text)  # 21, not 21.0, as protojson writes it

    def test_float32_shortest(self):
        doc, text = self.dec.decode(POINT, self.sample(system_id=1, time=2, battery_voltage_v=51.3))
        self.assertEqual(doc["battery_voltage_v"], 51.3)
        self.assertIn('"battery_voltage_v":51.3', text)

    def test_timestamp_field(self):
        msg = self.dec.message_class(MEASUREMENT)()
        msg.measured_at.seconds = 1731900000
        msg.measured_at.nanos = 500_000_000
        with self.assertRaisesRegex(DecodeError, "required field counters not set"):
            self.dec.decode(MEASUREMENT, msg.SerializePartialToString())
        msg.counters.SetInParent()
        with self.assertRaisesRegex(DecodeError, "required field house_wh not set"):
            self.dec.decode(MEASUREMENT, msg.SerializePartialToString())  # counters.house_wh
        for f in ("house_wh", "pv_wh", "grid_import_wh", "grid_export_wh", "battery_charge_wh", "battery_discharge_wh"):
            setattr(msg.counters, f, 0)
        doc, _ = self.dec.decode(MEASUREMENT, msg.SerializePartialToString())
        self.assertEqual(doc["measured_at"], "2024-11-18T03:20:00.500Z")
        self.assertEqual(doc["counters"]["house_wh"], 0)
        self.assertEqual(time_of(doc, "measured_at,timestamp,time"), 1731900000 * NS + 500_000_000)

    def test_required_missing(self):
        with self.assertRaisesRegex(DecodeError, "required field time not set"):
            self.dec.decode(POINT, self.sample(system_id=100042))

    def test_garbage(self):
        with self.assertRaises(DecodeError):
            self.dec.decode(POINT, b"\xff\xff\xff\xff")

    def test_unknown_type(self):
        with self.assertRaises(UnknownType):
            self.dec.decode("no.such.Type", b"")


class ReaderTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dec = load()

    def payload(self, **fields):
        msg = self.dec.message_class(POINT)()
        for k, v in fields.items():
            setattr(msg, k, v)
        return msg.SerializePartialToString()

    def reader(self, fault=None, **kw):
        args = dict(fixed_type=POINT, key_field="system_id", time_fields="time", fault=fault)
        args.update(kw)
        return Reader(self.dec, **args)

    def test_row(self):
        kind, row = self.reader().read(b"EMS0000042", self.payload(system_id=100042, time=1731900000, case_temp_c=21.5), [])
        self.assertEqual(kind, ROW)
        self.assertEqual((row.key, row.message_type, row.at_ns), ("100042", POINT, 1731900000 * NS))
        self.assertEqual(json.loads(row.data), {"system_id": 100042, "time": "1731900000", "case_temp_c": 21.5})
        key, mtype, at, data = row.params()
        self.assertEqual(at.isoformat(), "2024-11-18T03:20:00+00:00")

    def test_large_system_id_key(self):
        # fmt.Sprint of a float64, as the Go stand-in keys the row
        kind, row = self.reader().read(None, self.payload(system_id=1000420, time=1), None)
        self.assertEqual((kind, row.key), (ROW, "1.00042e+06"))

    def test_kafka_key_and_header_type(self):
        r = self.reader(fixed_type="", key_field="")
        headers = [("MessageType", b"no.such.Type"), ("other", b"x"), ("MessageType", POINT.encode())]
        kind, row = r.read(b"EMS0000042", self.payload(system_id=1, time=2), headers)
        self.assertEqual((kind, row.key, row.message_type), (ROW, "EMS0000042", POINT))
        self.assertEqual(r.read(None, self.payload(system_id=1, time=2), headers)[0], BAD)  # empty key
        self.assertEqual(r.read(b"k", self.payload(system_id=1, time=2), [])[0], BAD)  # no type

    def test_bad(self):
        r = self.reader()
        self.assertEqual(r.read(None, self.payload(system_id=1), [])[0], BAD)
        self.assertEqual(r.read(None, b"\x00garbage", [])[0], BAD)
        self.assertEqual(r.read(None, None, [])[0], BAD)
        self.assertEqual(self.reader(key_field="nope").read(None, self.payload(system_id=1, time=2), [])[0], BAD)
        self.assertEqual(self.reader(time_fields="case_temp_c").read(None, self.payload(system_id=1, time=2), [])[0], BAD)

    def test_skip_fault(self):
        now = [0.0]
        r = self.reader(fault=SkipFault("100042", "10s", clock=lambda: now[0]))
        p = self.payload(system_id=100042, time=1731900000)
        self.assertEqual(r.read(None, p, [])[0], ROW)
        now[0] = 10.0
        self.assertEqual(r.read(None, p, [])[0], SKIPPED)
        self.assertEqual(r.read(None, self.payload(system_id=100043, time=1731900000), [])[0], ROW)
        # a record that is bad anyway counts as bad, not skipped
        self.assertEqual(r.read(None, self.payload(system_id=100042), [])[0], BAD)


if __name__ == "__main__":
    unittest.main()
