//! Response bodies, encoded byte for byte as Go's encoding/json writes them:
//! times in RFC 3339 with trailing zeros trimmed, `data` compacted, `<`, `>`
//! and `&` escaped, and a newline at the end.

use std::io;
use std::time::{Duration, SystemTime};

use serde::Serialize;
use serde_json::value::RawValue;

/// One row of a system's time series.
#[derive(Debug, Serialize)]
pub struct Point {
    #[serde(rename = "systemId")]
    pub system_id: String,
    pub time: String,
    pub data: Box<RawValue>,
}

/// One last value of a controller.
#[derive(Debug, Serialize)]
pub struct Latest {
    pub serial: String,
    pub message_type: String,
    pub measurement_time: String,
    #[serde(rename = "serverTime")]
    pub server_time: String,
    pub data: Box<RawValue>,
}

/// A time as Go's `time.Time` marshals in UTC (RFC 3339, nanoseconds, zeros trimmed).
pub fn go_time(t: SystemTime) -> String {
    hopwake_hook::format_time(t, Duration::ZERO)
}

/// `None` when `data` is not JSON; Go then writes no body at all.
pub fn point(system: &str, time: SystemTime, data: &str) -> Option<Point> {
    Some(Point { system_id: system.to_string(), time: go_time(time), data: raw(data)? })
}

pub fn latest(serial: &str, message_type: &str, measurement_time: SystemTime, server_time: SystemTime, data: &str) -> Option<Latest> {
    Some(Latest {
        serial: serial.to_string(),
        message_type: message_type.to_string(),
        measurement_time: go_time(measurement_time),
        server_time: go_time(server_time),
        data: raw(data)?,
    })
}

fn raw(data: &str) -> Option<Box<RawValue>> {
    RawValue::from_string(compact(data)).ok()
}

/// JSON text without insignificant whitespace, with the characters Go
/// escapes for HTML safety escaped, as Go does to a `json.RawMessage`.
pub fn compact(src: &str) -> String {
    let mut out = String::with_capacity(src.len());
    let (mut in_string, mut escaped) = (false, false);
    for c in src.chars() {
        if let Some(e) = html_escape(c) {
            out.push_str(e);
            escaped = false;
            continue;
        }
        if in_string {
            out.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
            continue;
        }
        match c {
            ' ' | '\t' | '\n' | '\r' => {}
            '"' => {
                in_string = true;
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    out
}

fn html_escape(c: char) -> Option<&'static str> {
    Some(match c {
        '<' => "\\u003c",
        '>' => "\\u003e",
        '&' => "\\u0026",
        '\u{2028}' => "\\u2028",
        '\u{2029}' => "\\u2029",
        _ => return None,
    })
}

/// serde_json's escaping plus Go's HTML-safe escapes.
struct GoFormatter;

impl serde_json::ser::Formatter for GoFormatter {
    fn write_string_fragment<W: ?Sized + io::Write>(&mut self, w: &mut W, fragment: &str) -> io::Result<()> {
        let mut start = 0;
        for (i, c) in fragment.char_indices() {
            if let Some(e) = html_escape(c) {
                w.write_all(&fragment.as_bytes()[start..i])?;
                w.write_all(e.as_bytes())?;
                start = i + c.len_utf8();
            }
        }
        w.write_all(&fragment.as_bytes()[start..])
    }
}

/// What was served for one reading, as the payload of its mark: the item
/// in the response, as a JSON object with the field names served. Empty, so
/// not sent, for a reading whose data is not JSON (no item was served).
pub fn sample<T: Serialize>(item: Option<&T>) -> Vec<u8> {
    item.and_then(|i| serde_json::to_vec(i).ok()).unwrap_or_default()
}

/// The body Go's `json.NewEncoder(w).Encode(v)` writes.
pub fn encode<T: Serialize>(v: &T) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut ser = serde_json::Serializer::with_formatter(&mut buf, GoFormatter);
    // Serializing these structs to memory cannot fail.
    v.serialize(&mut ser).expect("encode response");
    buf.push(b'\n');
    buf
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::UNIX_EPOCH;

    fn at(secs: u64, nanos: u32) -> SystemTime {
        UNIX_EPOCH + Duration::new(secs, nanos)
    }

    #[test]
    fn times_as_go_writes_them() {
        assert_eq!(go_time(at(1_794_996_000, 0)), "2026-11-18T10:00:00Z");
        assert_eq!(go_time(at(1_794_996_000, 750_000_000)), "2026-11-18T10:00:00.75Z");
        assert_eq!(go_time(at(1_794_996_000, 123_456_000)), "2026-11-18T10:00:00.123456Z");
        assert_eq!(go_time(at(1_794_996_000, 1_000)), "2026-11-18T10:00:00.000001Z");
    }

    #[test]
    fn compacts_jsonb_text() {
        assert_eq!(compact(r#"{"a": 1, "b": [1, 2.50, true, null]}"#), r#"{"a":1,"b":[1,2.50,true,null]}"#);
        assert_eq!(compact("{\n\t\"a b\": \"x  y\"\r\n}"), r#"{"a b":"x  y"}"#);
        assert_eq!(compact(r#"{"q": "say \"hi\" \\", "z": 0}"#), r#"{"q":"say \"hi\" \\","z":0}"#);
        assert_eq!(compact(r#"{"h": "<b>&</b>"}"#), r#"{"h":"\u003cb\u003e\u0026\u003c/b\u003e"}"#);
        assert_eq!(compact("{\"s\": \"a\u{2028}b\u{2029}\"}"), r#"{"s":"a\u2028b\u2029"}"#);
        assert_eq!(compact(r#"{"u": "ü €", "e": "\u0001"}"#), r#"{"u":"ü €","e":"\u0001"}"#);
    }

    #[test]
    fn raw_points() {
        let p = point("100030", at(1_794_996_000, 500_000_000), r#"{"systemId": "100030", "house_kwh": 1.25}"#).unwrap();
        assert_eq!(
            String::from_utf8(encode(&vec![p])).unwrap(),
            "[{\"systemId\":\"100030\",\"time\":\"2026-11-18T10:00:00.5Z\",\"data\":{\"systemId\":\"100030\",\"house_kwh\":1.25}}]\n"
        );
        assert!(point("1", at(0, 0), "{not json").is_none());
    }

    #[test]
    fn latest_values() {
        let x = latest("EMS0000042", "energy.measurements.Measurement", at(1_794_996_000, 0), at(1_794_996_001, 20_000_000), r#"{"v": 3}"#).unwrap();
        assert_eq!(
            String::from_utf8(encode(&vec![x])).unwrap(),
            "[{\"serial\":\"EMS0000042\",\"message_type\":\"energy.measurements.Measurement\",\
             \"measurement_time\":\"2026-11-18T10:00:00Z\",\"serverTime\":\"2026-11-18T10:00:01.02Z\",\"data\":{\"v\":3}}]\n"
        );
    }

    #[test]
    fn samples_are_the_served_items() {
        let x = latest("EMS0000042", "m", at(1_794_996_000, 0), at(1_794_996_001, 0), r#"{"v": 3}"#).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&sample(Some(&x))).unwrap();
        assert_eq!(
            v,
            serde_json::json!({"serial": "EMS0000042", "message_type": "m", "measurement_time": "2026-11-18T10:00:00Z",
                "serverTime": "2026-11-18T10:00:01Z", "data": {"v": 3}})
        );
        assert!(sample::<Latest>(None).is_empty());
    }

    #[test]
    fn empty_list_and_string_escapes() {
        assert_eq!(encode(&Vec::<Point>::new()), b"[]\n");
        let x = latest("S", "a<b>&\"c\"\n\u{8}\u{c}\u{1f}\u{2028}", at(0, 0), at(0, 0), "{}").unwrap();
        let s = String::from_utf8(encode(&x)).unwrap();
        assert!(s.contains(r#""message_type":"a\u003cb\u003e\u0026\"c\"\n\b\f\u001f\u2028""#), "{s}");
    }
}
