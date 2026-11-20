//! Payload samples (ADR 0035): the capture list a hook follows, and how a
//! payload of a watched device is prepared before it is sent.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value};

use crate::follow::{get_json, Follow};

/// What a redacted field's value is replaced with.
pub const REDACTED: &str = "\u{2039}redacted\u{203a}";

/// The largest prepared payload sent; a larger one is not sent at all.
pub const MAX_PAYLOAD_BYTES: usize = 16 * 1024;

/// Prepares a payload as the contract says: only a JSON object is kept, the
/// fields at the dotted paths in `redact` are replaced by [`REDACTED`], and
/// the compact JSON is returned when it is at most [`MAX_PAYLOAD_BYTES`].
pub fn prepare_payload<S: AsRef<str>>(payload: &[u8], redact: &[S]) -> Option<String> {
    let Ok(Value::Object(mut doc)) = serde_json::from_slice::<Value>(payload) else {
        return None;
    };
    for p in redact {
        let path: Vec<&str> = p.as_ref().split('.').collect();
        redact_path(&mut doc, &path);
    }
    let out = serde_json::to_string(&Value::Object(doc)).ok()?;
    (out.len() <= MAX_PAYLOAD_BYTES).then_some(out)
}

fn redact_path(m: &mut Map<String, Value>, path: &[&str]) {
    let Some(v) = m.get_mut(path[0]) else { return };
    if path.len() == 1 {
        *v = Value::String(REDACTED.to_string());
        return;
    }
    match v {
        Value::Object(o) => redact_path(o, &path[1..]),
        Value::Array(a) => {
            for e in a {
                if let Value::Object(o) = e {
                    redact_path(o, &path[1..]);
                }
            }
        }
        _ => {}
    }
}

/// One capture list: the project's redact list and when each watch ends.
#[derive(Debug, Default)]
pub(crate) struct List {
    pub(crate) redact: Vec<String>,
    until: HashMap<String, SystemTime>,
}

impl List {
    pub(crate) fn watching(&self, device: &str, now: SystemTime) -> bool {
        self.until.get(device).is_some_and(|t| *t > now)
    }
}

/// A copy of the capture list, refreshed in the background. Until the first
/// list arrives nothing is watched.
pub(crate) struct Capture {
    list: Arc<RwLock<Option<Arc<List>>>>,
    follow: Follow,
}

impl Capture {
    /// Follows `{base}/api/capture` until stopped.
    pub(crate) fn follow(agent: ureq::Agent, base: &str, token: Option<String>) -> Capture {
        let list = Arc::new(RwLock::new(None));
        let url = format!("{}/api/capture", base.trim_end_matches('/'));
        let copy = list.clone();
        let follow = Follow::start("hopwake-capture", move || {
            // A failed fetch keeps the copy we have.
            if let Some(l) = get_json(&agent, &url, token.as_deref()).and_then(parse_list) {
                *copy.write().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(l));
            }
        });
        Capture { list, follow }
    }

    /// The list, when it says the device is watched now.
    pub(crate) fn watched(&self, device: &str, now: SystemTime) -> Option<Arc<List>> {
        let list = self.list.read().unwrap_or_else(|e| e.into_inner()).clone()?;
        list.watching(device, now).then_some(list)
    }

    pub(crate) fn stop(&self) {
        self.follow.stop();
    }
}

/// `{"redact": [...], "watches": [{"device": ..., "until": RFC 3339}]}`.
/// A list that cannot be read in full is no list, as in the Go hook.
pub(crate) fn parse_list(v: Value) -> Option<List> {
    let redact = v
        .get("redact")?
        .as_array()?
        .iter()
        .map(|r| r.as_str().map(str::to_string))
        .collect::<Option<Vec<_>>>()?;
    let mut until = HashMap::new();
    match v.get("watches") {
        None | Some(Value::Null) => {}
        Some(Value::Array(ws)) => {
            for w in ws {
                let device = w.get("device").and_then(Value::as_str).unwrap_or("").to_string();
                let t = match w.get("until") {
                    Some(Value::String(s)) => parse_rfc3339(s)?,
                    None | Some(Value::Null) => UNIX_EPOCH, // no end given: not watched
                    Some(_) => return None,
                };
                until.insert(device, t);
            }
        }
        Some(_) => return None,
    }
    Some(List { redact, until })
}

/// Reads an RFC 3339 time such as `2026-11-20T15:00:00Z` or
/// `2026-11-20T16:00:00.5+01:00`.
pub(crate) fn parse_rfc3339(s: &str) -> Option<SystemTime> {
    let b = s.as_bytes();
    let num = |from: usize, len: usize| -> Option<i64> {
        let d = b.get(from..from + len)?;
        if !d.iter().all(u8::is_ascii_digit) {
            return None;
        }
        Some(d.iter().fold(0, |n, c| n * 10 + i64::from(c - b'0')))
    };
    let sep = |at: usize, c: &[u8]| b.get(at).is_some_and(|x| c.contains(x));
    if !(sep(4, b"-") && sep(7, b"-") && sep(10, b"Tt") && sep(13, b":") && sep(16, b":")) {
        return None;
    }
    let (year, month, day) = (num(0, 4)?, num(5, 2)?, num(8, 2)?);
    let (hour, min, sec) = (num(11, 2)?, num(14, 2)?, num(17, 2)?);
    if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) || hour > 23 || min > 59 || sec > 59 {
        return None;
    }
    let mut i = 19;
    let mut nanos: u32 = 0;
    if sep(i, b".") {
        i += 1;
        let start = i;
        while b.get(i).is_some_and(u8::is_ascii_digit) {
            if i - start < 9 {
                nanos = nanos * 10 + u32::from(b[i] - b'0');
            }
            i += 1;
        }
        if i == start {
            return None;
        }
        for _ in (i - start)..9 {
            nanos *= 10;
        }
    }
    let offset = match b.get(i) {
        Some(b'Z' | b'z') if i + 1 == b.len() => 0,
        Some(sign @ (b'+' | b'-')) if i + 6 == b.len() && sep(i + 3, b":") => {
            let (h, m) = (num(i + 1, 2)?, num(i + 4, 2)?);
            if h > 23 || m > 59 {
                return None;
            }
            let o = h * 3600 + m * 60;
            if *sign == b'-' {
                -o
            } else {
                o
            }
        }
        _ => return None,
    };
    let secs = days_from_civil(year, month) + day - 1;
    let secs = secs * 86_400 + hour * 3600 + min * 60 + sec - offset;
    let whole = if secs >= 0 {
        UNIX_EPOCH.checked_add(Duration::from_secs(secs as u64))?
    } else {
        UNIX_EPOCH.checked_sub(Duration::from_secs(secs.unsigned_abs()))?
    };
    whole.checked_add(Duration::from_nanos(u64::from(nanos)))
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Days from 1970-01-01 to the first of the month (proleptic Gregorian).
fn days_from_civil(year: i64, month: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12; // March is 0
    let doy = (153 * mp + 2) / 5;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}
