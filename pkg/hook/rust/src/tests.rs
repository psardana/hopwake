use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use serde_json::Value;

use super::*;
use crate::sender::{MAX_BATCH, QUEUE_LIMIT};

/// What the stand-in has seen and what it answers.
#[derive(Default)]
struct Seen {
    bodies: Mutex<Vec<String>>,
    capture: Mutex<Option<String>>, // the capture list it serves; None answers 500
    capture_auth: Mutex<Vec<String>>, // the Authorization header of each capture list fetch
}

/// A stand-in for Hopwake: takes trace exports and serves one alias pair
/// and a capture list.
struct Server {
    base: String,
    seen: Arc<Seen>,
}

impl Server {
    fn start() -> Server {
        let ln = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", ln.local_addr().unwrap());
        let seen = Arc::new(Seen::default());
        let s = seen.clone();
        thread::spawn(move || {
            for conn in ln.incoming().flatten() {
                let s = s.clone();
                thread::spawn(move || serve(conn, &s));
            }
        });
        Server { base, seen }
    }

    /// Serves a capture list that watches each device until the given
    /// number of seconds from now (negative: a watch that has ended).
    fn watch(&self, redact: &[&str], watches: &[(&str, i64)]) {
        let watches: Vec<Value> = watches
            .iter()
            .map(|(d, secs)| {
                let now = SystemTime::now();
                let until = if *secs >= 0 {
                    now + Duration::from_secs(*secs as u64)
                } else {
                    now - Duration::from_secs(secs.unsigned_abs())
                };
                serde_json::json!({"device": d, "until": format_time(until, Duration::from_secs(1))})
            })
            .collect();
        let list = serde_json::json!({"redact": redact, "watches": watches});
        *self.seen.capture.lock().unwrap() = Some(list.to_string());
    }

    fn spans(&self) -> Vec<Value> {
        let mut out = Vec::new();
        for body in self.seen.bodies.lock().unwrap().iter() {
            let v: Value = serde_json::from_str(body).unwrap();
            for rs in v["resourceSpans"].as_array().unwrap() {
                assert_eq!(rs["resource"]["attributes"][0]["key"], "service.name");
                for ss in rs["scopeSpans"].as_array().unwrap() {
                    out.extend(ss["spans"].as_array().unwrap().iter().cloned());
                }
            }
        }
        out
    }
}

fn serve(conn: TcpStream, seen: &Seen) {
    let mut w = conn.try_clone().unwrap();
    let mut r = BufReader::new(conn);
    loop {
        let mut line = String::new();
        if r.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let mut len = 0;
        let mut auth = String::new();
        loop {
            let mut h = String::new();
            if r.read_line(&mut h).unwrap_or(0) == 0 {
                return;
            }
            let h = h.trim_end();
            if h.is_empty() {
                break;
            }
            if let Some((k, v)) = h.split_once(':') {
                if k.eq_ignore_ascii_case("content-length") {
                    len = v.trim().parse().unwrap();
                } else if k.eq_ignore_ascii_case("authorization") {
                    auth = v.trim().to_string();
                }
            }
        }
        let mut body = vec![0; len];
        r.read_exact(&mut body).unwrap();
        let (status, answer) = if line.starts_with("GET /api/aliases") {
            ("200 OK", r#"[{"kind":"assetId","value":"100042","device":"SN00000042"}]"#.to_string())
        } else if line.starts_with("GET /api/capture") {
            seen.capture_auth.lock().unwrap().push(auth);
            match seen.capture.lock().unwrap().clone() {
                Some(list) => ("200 OK", list),
                None => ("500 Internal Server Error", "{}".to_string()),
            }
        } else {
            seen.bodies.lock().unwrap().push(String::from_utf8(body).unwrap());
            ("200 OK", "{}".to_string())
        };
        let resp = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{answer}",
            answer.len()
        );
        if w.write_all(resp.as_bytes()).is_err() {
            return;
        }
    }
}

fn config(endpoint: &str) -> Config {
    Config {
        tenant: Some("test".into()),
        hop: "hook:test.stored".into(),
        endpoint: Some(endpoint.into()),
        service: Some("hook-test".into()),
        time_precision: Some(Duration::from_secs(1)),
        aliases: None,
    }
}

fn attr<'a>(span: &'a Value, key: &str) -> &'a Value {
    let attrs = span["attributes"].as_array().unwrap();
    attrs.iter().find(|a| a["key"] == key).map(|a| &a["value"]).unwrap_or(&Value::Null)
}

#[test]
fn served_once_on_the_wire() {
    let srv = Server::start();
    let hook = Hook::new(config(&srv.base)).unwrap();
    hook.mark(Op::Store, "dev-00042", 1683);
    hook.mark(Op::Store, "dev-00042", 1683);
    for _ in 0..3 {
        hook.mark(Op::Serve, "dev-00042", 1683);
    }
    hook.mark(Op::Serve, "dev-00042", 1684);
    assert!(hook.flush());
    let spans = srv.spans();
    let ops: Vec<_> = spans.iter().map(|s| attr(s, "hopwake.op")["stringValue"].as_str().unwrap()).collect();
    assert_eq!(ops, ["store", "store", "serve", "serve"]);

    let s = &spans[0];
    let id = journey_id("test", "dev-00042", 1683, "");
    assert_eq!(s["traceId"], id.as_str());
    assert_eq!(s["spanId"].as_str().unwrap().len(), 16);
    assert_eq!(s["name"], "hop hook:test.stored");
    assert_eq!(s["kind"], 5);
    assert_eq!(s["startTimeUnixNano"], s["endTimeUnixNano"]);
    assert_eq!(attr(s, "hopwake.seq")["intValue"], "1683");
    assert_eq!(attr(s, "hopwake.journey.id")["stringValue"], id.as_str());
    assert!(attr(s, "hopwake.message.type").is_null());
}

#[test]
fn a_reason_goes_only_with_a_drop() {
    let srv = Server::start();
    srv.watch(&["owner.email"], &[("SN00000042", 3600)]);
    let mut c = config(&srv.base);
    c.aliases = Some(srv.base.clone());
    let hook = Hook::new(c).unwrap();
    let at = SystemTime::UNIX_EPOCH + Duration::new(1_794_996_000, 750_000_000);
    let deadline = Instant::now() + Duration::from_secs(10);
    while !hook.watching("SN00000042")
        || hook.mark_time_alias_with(Op::Drop, "assetId", "100042", "m", at, MarkOptions::new().reason("alias")).is_err()
    {
        assert!(Instant::now() < deadline, "the lists never arrived");
        thread::sleep(Duration::from_millis(20));
    }
    hook.mark_with(Op::Receive, "dev-1", 1, MarkOptions::new().reason("not sent: receive"));
    hook.mark_with(Op::Drop, "dev-1", 2, MarkOptions::new().reason("humidity_percent 140 is outside 0 to 100"));
    hook.mark(Op::Drop, "dev-1", 3);
    hook.mark_with(Op::Drop, "dev-1", 4, MarkOptions::new().reason(""));
    hook.mark_boot_with(Op::Drop, "dev-1", "7", 5, MarkOptions::new().reason("boot"));
    hook.mark_time_with(Op::Drop, "SN00000042", "m", at, MarkOptions::new().reason("time").payload(r#"{"owner":{"email":"x"}}"#));
    hook.mark_time_teach_with(Op::Drop, "SN00000042", "assetId", "100042", "m", at, MarkOptions::new().reason("teach"));
    hook.mark_with(Op::Store, "dev-1", 6, MarkOptions::new().reason("not sent: store"));
    hook.mark_with(Op::Serve, "dev-1", 7, MarkOptions::new().reason("not sent: serve"));
    hook.mark_with(Op::Route, "dev-1", 9, MarkOptions::new().reason("not sent: route"));
    assert!(hook.flush());
    let spans = srv.spans();
    let got: Vec<String> = spans
        .iter()
        .map(|s| {
            let text = |k: &str| attr(s, k)["stringValue"].as_str().map(str::to_string);
            format!(
                "{} {} {} {}",
                text("hopwake.op").unwrap(),
                attr(s, "hopwake.seq")["intValue"].as_str().unwrap(),
                text("hopwake.device.alias").unwrap_or("-".into()),
                text("hopwake.reason").unwrap_or("(none)".into()),
            )
        })
        .collect();
    assert_eq!(
        got,
        [
            "drop 0 assetId:100042 alias",
            "receive 1 - (none)",
            "drop 2 - humidity_percent 140 is outside 0 to 100",
            "drop 3 - (none)",
            "drop 4 - (none)",
            "drop 5 - boot",
            "drop 0 - time",
            "drop 0 assetId:100042 teach",
            "store 6 - (none)",
            "serve 7 - (none)",
            "route 9 - (none)",
        ]
    );
    // The options carry the payload too.
    assert_eq!(attr(&spans[6], "hopwake.payload")["stringValue"], format!(r#"{{"owner":{{"email":"{REDACTED}"}}}}"#));
}

#[test]
fn served_ids_are_bounded() {
    let hook = Hook::new(config("http://127.0.0.1:1")).unwrap();
    assert!(hook.first_serve(Op::Serve, "first"));
    for i in 1..SERVED_LIMIT {
        assert!(hook.first_serve(Op::Serve, &i.to_string()));
    }
    assert!(!hook.first_serve(Op::Serve, "first"));
    assert!(hook.first_serve(Op::Store, "first"));
    // Past the bound the hook forgets and starts again.
    assert!(hook.first_serve(Op::Serve, "one more"));
    assert!(hook.first_serve(Op::Serve, "first"));
}

#[test]
fn unknown_alias_sends_nothing() {
    let srv = Server::start();
    let mut c = config(&srv.base);
    c.aliases = Some(srv.base.clone());
    let hook = Hook::new(c).unwrap();
    let at = SystemTime::UNIX_EPOCH + Duration::new(1_794_996_000, 750_000_000);
    let typ = "telemetry.measurements.Measurement";
    let deadline = Instant::now() + Duration::from_secs(10);
    while hook.mark_time_alias(Op::Serve, "assetId", "100042", typ, at).is_err() {
        assert!(Instant::now() < deadline, "the alias list never arrived");
        thread::sleep(Duration::from_millis(20));
    }
    let before = hook.sender.counts().0;
    assert_eq!(hook.mark_time_alias(Op::Serve, "assetId", "999999", typ, at), Err(UnknownAlias));
    assert_eq!(hook.sender.counts().0, before);
    assert!(hook.flush());

    let spans = srv.spans();
    assert_eq!(spans.len(), 1);
    let id = time_journey_id("test", "SN00000042", typ, "2026-11-18T10:00:00Z");
    assert_eq!(spans[0]["traceId"], id.as_str());
    assert_eq!(attr(&spans[0], "hopwake.device.id")["stringValue"], "SN00000042");
    assert_eq!(attr(&spans[0], "hopwake.device.alias")["stringValue"], "assetId:100042");
    assert_eq!(attr(&spans[0], "hopwake.message.type")["stringValue"], typ);
    assert_eq!(attr(&spans[0], "hopwake.seq")["intValue"], "0");
}

#[test]
fn no_alias_list_means_unknown() {
    let mut c = config("http://127.0.0.1:1");
    c.aliases = Some("http://127.0.0.1:1".into());
    let hook = Hook::new(c).unwrap();
    let r = hook.mark_time_alias(Op::Serve, "assetId", "100042", "", SystemTime::now());
    assert_eq!(r, Err(UnknownAlias));
    assert_eq!(hook.sender.counts().0, 0);
}

#[test]
fn full_queue_drops_instead_of_blocking() {
    // Accepts connections but never answers: every send hangs until its timeout.
    let ln = TcpListener::bind("127.0.0.1:0").unwrap();
    let hook = Hook::new(config(&format!("http://{}", ln.local_addr().unwrap()))).unwrap();
    let n = 3 * QUEUE_LIMIT as u64;
    // A mark that waited on the hung send would take its 3 s timeout.
    let mut slowest = Duration::ZERO;
    for seq in 0..n {
        let t = Instant::now();
        hook.mark(Op::Store, "dev-00042", seq);
        slowest = slowest.max(t.elapsed());
    }
    assert!(slowest < Duration::from_secs(1), "the slowest mark took {slowest:?}");
    let (queued, dropped, waiting) = hook.sender.counts();
    assert!(waiting <= QUEUE_LIMIT);
    assert_eq!(queued + dropped, n);
    // At most a few batches left the queue while the sender hung.
    assert!(queued <= (QUEUE_LIMIT + 4 * MAX_BATCH) as u64, "{queued} queued");

    let start = Instant::now();
    drop(hook);
    assert!(start.elapsed() < CLOSE_BOUND + Duration::from_secs(1), "closing took {:?}", start.elapsed());
    drop(ln);
}

#[test]
fn unreachable_endpoint_returns_at_once() {
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let hook = Hook::new(config(&format!("http://127.0.0.1:{port}"))).unwrap();
    let mut slowest = Duration::ZERO;
    for seq in 0..1000 {
        let t = Instant::now();
        hook.mark(Op::Store, "dev-00042", seq);
        hook.mark_time(Op::Serve, "dev-00042", "t", SystemTime::now());
        slowest = slowest.max(t.elapsed());
    }
    assert!(slowest < Duration::from_secs(1), "the slowest mark took {slowest:?}");
    // Refused sends are given up on at once, so flushing does not wait out its bound.
    let start = Instant::now();
    assert!(hook.flush());
    drop(hook);
    assert!(start.elapsed() < Duration::from_secs(3), "flush and close took {:?}", start.elapsed());
}

#[test]
fn tenant_and_hop_are_required() {
    let mut c = config("http://127.0.0.1:1");
    c.hop = String::new();
    assert_eq!(Hook::new(c).unwrap_err(), Error::MissingHop);
}

#[test]
fn hook_can_be_shared_between_threads() {
    fn shareable<T: Send + Sync>() {}
    shareable::<Hook>();
}

fn wait_for(what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !ok() {
        assert!(Instant::now() < deadline, "{what}");
        thread::sleep(Duration::from_millis(20));
    }
}

const SAMPLE: &str = r#"{"device_id":"SN00000042","owner":{"email":"ops@example.org","site":"north"},"readings":[{"gps":"52.5,13.4","w":1200},{"gps":"52.6,13.5","w":800}],"power_w":2000}"#;

#[test]
fn payloads_go_only_with_watched_devices() {
    let srv = Server::start();
    srv.watch(&["owner.email", "readings.gps"], &[("SN00000042", 3600), ("SN00000044", -3600)]);
    let mut c = config(&srv.base);
    c.aliases = Some(srv.base.clone());
    let hook = Hook::new(c).unwrap();
    wait_for("SN00000042 never watched", || hook.watching("SN00000042"));
    assert!(!hook.watching("SN00000043"), "a device not on the list");
    assert!(!hook.watching("SN00000044"), "a watch that has ended");

    let at = SystemTime::UNIX_EPOCH + Duration::new(1_794_996_001, 250_000_000);
    let typ = "telemetry.measurements.Measurement";
    let built = AtomicBool::new(false);
    let build = || {
        built.store(true, Ordering::SeqCst);
        SAMPLE.to_string()
    };
    hook.mark_time_with_payload(Op::Store, "SN00000042", typ, at, SAMPLE);
    hook.mark_time_with_payload(Op::Store, "SN00000043", typ, at, Payload::lazy(build));
    hook.mark_time_with_payload(Op::Store, "SN00000044", typ, at, Payload::lazy(build));
    hook.mark_with_payload(Op::Store, "SN00000042", 7, "[1, 2]"); // not an object: not sent
    hook.mark_time(Op::Store, "SN00000042", typ, at); // no payload given
    wait_for("the alias list never arrived", || {
        hook.mark_time_alias_with_payload(Op::Serve, "assetId", "100042", typ, at, Payload::lazy(|| SAMPLE)).is_ok()
    });
    assert!(!built.load(Ordering::SeqCst), "a payload was built for a device not watched");
    assert!(hook.flush());

    let spans = srv.spans();
    let got: Vec<_> = spans
        .iter()
        .map(|s| {
            let payload = attr(s, "hopwake.payload")["stringValue"].as_str().map(|p| serde_json::from_str::<Value>(p).unwrap());
            (attr(s, "hopwake.device.id")["stringValue"].as_str().unwrap(), payload)
        })
        .collect();
    let want: Value = serde_json::from_str(&SAMPLE.replace("ops@example.org", REDACTED).replace("52.5,13.4", REDACTED).replace("52.6,13.5", REDACTED)).unwrap();
    assert_eq!(
        got,
        [
            ("SN00000042", Some(want.clone())),
            ("SN00000043", None),
            ("SN00000044", None),
            ("SN00000042", None),
            ("SN00000042", None),
            ("SN00000042", Some(want)), // the alias resolved to a watched device
        ]
    );
}

#[test]
fn capture_list_is_followed_with_the_token() {
    let srv = Server::start();
    srv.watch(&[], &[("SN00000042", 3600)]);
    let agent: ureq::Agent = ureq::Agent::config_builder().http_status_as_error(false).build().into();
    let capture = Capture::follow(agent, &format!("{}/", srv.base), Some("s3cret".into()));
    let now = SystemTime::now;
    wait_for("the capture list never arrived", || capture.watched("SN00000042", now()).is_some());
    assert!(capture.watched("SN00000043", now()).is_none());

    // A failed fetch keeps the copy the hook has.
    *srv.seen.capture.lock().unwrap() = None;
    let fetched = srv.seen.capture_auth.lock().unwrap().len();
    let deadline = Instant::now() + follow::EVERY * 3;
    while srv.seen.capture_auth.lock().unwrap().len() == fetched {
        assert!(Instant::now() < deadline, "the capture list was not fetched again");
        thread::sleep(Duration::from_millis(50));
    }
    thread::sleep(Duration::from_millis(200));
    assert!(capture.watched("SN00000042", now()).is_some(), "a failed fetch dropped the list");
    capture.stop();

    let auth = srv.seen.capture_auth.lock().unwrap().clone();
    assert!(auth.len() >= 2);
    assert!(auth.iter().all(|a| a == "Bearer s3cret"), "{auth:?}");
}

#[test]
fn nothing_is_watched_before_the_list_arrives() {
    let mut c = config("http://127.0.0.1:1");
    c.aliases = Some("http://127.0.0.1:1".into());
    let hook = Hook::new(c).unwrap();
    thread::sleep(Duration::from_millis(100));
    assert!(!hook.watching("SN00000042"));
    let called = AtomicBool::new(false);
    hook.mark_with_payload(
        Op::Store,
        "SN00000042",
        1,
        Payload::lazy(|| {
            called.store(true, Ordering::SeqCst);
            "{}"
        }),
    );
    assert!(!called.load(Ordering::SeqCst));
    // Without a journey service there is no list at all.
    let hook = Hook::new(config("http://127.0.0.1:1")).unwrap();
    assert!(!hook.watching("SN00000042"));
}

#[test]
fn capture_lists() {
    let list = |s: &str| capture::parse_list(serde_json::from_str(s).unwrap());
    let l = list(r#"{"redact":["a.b"],"watches":[{"device":"d1","until":"2999-01-01T00:00:00Z"},{"device":"d2","until":"2000-01-01T00:00:00Z"}]}"#).unwrap();
    assert_eq!(l.redact, ["a.b"]);
    let now = SystemTime::now();
    assert!(l.watching("d1", now));
    assert!(!l.watching("d2", now));
    assert!(!l.watching("d3", now));
    let until = capture::parse_rfc3339("2999-01-01T00:00:00Z").unwrap();
    assert!(!l.watching("d1", until), "a watch ends at its until");
    assert!(list(r#"{"redact":[],"watches":null}"#).is_some());
    assert!(list(r#"{"redact":[]}"#).is_some());
    assert!(list(r#"{"watches":[]}"#).is_none(), "no redact list");
    assert!(list(r#"{"redact":[1]}"#).is_none());
    assert!(list(r#"{"redact":[],"watches":[{"device":"d","until":"tomorrow"}]}"#).is_none());
    assert!(list("[]").is_none());
}

#[test]
fn rfc3339_times() {
    let at = |secs: u64, nanos: u32| Some(SystemTime::UNIX_EPOCH + Duration::new(secs, nanos));
    let p = capture::parse_rfc3339;
    assert_eq!(p("2026-11-18T10:00:00Z"), at(1_794_996_000, 0));
    assert_eq!(p("2026-11-18T10:00:01.25Z"), at(1_794_996_001, 250_000_000));
    assert_eq!(p("2026-11-18T10:00:00.123456789Z"), at(1_794_996_000, 123_456_789));
    assert_eq!(p("2026-11-18T10:00:00.1234567891Z"), at(1_794_996_000, 123_456_789));
    assert_eq!(p("2026-11-18T11:30:00+01:30"), at(1_794_996_000, 0));
    assert_eq!(p("2026-11-18T08:00:00-02:00"), at(1_794_996_000, 0));
    assert_eq!(p("1970-01-01T00:00:00Z"), at(0, 0));
    assert_eq!(p("2024-02-29T00:00:00Z"), at(1_709_164_800, 0));
    assert_eq!(p("1969-12-31T23:59:59Z"), Some(SystemTime::UNIX_EPOCH - Duration::from_secs(1)));
    for bad in [
        "",
        "2026-11-18",
        "2026-11-18T10:00:00",
        "2026-11-18 10:00:00Z",
        "2026-13-18T10:00:00Z",
        "2025-02-29T10:00:00Z",
        "2026-11-18T24:00:00Z",
        "2026-11-18T10:00:00.Z",
        "2026-11-18T10:00:00+0100",
        "2026-11-18T10:00:00Zjunk",
        "2026-11-18T1a:00:00Z",
    ] {
        assert_eq!(p(bad), None, "{bad}");
    }
}
