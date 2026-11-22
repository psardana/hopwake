//! Measurements API for the MQTT and Kafka pipeline: serves measurements to reports and
//! apps, the way a measurement API behind a fleet of devices does.
//!
//!     GET /v1/assets/{assetId}/measurements/raw?minutes=15   time series, by asset ID
//!     GET /v1/devices/{serial}/readings/latest           latest readings, by serial
//!
//! It marks each reading served, the first time a response contains it,
//! through the Hopwake hook when HOPWAKE_OTLP_ENDPOINT is set: by serial for
//! latest readings, by asset ID alias for the time series. While Hopwake watches
//! the device, the mark carries the item served for the reading.

mod marker;
mod request;
mod shape;
mod store;

use std::env;
use std::process::exit;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime};

use hopwake_hook::Op;
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::iterator::Signals;
use tiny_http::{Header, Request, Response, Server};

use marker::Marker;
use request::{route, Route};
use store::Pool;

const WORKERS: usize = 8;

const RAW_SQL: &str = "SELECT time, data::text FROM series
    WHERE key = $1 AND time >= now() - make_interval(mins => $2) ORDER BY time DESC LIMIT 2000";
const LATEST_SQL: &str = "SELECT message_type, measurement_time, server_time, data::text FROM latest_readings WHERE serial = $1";

struct Api {
    db: Pool,
    marks: Marker,
    series_type: String,
}

/// A response: status, content type, body and any extra headers.
struct Reply {
    status: u16,
    content_type: &'static str,
    body: Vec<u8>,
    headers: Vec<(&'static str, &'static str)>,
}

impl Reply {
    fn json(body: Vec<u8>) -> Reply {
        Reply { status: 200, content_type: "application/json", body, headers: vec![] }
    }

    /// As Go's `http.Error` writes it.
    fn error(status: u16, msg: &str) -> Reply {
        Reply {
            status,
            content_type: "text/plain; charset=utf-8",
            body: format!("{msg}\n").into_bytes(),
            headers: vec![("X-Content-Type-Options", "nosniff")],
        }
    }
}

impl Api {
    fn handle(&self, method: &str, target: &str) -> Reply {
        match route(method, target) {
            Route::Raw { asset, query } => self.raw(&asset, &query),
            Route::Latest { serial } => self.latest(&serial),
            Route::Health => self.health(),
            Route::MethodNotAllowed => {
                let mut r = Reply::error(405, "Method Not Allowed");
                r.headers.push(("Allow", "GET, HEAD"));
                r
            }
            Route::NotFound => Reply::error(404, "404 page not found"),
        }
    }

    fn query(&self, sql: &str, params: &[&(dyn postgres::types::ToSql + Sync)]) -> Option<Vec<postgres::Row>> {
        let mut c = self.db.get().ok()?;
        let rows = c.query(sql, params);
        self.db.put(c);
        rows.ok()
    }

    fn raw(&self, asset: &str, query: &str) -> Reply {
        if !request::valid_id(asset) {
            return Reply::error(400, "bad asset id");
        }
        let minutes = request::minutes(request::query_value(query, "minutes").as_deref());
        let Some(rows) = self.query(RAW_SQL, &[&asset, &minutes]) else {
            return Reply::error(503, "store unavailable");
        };
        let mut out = Vec::with_capacity(rows.len());
        let mut whole = true;
        for row in rows {
            let (Ok(time), Ok(data)) = (row.try_get::<_, SystemTime>(0), row.try_get::<_, String>(1)) else {
                return Reply::error(500, "store error");
            };
            match serve_point(&self.marks, &self.series_type, asset, time, &data) {
                Some(p) => out.push(p),
                None => whole = false,
            }
        }
        Reply::json(if whole { shape::encode(&out) } else { Vec::new() })
    }

    fn latest(&self, serial: &str) -> Reply {
        if !request::valid_id(serial) {
            return Reply::error(400, "bad serial");
        }
        let Some(rows) = self.query(LATEST_SQL, &[&serial]) else {
            return Reply::error(503, "store unavailable");
        };
        let mut out = Vec::with_capacity(rows.len());
        let mut whole = true;
        for row in rows {
            let (Ok(message_type), Ok(measured), Ok(server), Ok(data)) = (
                row.try_get::<_, String>(0),
                row.try_get::<_, SystemTime>(1),
                row.try_get::<_, SystemTime>(2),
                row.try_get::<_, String>(3),
            ) else {
                return Reply::error(500, "store error");
            };
            match serve_latest(&self.marks, serial, &message_type, measured, server, &data) {
                Some(x) => out.push(x),
                None => whole = false,
            }
        }
        Reply::json(if whole { shape::encode(&out) } else { Vec::new() })
    }

    fn health(&self) -> Reply {
        let checked = self.db.get().and_then(|mut c| {
            let r = c.is_valid(Duration::from_secs(5));
            self.db.put(c);
            r
        });
        match checked {
            Ok(()) => Reply {
                status: 200,
                content_type: "text/plain; charset=utf-8",
                body: br#"{"ok":true}"#.to_vec(),
                headers: vec![],
            },
            Err(e) => Reply::error(503, &e.to_string()),
        }
    }
}

/// One reading of a time series, as served; marked served by the asset ID
/// alias with the item as its payload.
fn serve_point(marks: &Marker, series_type: &str, asset: &str, time: SystemTime, data: &str) -> Option<shape::Point> {
    let p = shape::point(asset, time, data);
    marks.mark_alias(Op::Serve, "assetId", asset, series_type, time, || shape::sample(p.as_ref()));
    p
}

/// One latest reading, as served; marked served by serial with the item as its
/// payload.
fn serve_latest(
    marks: &Marker,
    serial: &str,
    message_type: &str,
    measured: SystemTime,
    server: SystemTime,
    data: &str,
) -> Option<shape::Latest> {
    let x = shape::latest(serial, message_type, measured, server, data);
    marks.mark(Op::Serve, serial, message_type, measured, || shape::sample(x.as_ref()));
    x
}

fn respond(api: &Api, req: Request) {
    let r = api.handle(req.method().as_str(), req.url());
    let header = |k: &str, v: &str| Header::from_bytes(k.as_bytes(), v.as_bytes()).expect("valid header");
    let mut resp = Response::from_data(r.body).with_status_code(r.status).with_header(header("Content-Type", r.content_type));
    for (k, v) in r.headers {
        resp.add_header(header(k, v));
    }
    let _ = req.respond(resp);
}

fn fail(msg: impl std::fmt::Display, code: i32) -> ! {
    eprintln!("measurement-api: {msg}");
    exit(code)
}

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    let settings = request::settings(&args, |k| env::var(k).ok()).unwrap_or_else(|e| fail(e, 2));
    let db = Pool::connect(&settings.db).unwrap_or_else(|e| fail(e, 1));
    let marks = Marker::from_env("hook:api.served", "measurements-api").unwrap_or_else(|e| fail(e, 1));
    let server = Server::http(request::bind_address(&settings.listen)).unwrap_or_else(|e| fail(e, 1));
    let api = Arc::new(Api { db, marks, series_type: settings.series_type });
    let server = Arc::new(server);
    let stopping = Arc::new(AtomicBool::new(false));

    let mut signals = Signals::new([SIGTERM, SIGINT]).unwrap_or_else(|e| fail(e, 1));
    {
        let stopping = stopping.clone();
        thread::spawn(move || {
            if signals.forever().next().is_some() {
                stopping.store(true, Ordering::SeqCst);
            }
        });
    }

    let workers: Vec<_> = (0..WORKERS)
        .map(|_| {
            let (api, server, stopping) = (api.clone(), server.clone(), stopping.clone());
            thread::spawn(move || {
                while !stopping.load(Ordering::SeqCst) {
                    if let Ok(Some(req)) = server.recv_timeout(Duration::from_millis(250)) {
                        respond(&api, req);
                    }
                }
            })
        })
        .collect();
    eprintln!(
        "measurement API on {}{}",
        settings.listen,
        if api.marks.enabled() { ", marking hook:api.served" } else { "" }
    );
    for w in workers {
        let _ = w.join();
    }
    // Dropping the API drops the hook, which sends what is queued.
    drop(api);
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::time::{Duration, UNIX_EPOCH};

    use serde_json::{json, Value};

    use super::*;

    fn at(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::new(secs, 0)
    }

    fn payloads(fake: &marker::tests::Fake) -> Vec<Value> {
        fake.payloads.lock().unwrap().iter().map(|p| serde_json::from_str(p).unwrap()).collect()
    }

    #[test]
    fn marks_carry_the_served_item_as_payload() {
        let (m, fake) = marker::tests::marker();
        fake.watching.store(true, Ordering::SeqCst);
        let x = serve_latest(&m, "SN00000042", "telemetry.measurements.Measurement", at(1_794_996_000), at(1_794_996_001), r#"{"v": 3}"#);
        assert!(x.is_some());
        let p = serve_point(&m, "", "100042", at(1_794_996_000), r#"{"house_kwh": 1.25}"#);
        assert!(p.is_some());
        assert_eq!(
            payloads(&fake),
            [json!({"serial": "SN00000042", "message_type": "telemetry.measurements.Measurement",
                "measurement_time": "2026-11-18T10:00:00Z", "serverTime": "2026-11-18T10:00:01Z", "data": {"v": 3}})]
        );
        // An alias the fake does not know yet: marked again next time, with its payload.
        fake.alias_known.store(true, Ordering::SeqCst);
        serve_point(&m, "", "100042", at(1_794_996_000), r#"{"house_kwh": 1.25}"#);
        assert_eq!(
            payloads(&fake)[1],
            json!({"assetId": "100042", "time": "2026-11-18T10:00:00Z", "data": {"house_kwh": 1.25}})
        );
    }
}
