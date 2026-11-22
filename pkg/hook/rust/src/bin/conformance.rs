//! Runs the hook conformance script (docs/hooks.md) with the Rust hook.
//! Run it under hookcheck:
//!
//!     hookcheck -service conformance-rust -- target/release/conformance

use std::env;
use std::process::exit;
use std::thread::sleep;
use std::time::{Duration, Instant, UNIX_EPOCH};

use hopwake_hook::{Config, Hook, MarkOptions, Op, Payload};

fn fail(msg: &str) -> ! {
    eprintln!("conformance: {msg}");
    exit(1);
}

fn main() {
    let mut cfg = Config::from_env(env::var("HOPWAKE_HOP").unwrap_or_default());
    cfg.service = Some("conformance-rust".into());
    let hook = Hook::new(cfg).unwrap_or_else(|e| fail(&e.to_string()));
    let at = UNIX_EPOCH + Duration::new(1_794_996_000, 750_000_000); // 2026-11-18T10:00:00.750Z
    let typ = "telemetry.measurements.Measurement";

    hook.mark(Op::Store, "dev-00042", 1683);
    hook.mark_boot(Op::Store, "dev-00042", "7", 12);
    hook.mark(Op::Serve, "dev-00042", 1683);
    hook.mark(Op::Serve, "dev-00042", 1683); // the same reading served again: not sent
    hook.mark_time(Op::Store, "SN00000042", typ, at);
    hook.mark_time_teach(Op::Store, "SN00000042", "assetId", "100042", typ, at);
    // The alias list arrives shortly after the hook starts.
    let deadline = Instant::now() + Duration::from_secs(15);
    while let Err(e) = hook.mark_time_alias(Op::Serve, "assetId", "100042", typ, at) {
        if Instant::now() > deadline {
            fail(&e.to_string());
        }
        sleep(Duration::from_millis(100));
    }
    if hook.mark_time_alias(Op::Serve, "assetId", "999999", typ, at).is_ok() {
        fail("an unknown alias was marked, want UnknownAlias");
    }
    // Payload samples: the capture list watches SN00000042 only.
    let deadline = Instant::now() + Duration::from_secs(15);
    while !hook.watching("SN00000042") {
        if Instant::now() > deadline {
            fail("SN00000042 was never watched");
        }
        sleep(Duration::from_millis(100));
    }
    if hook.watching("SN00000043") {
        fail("SN00000043 is watched, want not");
    }
    let at = UNIX_EPOCH + Duration::new(1_794_996_001, 250_000_000); // 2026-11-18T10:00:01.250Z
    let payload = r#"{"device_id":"SN00000042","owner":{"email":"ops@example.org","site":"north"},"readings":[{"gps":"52.5,13.4","w":1200},{"gps":"52.6,13.5","w":800}],"power_w":2000}"#;
    hook.mark_time_with_payload(Op::Store, "SN00000042", typ, at, payload);
    hook.mark_time_with_payload(
        Op::Store,
        "SN00000043",
        typ,
        at,
        Payload::lazy(|| -> String { fail("the payload of a device not watched was built") }),
    );
    // A reason goes only with a drop mark.
    hook.mark_with(Op::Receive, "dev-00042", 1684, MarkOptions::new().reason("not sent"));
    hook.mark_with(Op::Drop, "dev-00042", 1685, MarkOptions::new().reason("humidity_percent 140 is outside 0 to 100"));
    hook.mark(Op::Route, "dev-00042", 1686);
    if !hook.flush() {
        fail("the queued marks were not sent in time");
    }
    drop(hook);
}
