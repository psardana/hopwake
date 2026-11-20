//! Marks readings served, each one once, through the Hopwake hook. Does
//! nothing when HOPWAKE_OTLP_ENDPOINT is not set. Each mark hands the hook
//! what was served for the reading as its payload, built only while
//! Hopwake watches the device.

use std::collections::HashSet;
use std::env;
use std::sync::Mutex;
use std::time::SystemTime;

use hopwake_hook::{Config, Hook, Op, Payload, UnknownAlias};

use crate::shape::go_time;

/// Past this many remembered readings the marker forgets them and starts again.
const SEEN_LIMIT: usize = 200_000;

/// The JSON of what was served for a reading, built only when the hook
/// sends it.
pub type BuildPayload<'a> = &'a dyn Fn() -> Vec<u8>;

/// Where marks go: the hook, or a fake in tests.
pub trait Marks: Send + Sync {
    fn mark_time(&self, op: Op, device: &str, message_type: &str, at: SystemTime, payload: BuildPayload<'_>);
    fn mark_time_alias(
        &self,
        op: Op,
        kind: &str,
        value: &str,
        message_type: &str,
        at: SystemTime,
        payload: BuildPayload<'_>,
    ) -> Result<(), UnknownAlias>;
}

impl Marks for Hook {
    fn mark_time(&self, op: Op, device: &str, message_type: &str, at: SystemTime, payload: BuildPayload<'_>) {
        self.mark_time_with_payload(op, device, message_type, at, Payload::lazy(payload));
    }

    fn mark_time_alias(
        &self,
        op: Op,
        kind: &str,
        value: &str,
        message_type: &str,
        at: SystemTime,
        payload: BuildPayload<'_>,
    ) -> Result<(), UnknownAlias> {
        self.mark_time_alias_with_payload(op, kind, value, message_type, at, Payload::lazy(payload))
    }
}

/// Remembers what it has marked, so a reading asked for again and again is
/// marked once.
pub struct Marker {
    marks: Option<Box<dyn Marks>>,
    seen: Mutex<HashSet<String>>,
}

impl Marker {
    /// A marker for one hop, with the hook configured from HOPWAKE_* variables.
    pub fn from_env(hop: &str, service: &str) -> Result<Marker, hopwake_hook::Error> {
        if env::var("HOPWAKE_OTLP_ENDPOINT").unwrap_or_default().is_empty() {
            return Ok(Marker::new(None));
        }
        let mut cfg = Config::from_env(hop);
        cfg.service = Some(service.to_string());
        cfg.tenant = cfg.tenant.or_else(|| Some("reference".to_string()));
        Ok(Marker::new(Some(Box::new(Hook::new(cfg)?))))
    }

    pub fn new(marks: Option<Box<dyn Marks>>) -> Marker {
        Marker { marks, seen: Mutex::new(HashSet::new()) }
    }

    pub fn enabled(&self) -> bool {
        self.marks.is_some()
    }

    fn first(&self, key: &str) -> bool {
        let mut seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
        if seen.len() > SEEN_LIMIT {
            seen.clear();
        }
        seen.insert(key.to_string())
    }

    fn forget(&self, key: &str) {
        self.seen.lock().unwrap_or_else(|e| e.into_inner()).remove(key);
    }

    /// Marks a reading of a device, with what was served for it as the
    /// payload; `payload` is called only when the hook sends it.
    pub fn mark(&self, op: Op, device: &str, message_type: &str, at: SystemTime, payload: impl Fn() -> Vec<u8>) {
        let Some(m) = &self.marks else { return };
        if self.first(&format!("{device}|{message_type}|{}", go_time(at))) {
            m.mark_time(op, device, message_type, at, &payload);
        }
    }

    /// Marks a reading known only by an alias of its device. A reading whose
    /// alias Hopwake does not know yet is tried again next time.
    pub fn mark_alias(&self, op: Op, kind: &str, value: &str, message_type: &str, at: SystemTime, payload: impl Fn() -> Vec<u8>) {
        let Some(m) = &self.marks else { return };
        let key = format!("{kind}:{value}|{message_type}|{}", go_time(at));
        if !self.first(&key) {
            return;
        }
        if m.mark_time_alias(op, kind, value, message_type, at, &payload).is_err() {
            self.forget(&key);
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, UNIX_EPOCH};

    #[derive(Default)]
    pub(crate) struct Fake {
        calls: Mutex<Vec<String>>,
        pub(crate) payloads: Mutex<Vec<String>>, // the payloads built, while watching
        pub(crate) alias_known: AtomicBool,
        pub(crate) watching: AtomicBool,
    }

    impl Fake {
        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }

        // Builds the payload only while watching, as the hook does.
        fn sample(&self, payload: BuildPayload<'_>) {
            if self.watching.load(Ordering::SeqCst) {
                self.payloads.lock().unwrap().push(String::from_utf8(payload()).unwrap());
            }
        }
    }

    impl Marks for Arc<Fake> {
        fn mark_time(&self, op: Op, device: &str, message_type: &str, at: SystemTime, payload: BuildPayload<'_>) {
            self.calls.lock().unwrap().push(format!("{op} {device} {message_type} {}", go_time(at)));
            self.sample(payload);
        }

        fn mark_time_alias(
            &self,
            op: Op,
            kind: &str,
            value: &str,
            message_type: &str,
            at: SystemTime,
            payload: BuildPayload<'_>,
        ) -> Result<(), UnknownAlias> {
            let known = self.alias_known.load(Ordering::SeqCst);
            let tag = if known { "" } else { " unknown" };
            self.calls.lock().unwrap().push(format!("{op} {kind}:{value} {message_type} {}{tag}", go_time(at)));
            if known {
                self.sample(payload);
                Ok(())
            } else {
                Err(UnknownAlias)
            }
        }
    }

    pub(crate) fn marker() -> (Marker, Arc<Fake>) {
        let fake = Arc::new(Fake::default());
        (Marker::new(Some(Box::new(fake.clone()))), fake)
    }

    const T: &str = "energy.measurements.Measurement";

    fn none() -> Vec<u8> {
        panic!("a payload was built while not watched")
    }

    fn at(nanos: u32) -> SystemTime {
        UNIX_EPOCH + Duration::new(1_794_996_000, nanos)
    }

    #[test]
    fn marks_a_reading_once() {
        let (m, fake) = marker();
        m.mark(Op::Serve, "EMS0000042", T, at(0), none);
        m.mark(Op::Serve, "EMS0000042", T, at(0), none);
        m.mark(Op::Serve, "EMS0000042", T, at(500_000_000), none);
        m.mark(Op::Serve, "EMS0000043", T, at(0), none);
        m.mark(Op::Serve, "EMS0000042", "other", at(0), none);
        assert_eq!(
            fake.calls(),
            [
                format!("serve EMS0000042 {T} 2026-11-18T10:00:00Z"),
                format!("serve EMS0000042 {T} 2026-11-18T10:00:00.5Z"),
                format!("serve EMS0000043 {T} 2026-11-18T10:00:00Z"),
                "serve EMS0000042 other 2026-11-18T10:00:00Z".to_string(),
            ]
        );
    }

    #[test]
    fn retries_an_unknown_alias_until_known() {
        let (m, fake) = marker();
        m.mark_alias(Op::Serve, "systemId", "100042", T, at(0), none);
        m.mark_alias(Op::Serve, "systemId", "100042", T, at(0), none);
        assert_eq!(fake.calls().len(), 2, "unknown alias is tried again");
        fake.alias_known.store(true, Ordering::SeqCst);
        m.mark_alias(Op::Serve, "systemId", "100042", T, at(0), none);
        m.mark_alias(Op::Serve, "systemId", "100042", T, at(0), none);
        let calls = fake.calls();
        assert_eq!(calls.len(), 3, "known alias is marked once: {calls:?}");
        assert_eq!(calls[2], format!("serve systemId:100042 {T} 2026-11-18T10:00:00Z"));
    }

    #[test]
    fn alias_and_device_marks_are_kept_apart() {
        let (m, fake) = marker();
        fake.alias_known.store(true, Ordering::SeqCst);
        m.mark_alias(Op::Serve, "systemId", "100042", T, at(0), none);
        m.mark(Op::Serve, "100042", T, at(0), none);
        assert_eq!(fake.calls().len(), 2);
    }

    #[test]
    fn forgets_everything_past_the_limit() {
        let (m, fake) = marker();
        for i in 0..=SEEN_LIMIT as u32 {
            m.mark(Op::Serve, "d", T, at(i), none);
        }
        m.mark(Op::Serve, "d", T, at(0), none); // over the limit: set cleared first
        m.mark(Op::Serve, "d", T, at(0), none);
        assert_eq!(fake.calls().len(), SEEN_LIMIT + 2);
    }

    #[test]
    fn without_a_hook_nothing_happens() {
        let m = Marker::new(None);
        assert!(!m.enabled());
        m.mark(Op::Serve, "EMS0000042", T, at(0), none);
        m.mark_alias(Op::Serve, "systemId", "100042", T, at(0), none);
        assert!(m.seen.lock().unwrap().is_empty());
    }

    #[test]
    fn hands_the_payload_over_lazily() {
        let (m, fake) = marker();
        let built = std::cell::Cell::new(0);
        let payload = || {
            built.set(built.get() + 1);
            br#"{"serial":"EMS0000042"}"#.to_vec()
        };
        m.mark(Op::Serve, "EMS0000042", T, at(0), payload);
        assert_eq!(built.get(), 0, "built while not watched");

        fake.watching.store(true, Ordering::SeqCst);
        fake.alias_known.store(true, Ordering::SeqCst);
        m.mark(Op::Serve, "EMS0000042", T, at(0), payload); // marked already: not again
        m.mark(Op::Serve, "EMS0000042", T, at(500_000_000), payload);
        m.mark_alias(Op::Serve, "systemId", "100042", T, at(0), || br#"{"systemId":"100042"}"#.to_vec());
        assert_eq!(built.get(), 1);
        assert_eq!(*fake.payloads.lock().unwrap(), [r#"{"serial":"EMS0000042"}"#, r#"{"systemId":"100042"}"#]);
    }
}
