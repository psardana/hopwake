//! Marks readings served, each one once, through the Hopwake hook. Does
//! nothing when HOPWAKE_OTLP_ENDPOINT is not set.

use std::collections::HashSet;
use std::env;
use std::sync::Mutex;
use std::time::SystemTime;

use hopwake_hook::{Config, Hook, Op, UnknownAlias};

use crate::shape::go_time;

/// Past this many remembered readings the marker forgets them and starts again.
const SEEN_LIMIT: usize = 200_000;

/// Where marks go: the hook, or a fake in tests.
pub trait Marks: Send + Sync {
    fn mark_time(&self, op: Op, device: &str, message_type: &str, at: SystemTime);
    fn mark_time_alias(&self, op: Op, kind: &str, value: &str, message_type: &str, at: SystemTime) -> Result<(), UnknownAlias>;
}

impl Marks for Hook {
    fn mark_time(&self, op: Op, device: &str, message_type: &str, at: SystemTime) {
        Hook::mark_time(self, op, device, message_type, at);
    }

    fn mark_time_alias(&self, op: Op, kind: &str, value: &str, message_type: &str, at: SystemTime) -> Result<(), UnknownAlias> {
        Hook::mark_time_alias(self, op, kind, value, message_type, at)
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

    /// Marks a reading of a device.
    pub fn mark(&self, op: Op, device: &str, message_type: &str, at: SystemTime) {
        let Some(m) = &self.marks else { return };
        if self.first(&format!("{device}|{message_type}|{}", go_time(at))) {
            m.mark_time(op, device, message_type, at);
        }
    }

    /// Marks a reading known only by an alias of its device. A reading whose
    /// alias Hopwake does not know yet is tried again next time.
    pub fn mark_alias(&self, op: Op, kind: &str, value: &str, message_type: &str, at: SystemTime) {
        let Some(m) = &self.marks else { return };
        let key = format!("{kind}:{value}|{message_type}|{}", go_time(at));
        if !self.first(&key) {
            return;
        }
        if m.mark_time_alias(op, kind, value, message_type, at).is_err() {
            self.forget(&key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, UNIX_EPOCH};

    #[derive(Default)]
    struct Fake {
        calls: Mutex<Vec<String>>,
        alias_known: AtomicBool,
    }

    impl Fake {
        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl Marks for Arc<Fake> {
        fn mark_time(&self, op: Op, device: &str, message_type: &str, at: SystemTime) {
            self.calls.lock().unwrap().push(format!("{op} {device} {message_type} {}", go_time(at)));
        }

        fn mark_time_alias(&self, op: Op, kind: &str, value: &str, message_type: &str, at: SystemTime) -> Result<(), UnknownAlias> {
            let known = self.alias_known.load(Ordering::SeqCst);
            let tag = if known { "" } else { " unknown" };
            self.calls.lock().unwrap().push(format!("{op} {kind}:{value} {message_type} {}{tag}", go_time(at)));
            if known {
                Ok(())
            } else {
                Err(UnknownAlias)
            }
        }
    }

    fn marker() -> (Marker, Arc<Fake>) {
        let fake = Arc::new(Fake::default());
        (Marker::new(Some(Box::new(fake.clone()))), fake)
    }

    const T: &str = "energy.measurements.Measurement";

    fn at(nanos: u32) -> SystemTime {
        UNIX_EPOCH + Duration::new(1_794_996_000, nanos)
    }

    #[test]
    fn marks_a_reading_once() {
        let (m, fake) = marker();
        m.mark(Op::Serve, "EMS0000042", T, at(0));
        m.mark(Op::Serve, "EMS0000042", T, at(0));
        m.mark(Op::Serve, "EMS0000042", T, at(500_000_000));
        m.mark(Op::Serve, "EMS0000043", T, at(0));
        m.mark(Op::Serve, "EMS0000042", "other", at(0));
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
        m.mark_alias(Op::Serve, "systemId", "100042", T, at(0));
        m.mark_alias(Op::Serve, "systemId", "100042", T, at(0));
        assert_eq!(fake.calls().len(), 2, "unknown alias is tried again");
        fake.alias_known.store(true, Ordering::SeqCst);
        m.mark_alias(Op::Serve, "systemId", "100042", T, at(0));
        m.mark_alias(Op::Serve, "systemId", "100042", T, at(0));
        let calls = fake.calls();
        assert_eq!(calls.len(), 3, "known alias is marked once: {calls:?}");
        assert_eq!(calls[2], format!("serve systemId:100042 {T} 2026-11-18T10:00:00Z"));
    }

    #[test]
    fn alias_and_device_marks_are_kept_apart() {
        let (m, fake) = marker();
        fake.alias_known.store(true, Ordering::SeqCst);
        m.mark_alias(Op::Serve, "systemId", "100042", T, at(0));
        m.mark(Op::Serve, "100042", T, at(0));
        assert_eq!(fake.calls().len(), 2);
    }

    #[test]
    fn forgets_everything_past_the_limit() {
        let (m, fake) = marker();
        for i in 0..=SEEN_LIMIT as u32 {
            m.mark(Op::Serve, "d", T, at(i));
        }
        m.mark(Op::Serve, "d", T, at(0)); // over the limit: set cleared first
        m.mark(Op::Serve, "d", T, at(0));
        assert_eq!(fake.calls().len(), SEEN_LIMIT + 2);
    }

    #[test]
    fn without_a_hook_nothing_happens() {
        let m = Marker::new(None);
        assert!(!m.enabled());
        m.mark(Op::Serve, "EMS0000042", T, at(0));
        m.mark_alias(Op::Serve, "systemId", "100042", T, at(0));
        assert!(m.seen.lock().unwrap().is_empty());
    }
}
