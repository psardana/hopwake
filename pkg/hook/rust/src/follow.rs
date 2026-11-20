//! Lists the hook keeps a copy of, fetched again every few seconds: the
//! alias pairs and the capture list.

use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use serde_json::Value;

/// How often a followed list is fetched again.
pub(crate) const EVERY: Duration = Duration::from_secs(5);

/// A background thread that runs a fetch at once and every [`EVERY`] after,
/// until stopped.
pub(crate) struct Follow {
    stop: Arc<(Mutex<bool>, Condvar)>,
}

impl Follow {
    pub(crate) fn start(name: &str, mut fetch: impl FnMut() + Send + 'static) -> Follow {
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let s = stop.clone();
        let _ = thread::Builder::new().name(name.into()).spawn(move || loop {
            fetch();
            let (lock, wake) = &*s;
            let stopped = lock.lock().unwrap_or_else(|e| e.into_inner());
            if *stopped {
                return;
            }
            let (stopped, _) = match wake.wait_timeout(stopped, EVERY) {
                Ok(r) => r,
                Err(e) => e.into_inner(),
            };
            if *stopped {
                return;
            }
        });
        Follow { stop }
    }

    pub(crate) fn stop(&self) {
        let (lock, wake) = &*self.stop;
        *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
        wake.notify_all();
    }
}

/// `GET url` as JSON, with the token as a bearer token when there is one.
/// `None` for anything but a 200 with JSON.
pub(crate) fn get_json(agent: &ureq::Agent, url: &str, token: Option<&str>) -> Option<Value> {
    let mut req = agent.get(url);
    if let Some(token) = token {
        req = req.header("Authorization", &format!("Bearer {token}"));
    }
    let mut resp = req.call().ok()?;
    if resp.status() != 200 {
        return None;
    }
    let text = resp.body_mut().read_to_string().ok()?;
    serde_json::from_str(&text).ok()
}
