use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use serde_json::Value;

use crate::follow::{get_json, Follow};
use crate::journey::format_alias;

/// A copy of the alias pairs Hopwake learned, refreshed in the background.
pub(crate) struct Aliases {
    pairs: Arc<RwLock<HashMap<String, String>>>, // kind:value → device
    follow: Follow,
}

impl Aliases {
    /// Follows `{base}/api/aliases` until stopped.
    pub(crate) fn follow(agent: ureq::Agent, base: &str, token: Option<String>) -> Aliases {
        let pairs = Arc::new(RwLock::new(HashMap::new()));
        let url = format!("{}/api/aliases", base.trim_end_matches('/'));
        let copy = pairs.clone();
        let follow = Follow::start("hopwake-aliases", move || {
            // A failed fetch keeps the copy we have.
            if let Some(list) = fetch(&agent, &url, token.as_deref()) {
                *copy.write().unwrap_or_else(|e| e.into_inner()) = list;
            }
        });
        Aliases { pairs, follow }
    }

    pub(crate) fn device(&self, kind: &str, value: &str) -> Option<String> {
        let pairs = self.pairs.read().unwrap_or_else(|e| e.into_inner());
        pairs.get(&format_alias(kind, value)).cloned()
    }

    pub(crate) fn stop(&self) {
        self.follow.stop();
    }
}

fn fetch(agent: &ureq::Agent, url: &str, token: Option<&str>) -> Option<HashMap<String, String>> {
    let list = get_json(agent, url, token)?;
    let mut pairs = HashMap::new();
    for p in list.as_array()? {
        let get = |k: &str| p.get(k).and_then(Value::as_str).unwrap_or("");
        pairs.insert(format_alias(get("kind"), get("value")), get("device").to_string());
    }
    Some(pairs)
}
