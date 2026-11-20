//! Reading requests: routes, query strings and IDs, as Go's net/http and
//! the Go stand-in read them.

/// What a request asks for.
#[derive(Debug, PartialEq, Eq)]
pub enum Route {
    /// `GET /v1/systems/{systemId}/measurements/raw`, with the raw query string.
    Raw { system: String, query: String },
    /// `GET /v1/controllers/{serial}/statistics/latest`.
    Latest { serial: String },
    Health,
    /// A known path asked for with a method other than GET or HEAD.
    MethodNotAllowed,
    NotFound,
}

/// Matches a request target (path and query) the way the Go mux patterns do.
/// A path segment that does not decode becomes an empty ID, which fails
/// [`valid_id`].
pub fn route(method: &str, target: &str) -> Route {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let seg: Vec<&str> = path.split('/').collect();
    let id = |s: &str| unescape(s, false).unwrap_or_default();
    let found = match seg.as_slice() {
        ["", "v1", "systems", s, "measurements", "raw"] if !s.is_empty() => {
            Route::Raw { system: id(s), query: query.to_string() }
        }
        ["", "v1", "controllers", s, "statistics", "latest"] if !s.is_empty() => Route::Latest { serial: id(s) },
        ["", "healthz"] => Route::Health,
        _ => return Route::NotFound,
    };
    if method == "GET" || method == "HEAD" {
        found
    } else {
        Route::MethodNotAllowed
    }
}

/// `^[A-Za-z0-9_-]{1,64}$`
pub fn valid_id(s: &str) -> bool {
    (1..=64).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// The window in minutes: 1 to 1440, else 15.
pub fn minutes(v: Option<&str>) -> i32 {
    match v.and_then(|s| s.parse::<i64>().ok()) {
        Some(m) if (1..=1440).contains(&m) => m as i32,
        _ => 15,
    }
}

/// The first value of `key` in a query string, as Go's `URL.Query().Get`
/// finds it: pairs with a semicolon or a bad escape are skipped.
pub fn query_value(query: &str, key: &str) -> Option<String> {
    for part in query.split('&') {
        if part.is_empty() || part.contains(';') {
            continue;
        }
        let (k, v) = part.split_once('=').unwrap_or((part, ""));
        let (Some(k), Some(v)) = (unescape(k, true), unescape(v, true)) else { continue };
        if k == key {
            return Some(v);
        }
    }
    None
}

/// Percent-decoding; `+` is a space in query strings.
fn unescape(s: &str, plus_is_space: bool) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' => {
                let hex = |c: u8| (c as char).to_digit(16);
                let hi = hex(*b.get(i + 1)?)?;
                let lo = hex(*b.get(i + 2)?)?;
                out.push((hi * 16 + lo) as u8);
                i += 3;
                continue;
            }
            b'+' if plus_is_space => out.push(b' '),
            c => out.push(c),
        }
        i += 1;
    }
    Some(String::from_utf8_lossy(&out).into_owned())
}

/// Settings from flags, then environment, then defaults, as the Go stand-in takes them.
#[derive(Debug, PartialEq, Eq)]
pub struct Settings {
    pub listen: String,
    pub db: String,
    pub series_type: String,
}

pub fn settings(args: &[String], env: impl Fn(&str) -> Option<String>) -> Result<Settings, String> {
    let or = |k: &str, d: &str| env(k).filter(|v| !v.is_empty()).unwrap_or_else(|| d.to_string());
    let mut s = Settings {
        listen: or("API_LISTEN", ":8081"),
        db: or("API_DB", "postgres://localhost:5432/tsdb"),
        series_type: or("API_SERIES_TYPE", ""),
    };
    let mut it = args.iter();
    while let Some(a) = it.next() {
        if a == "--" || !a.starts_with('-') || a == "-" {
            break;
        }
        let flag = a.trim_start_matches('-');
        let (name, inline) = match flag.split_once('=') {
            Some((n, v)) => (n, Some(v.to_string())),
            None => (flag, None),
        };
        let slot = match name {
            "listen" => &mut s.listen,
            "db" => &mut s.db,
            "series-type" => &mut s.series_type,
            _ => return Err(format!("flag provided but not defined: -{name}")),
        };
        *slot = match inline {
            Some(v) => v,
            None => it.next().cloned().ok_or_else(|| format!("flag needs an argument: -{name}"))?,
        };
    }
    Ok(s)
}

/// Go's `:8081` means every interface.
pub fn bind_address(listen: &str) -> String {
    if listen.starts_with(':') {
        format!("0.0.0.0{listen}")
    } else {
        listen.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes() {
        assert_eq!(
            route("GET", "/v1/systems/100030/measurements/raw?minutes=5"),
            Route::Raw { system: "100030".into(), query: "minutes=5".into() }
        );
        assert_eq!(route("HEAD", "/v1/controllers/EMS0000042/statistics/latest"), Route::Latest { serial: "EMS0000042".into() });
        assert_eq!(route("GET", "/healthz"), Route::Health);
        assert_eq!(route("POST", "/v1/controllers/SEN1/statistics/latest"), Route::MethodNotAllowed);
        assert_eq!(route("DELETE", "/healthz"), Route::MethodNotAllowed);
        assert_eq!(route("GET", "/v1/systems/100030/measurements/raw/"), Route::NotFound);
        assert_eq!(route("GET", "/v1/systems//measurements/raw"), Route::NotFound);
        assert_eq!(route("GET", "/v1/systems/1/2/measurements/raw"), Route::NotFound);
        assert_eq!(route("GET", "/"), Route::NotFound);
        // Path IDs are decoded before they are checked.
        assert_eq!(route("GET", "/v1/systems/abc%2Ddef/measurements/raw"), Route::Raw { system: "abc-def".into(), query: "".into() });
        assert_eq!(route("GET", "/v1/systems/a%2Fb/measurements/raw"), Route::Raw { system: "a/b".into(), query: "".into() });
        assert_eq!(route("GET", "/v1/systems/a%zz/measurements/raw"), Route::Raw { system: "".into(), query: "".into() });
    }

    #[test]
    fn ids() {
        assert!(valid_id("100030"));
        assert!(valid_id("SEN_00-42"));
        assert!(valid_id(&"a".repeat(64)));
        assert!(!valid_id(&"a".repeat(65)));
        assert!(!valid_id(""));
        assert!(!valid_id("a/b"));
        assert!(!valid_id("a b"));
        assert!(!valid_id("ä"));
    }

    #[test]
    fn minutes_window() {
        assert_eq!(minutes(None), 15);
        assert_eq!(minutes(Some("")), 15);
        assert_eq!(minutes(Some("5")), 5);
        assert_eq!(minutes(Some("+5")), 5);
        assert_eq!(minutes(Some("1440")), 1440);
        assert_eq!(minutes(Some("1441")), 15);
        assert_eq!(minutes(Some("0")), 15);
        assert_eq!(minutes(Some("-3")), 15);
        assert_eq!(minutes(Some("5.5")), 15);
        assert_eq!(minutes(Some(" 5")), 15);
        assert_eq!(minutes(Some("99999999999999999999")), 15);
    }

    #[test]
    fn query_values() {
        assert_eq!(query_value("minutes=5", "minutes").as_deref(), Some("5"));
        assert_eq!(query_value("a=1&minutes=7&minutes=9", "minutes").as_deref(), Some("7"));
        assert_eq!(query_value("minutes", "minutes").as_deref(), Some(""));
        assert_eq!(query_value("minutes=%2B5", "minutes").as_deref(), Some("+5"));
        assert_eq!(query_value("minutes=+5", "minutes").as_deref(), Some(" 5"));
        assert_eq!(query_value("minutes=5;x=1", "minutes"), None);
        assert_eq!(query_value("minutes=%zz&minutes=3", "minutes").as_deref(), Some("3"));
        assert_eq!(query_value("", "minutes"), None);
        assert_eq!(minutes(query_value("minutes=+5", "minutes").as_deref()), 15);
    }

    #[test]
    fn settings_from_flags_env_and_defaults() {
        let none = |_: &str| None;
        let s = settings(&[], none).unwrap();
        assert_eq!(s, Settings { listen: ":8081".into(), db: "postgres://localhost:5432/tsdb".into(), series_type: "".into() });

        let env = |k: &str| match k {
            "API_DB" => Some("postgres://tsdb:tsdb@stores:5432/tsdb".to_string()),
            "API_SERIES_TYPE" => Some("energy.measurements.Measurement".to_string()),
            "API_LISTEN" => Some(String::new()),
            _ => None,
        };
        let s = settings(&[], env).unwrap();
        assert_eq!(s.db, "postgres://tsdb:tsdb@stores:5432/tsdb");
        assert_eq!(s.series_type, "energy.measurements.Measurement");
        assert_eq!(s.listen, ":8081");

        let args: Vec<String> = ["-listen", ":9000", "--db=postgres://x/y", "-series-type", "t"].map(String::from).into();
        let s = settings(&args, env).unwrap();
        assert_eq!(s, Settings { listen: ":9000".into(), db: "postgres://x/y".into(), series_type: "t".into() });

        assert!(settings(&["-nope".to_string()], none).is_err());
        assert!(settings(&["-db".to_string()], none).is_err());
    }

    #[test]
    fn bind_addresses() {
        assert_eq!(bind_address(":8081"), "0.0.0.0:8081");
        assert_eq!(bind_address("127.0.0.1:8081"), "127.0.0.1:8081");
    }
}
