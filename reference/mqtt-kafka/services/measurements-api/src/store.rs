//! A small pool of Postgres connections to the series and latest_readings tables.

use std::sync::Mutex;
use std::thread::sleep;
use std::time::Duration;

use postgres::{Client, Config, NoTls};

const MAX_IDLE: usize = 16;

pub struct Pool {
    config: Config,
    idle: Mutex<Vec<Client>>,
}

impl Pool {
    /// Connects, trying 30 times two seconds apart as the other stand-ins do.
    pub fn connect(dsn: &str) -> Result<Pool, postgres::Error> {
        let mut config: Config = dsn.parse()?;
        if config.get_connect_timeout().is_none() {
            config.connect_timeout(Duration::from_secs(5));
        }
        let pool = Pool { config, idle: Mutex::new(Vec::new()) };
        let mut last = None;
        for i in 0..30 {
            if i > 0 {
                sleep(Duration::from_secs(2));
            }
            match pool.config.connect(NoTls) {
                Ok(c) => {
                    pool.put(c);
                    return Ok(pool);
                }
                Err(e) => {
                    eprintln!("store not ready: {e}");
                    last = Some(e);
                }
            }
        }
        Err(last.expect("at least one try"))
    }

    /// An open connection: an idle one, else a new one.
    pub fn get(&self) -> Result<Client, postgres::Error> {
        loop {
            let c = self.idle.lock().unwrap_or_else(|e| e.into_inner()).pop();
            match c {
                Some(c) if !c.is_closed() => return Ok(c),
                Some(_) => continue,
                None => return self.config.connect(NoTls),
            }
        }
    }

    /// Hands a connection back; a broken one is dropped.
    pub fn put(&self, c: Client) {
        if c.is_closed() {
            return;
        }
        let mut idle = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        if idle.len() < MAX_IDLE {
            idle.push(c);
        }
    }
}
