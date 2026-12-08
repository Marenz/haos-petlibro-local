//! `/etc/polar/polard.toml`: every feeder, the shared timezone, the database
//! and the meal-queue policy in one file. Read by both `polard` and `polarctl`.

use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use std::path::{Path, PathBuf};

pub const DEFAULT_PATH: &str = "/etc/polar/polard.toml";

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default = "default_tz")]
    pub timezone: String,
    #[serde(default = "default_db")]
    pub db: PathBuf,
    /// Keep raw device posts this many days (0 = forever). Visits, feeds and
    /// meal history are kept regardless.
    #[serde(default = "default_raw_retention")]
    pub raw_retention_days: u32,
    #[serde(default)]
    pub meals: MealConfig,
    #[serde(rename = "feeder")]
    pub feeders: Vec<Feeder>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Feeder {
    /// Short human name used by `polarctl --feeder`.
    pub name: String,
    pub serial: String,
    /// Broker the daemon (and polarctl) connects to.
    pub broker: String,
    pub port: u16,
    /// Broker address pinned into the device (DEVICE_CONFIG_SYNC).
    pub local_host: String,
    pub local_port: u16,
    pub schedule: PathBuf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    /// Plain schedule, no queue bookkeeping decisions.
    Off,
    /// Track plates and log what the queue would do; feed per schedule.
    #[default]
    Shadow,
    /// Serve the oldest uneaten plate and reopen untouched ones.
    Active,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct MealConfig {
    pub mode: Mode,
    /// Cumulative presence while a plate is open that counts as "eaten".
    pub eaten_seconds: f64,
    /// Reopen an untouched plate this long after its door closed.
    pub retry_after_minutes: i64,
    /// Reopens per plate after the first serving.
    pub max_retries: u32,
    /// Don't schedule a reopen that would still be open this close to the next slot.
    pub retry_guard_minutes: i64,
    /// Plate is thrown out after being open this long in total.
    pub max_open_minutes: i64,
    /// Plate is thrown out this long after `polarctl loaded`.
    pub max_age_hours: i64,
}

impl Default for MealConfig {
    fn default() -> Self {
        Self {
            mode: Mode::Shadow,
            eaten_seconds: 45.0,
            retry_after_minutes: 90,
            max_retries: 2,
            retry_guard_minutes: 30,
            max_open_minutes: 240,
            max_age_hours: 24,
        }
    }
}

fn default_tz() -> String {
    "Europe/Berlin".into()
}
fn default_raw_retention() -> u32 {
    90
}
fn default_db() -> PathBuf {
    "/var/lib/polar/polar.db".into()
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let raw =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        Self::parse(&raw).with_context(|| format!("parsing {}", path.display()))
    }

    pub fn parse(raw: &str) -> Result<Self> {
        let cfg: Config = toml::from_str(raw)?;
        cfg.tz()?;
        ensure!(!cfg.feeders.is_empty(), "no [[feeder]] configured");
        for (i, f) in cfg.feeders.iter().enumerate() {
            polar_cloud::validate_serial(&f.serial)?;
            polar_cloud::validate_local_address(&f.local_host, f.local_port)?;
            ensure!(f.port > 0, "feeder {}: port must be 1..65535", f.name);
            ensure!(!f.name.is_empty(), "feeder {i}: empty name");
            for g in &cfg.feeders[..i] {
                ensure!(g.name != f.name, "duplicate feeder name {}", f.name);
                ensure!(g.serial != f.serial, "duplicate feeder serial {}", f.serial);
                // polar/* topics are not scoped by serial: one broker per feeder.
                ensure!(
                    (g.broker.as_str(), g.port) != (f.broker.as_str(), f.port),
                    "feeders {} and {} share broker {}:{}; each needs its own",
                    g.name,
                    f.name,
                    f.broker,
                    f.port
                );
                ensure!(
                    g.schedule != f.schedule,
                    "feeders {} and {} share a schedule file; give each its own",
                    g.name,
                    f.name
                );
            }
        }
        let m = &cfg.meals;
        ensure!(m.eaten_seconds > 0.0, "meals.eaten_seconds must be > 0");
        ensure!(
            m.retry_after_minutes > 0 && m.max_open_minutes > 0 && m.max_age_hours > 0,
            "meal durations must be positive"
        );
        ensure!(
            m.retry_guard_minutes >= 0,
            "meals.retry_guard_minutes must be >= 0"
        );
        Ok(cfg)
    }

    pub fn tz(&self) -> Result<chrono_tz::Tz> {
        self.timezone
            .parse()
            .map_err(|e| anyhow::anyhow!("bad timezone {}: {e}", self.timezone))
    }

    /// Feeders matching `sel` (name, full serial or serial suffix); all if `None`.
    pub fn select(&self, sel: Option<&str>) -> Result<Vec<&Feeder>> {
        let Some(sel) = sel else {
            return Ok(self.feeders.iter().collect());
        };
        let sel_up = sel.to_ascii_uppercase();
        let found: Vec<_> = self
            .feeders
            .iter()
            .filter(|f| f.name == sel || f.serial.ends_with(&sel_up))
            .collect();
        ensure!(!found.is_empty(), "no feeder matches {sel:?}");
        Ok(found)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub const SAMPLE: &str = r#"
timezone = "Europe/Berlin"
db = "/tmp/polar.db"
[meals]
mode = "active"
eaten_seconds = 30
[[feeder]]
name = "a"
serial = "TESTSERIALAAAA9AB3"
broker = "192.168.1.200"
port = 1884
local_host = "192.168.1.200"
local_port = 1884
schedule = "/var/lib/polar/schedule-a.json"
[[feeder]]
name = "b"
serial = "TESTSERIALBBBBDDB2"
broker = "192.168.1.200"
port = 1885
local_host = "192.168.1.200"
local_port = 1885
schedule = "/var/lib/polar/schedule-b.json"
"#;

    #[test]
    fn parses_and_defaults() {
        let c = Config::parse(SAMPLE).unwrap();
        assert_eq!(c.feeders.len(), 2);
        assert_eq!(c.meals.mode, Mode::Active);
        assert_eq!(c.meals.eaten_seconds, 30.0);
        assert_eq!(c.meals.max_retries, 2, "unset keys keep defaults");
        assert_eq!(c.raw_retention_days, 90);
        assert_eq!(c.select(Some("ddb2")).unwrap()[0].name, "b");
        assert_eq!(c.select(Some("a")).unwrap()[0].port, 1884);
        assert_eq!(c.select(None).unwrap().len(), 2);
        assert!(c.select(Some("zz")).is_err());
    }

    #[test]
    fn default_mode_is_shadow() {
        let raw = SAMPLE.replace("mode = \"active\"\n", "");
        assert_eq!(Config::parse(&raw).unwrap().meals.mode, Mode::Shadow);
    }

    #[test]
    fn rejects_bad_config() {
        assert!(Config::parse(&SAMPLE.replace("Europe/Berlin", "Mars/Base")).is_err());
        assert!(Config::parse(&SAMPLE.replace("schedule-b", "schedule-a")).is_err());
        assert!(Config::parse(&SAMPLE.replace("name = \"b\"", "name = \"a\"")).is_err());
        assert!(Config::parse(&SAMPLE.replace(
            "192.168.1.200\"\nlocal_port = 1885",
            "127.0.0.1\"\nlocal_port = 1885"
        ))
        .is_err());
        assert!(Config::parse(
            &SAMPLE.replace("eaten_seconds = 30", "eaten_seconds = 30\nbogus = 1")
        )
        .is_err());
        assert!(Config::parse(&SAMPLE.replace(
            "eaten_seconds = 30",
            "eaten_seconds = 30\nretry_guard_minutes = -5"
        ))
        .is_err());
        assert!(
            Config::parse(&SAMPLE.replace("port = 1885", "port = 1884")).is_err(),
            "shared broker"
        );
    }
}
