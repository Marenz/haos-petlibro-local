//! SQLite log of everything the feeders report, plus the persisted meal queue.
//!
//! The `visits`, `feeds` and `raw` tables keep the exact schema of the old
//! `polar_presence.py` logger so its history can simply be copied over.
//! Rollback journal (not WAL) so a non-root `polarctl` can read it read-only.

use anyhow::Result;
use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde_json::Value;
use std::path::Path;

pub struct Store {
    con: Connection,
}

pub fn iso(ts: f64) -> String {
    DateTime::<Utc>::from_timestamp(ts.floor() as i64, 0)
        .unwrap_or_default()
        .to_rfc3339_opts(SecondsFormat::Secs, false)
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(dir) = path.parent() {
            if !dir.as_os_str().is_empty() {
                std::fs::create_dir_all(dir)?;
            }
        }
        let con = Connection::open(path)?;
        Self::init(con)
    }

    pub fn open_readonly(path: &Path) -> Result<Self> {
        let con = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        con.busy_timeout(std::time::Duration::from_secs(5))?;
        Ok(Self { con })
    }

    #[cfg(test)]
    pub fn memory() -> Result<Self> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(con: Connection) -> Result<Self> {
        con.busy_timeout(std::time::Duration::from_secs(5))?;
        con.execute_batch(
            "PRAGMA journal_mode=DELETE;
            CREATE TABLE IF NOT EXISTS visits(
                id INTEGER PRIMARY KEY AUTOINCREMENT, device TEXT,
                near_ts REAL, leave_ts REAL, seconds REAL,
                near_iso TEXT, leave_iso TEXT, source TEXT);
            CREATE TABLE IF NOT EXISTS feeds(
                id INTEGER PRIMARY KEY AUTOINCREMENT, device TEXT,
                ts REAL, ts_iso TEXT, step TEXT, plate INTEGER,
                plan_id INTEGER, duration INTEGER, finished INTEGER);
            CREATE TABLE IF NOT EXISTS raw(
                id INTEGER PRIMARY KEY AUTOINCREMENT, device TEXT,
                ts REAL, ts_iso TEXT, topic TEXT, cmd TEXT, payload TEXT);
            CREATE TABLE IF NOT EXISTS meal_state(
                device TEXT PRIMARY KEY, state TEXT NOT NULL, updated REAL);
            CREATE TABLE IF NOT EXISTS meal_log(
                id INTEGER PRIMARY KEY AUTOINCREMENT, device TEXT,
                ts REAL, ts_iso TEXT, mode TEXT, kind TEXT, plate INTEGER, detail TEXT);
            CREATE INDEX IF NOT EXISTS visits_dev_ts ON visits(device, near_ts);
            CREATE INDEX IF NOT EXISTS feeds_dev_ts ON feeds(device, ts);
            CREATE INDEX IF NOT EXISTS meal_log_ts ON meal_log(ts);",
        )?;
        Ok(Self { con })
    }

    pub fn raw(&self, device: &str, ts: f64, topic: &str, payload: &Value) -> Result<()> {
        let cmd = payload.get("cmd").and_then(Value::as_str);
        let mut text = payload.to_string();
        if text.len() > 4000 {
            let mut cut = 4000;
            while !text.is_char_boundary(cut) {
                cut -= 1;
            }
            text.truncate(cut);
        }
        self.con.execute(
            "INSERT INTO raw(device, ts, ts_iso, topic, cmd, payload) VALUES (?,?,?,?,?,?)",
            params![device, ts, iso(ts), topic, cmd, text],
        )?;
        Ok(())
    }

    pub fn visit(&self, device: &str, near: f64, leave: f64, source: &str) -> Result<f64> {
        let secs = ((leave - near) * 10.0).round() / 10.0;
        self.con.execute(
            "INSERT INTO visits(device, near_ts, leave_ts, seconds, near_iso, leave_iso, source)
             VALUES (?,?,?,?,?,?,?)",
            params![device, near, leave, secs, iso(near), iso(leave), source],
        )?;
        Ok(secs)
    }

    pub fn feed(&self, device: &str, ts: f64, p: &Value) -> Result<()> {
        self.con.execute(
            "INSERT INTO feeds(device, ts, ts_iso, step, plate, plan_id, duration, finished)
             VALUES (?,?,?,?,?,?,?,?)",
            params![
                device,
                ts,
                iso(ts),
                p.get("execStep").and_then(Value::as_str),
                p.get("plate").and_then(Value::as_i64),
                p.get("planId").and_then(Value::as_i64),
                p.get("feedingDuration").and_then(Value::as_i64),
                p.get("finished").and_then(Value::as_bool).unwrap_or(false) as i64,
            ],
        )?;
        Ok(())
    }

    /// Delete raw posts older than `before`; visits, feeds and meals stay.
    pub fn prune_raw(&self, before: f64) -> Result<usize> {
        Ok(self.con.execute("DELETE FROM raw WHERE ts < ?", [before])?)
    }

    pub fn load_meals(&self, device: &str) -> Result<Option<String>> {
        Ok(self
            .con
            .query_row(
                "SELECT state FROM meal_state WHERE device=?",
                [device],
                |r| r.get(0),
            )
            .optional()?)
    }

    pub fn save_meals(&self, device: &str, ts: f64, state: &str) -> Result<()> {
        self.con.execute(
            "INSERT INTO meal_state(device, state, updated) VALUES (?,?,?)
             ON CONFLICT(device) DO UPDATE SET state=excluded.state, updated=excluded.updated",
            params![device, state, ts],
        )?;
        Ok(())
    }

    pub fn log(
        &self,
        device: &str,
        ts: f64,
        mode: &str,
        kind: &str,
        plate: Option<i64>,
        detail: &str,
    ) -> Result<()> {
        self.con.execute(
            "INSERT INTO meal_log(device, ts, ts_iso, mode, kind, plate, detail) VALUES (?,?,?,?,?,?,?)",
            params![device, ts, iso(ts), mode, kind, plate, detail],
        )?;
        Ok(())
    }

    pub fn con(&self) -> &Connection {
        &self.con
    }
}

/// Presence from the pet sensor and the IR beam, merged into visits exactly
/// like the old Python logger: the first of NEAR / ir=1 opens a visit, the
/// first of LEAVE / ir=0 closes it.
#[derive(Default)]
pub struct Presence {
    near: Option<(f64, &'static str)>,
}

impl Presence {
    /// Returns `(near_ts, source)` when this message closes a visit.
    pub fn handle(&mut self, payload: &Value, ts: f64) -> Option<(f64, &'static str)> {
        let (open, source) = match payload.get("cmd").and_then(Value::as_str)? {
            "PET_DETECT_EVENT" => match payload.get("type").and_then(Value::as_str)? {
                "NEAR" => (true, "pet_detect"),
                "LEAVE" => (false, "pet_detect"),
                _ => return None,
            },
            "MACHINE_INFRARED_EVENT" => (payload.get("irState")?.as_bool()?, "ir"),
            _ => return None,
        };
        if open {
            self.near.get_or_insert((ts, source));
            None
        } else {
            self.near.take().map(|(near, _)| (near, source))
        }
    }

    pub fn is_open(&self) -> bool {
        self.near.is_some()
    }

    /// Start of the visit in progress, if any.
    pub fn near(&self) -> Option<f64> {
        self.near.map(|(near, _)| near)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn presence_merges_sources_like_python() {
        let mut p = Presence::default();
        assert_eq!(
            p.handle(&json!({"cmd":"PET_DETECT_EVENT","type":"NEAR"}), 10.0),
            None
        );
        assert_eq!(
            p.handle(
                &json!({"cmd":"MACHINE_INFRARED_EVENT","irState":true}),
                11.0
            ),
            None
        );
        assert_eq!(
            p.handle(
                &json!({"cmd":"MACHINE_INFRARED_EVENT","irState":false}),
                20.0
            ),
            Some((10.0, "ir"))
        );
        assert_eq!(
            p.handle(&json!({"cmd":"PET_DETECT_EVENT","type":"LEAVE"}), 21.0),
            None
        );
        assert!(!p.is_open());
        assert_eq!(p.near(), None);
        p.handle(&json!({"cmd":"PET_DETECT_EVENT","type":"NEAR"}), 30.0);
        assert_eq!(p.near(), Some(30.0));
        assert_eq!(p.handle(&json!({"cmd":"HEARTBEAT"}), 22.0), None);
    }

    #[test]
    fn store_roundtrip() {
        let s = Store::memory().unwrap();
        assert_eq!(s.visit("D", 100.0, 112.34, "ir").unwrap(), 12.3);
        s.feed("D", 5.0, &json!({"execStep":"OPEN_DOOR","plate":2,"planId":666666666,"feedingDuration":60,"finished":false})).unwrap();
        s.raw("D", 5.0, "t", &json!({"cmd":"X","pad":"é".repeat(3000)}))
            .unwrap();
        s.raw("D", 50.0, "t", &json!({"cmd":"Y"})).unwrap();
        assert_eq!(s.prune_raw(10.0).unwrap(), 1);
        assert_eq!(s.prune_raw(10.0).unwrap(), 0);
        s.save_meals("D", 1.0, "{}").unwrap();
        s.save_meals("D", 2.0, "{\"a\":1}").unwrap();
        assert_eq!(s.load_meals("D").unwrap().as_deref(), Some("{\"a\":1}"));
        assert_eq!(s.load_meals("E").unwrap(), None);
        s.log("D", 1.0, "shadow", "serve", Some(1), "x").unwrap();
        let plate: i64 = s
            .con()
            .query_row("SELECT plate FROM feeds", [], |r| r.get(0))
            .unwrap();
        assert_eq!(plate, 2);
        assert_eq!(iso(1796734823.7), "2026-12-08T13:00:23+00:00");
    }
}
