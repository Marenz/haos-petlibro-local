use anyhow::{bail, ensure, Result};
use chrono::{DateTime, Datelike, Offset, TimeZone, Timelike, Utc};
use chrono_tz::Tz;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    net::Ipv4Addr,
    time::{Duration, Instant},
};
use uuid::Uuid;

pub const EVENTS: [&str; 4] = [
    "DEVICE_START_EVENT",
    "ATTR_PUSH_EVENT",
    "GET_FEEDING_PLAN_EVENT",
    "WET_GRAIN_OUTPUT_EVENT",
];
pub const SETTABLE_ATTRS: [&str; 12] = [
    "lightSwitch",
    "enableLight",
    "enableSound",
    "soundSwitch",
    "volume",
    "ringerMode",
    "ringerInterval",
    "ringerDuration",
    "closeDoorTime",
    "platePosition",
    "doorCheckSignalTime",
    "doorNotcheckSignalTime",
];
fn id() -> String {
    Uuid::new_v4().simple().to_string()
}
pub fn validate_serial(serial: &str) -> Result<()> {
    ensure!(
        !serial.is_empty()
            && serial.bytes().all(|b| b.is_ascii_alphanumeric())
            && !serial.starts_with("EXAMPLE")
            && !serial.starts_with("YOUR"),
        "Set POLAR_SERIAL to your device serial (letters and digits)."
    );
    Ok(())
}
pub fn validate_local_address(host: &str, port: u16) -> Result<()> {
    let ip: Ipv4Addr = host.parse()?;
    ensure!(
        !ip.is_loopback() && !ip.is_unspecified() && !ip.is_multicast(),
        "POLAR_LOCAL_HOST must be a device-reachable IPv4 address"
    );
    ensure!(port > 0, "POLAR_LOCAL_PORT must be 1..65535");
    Ok(())
}
pub fn ntp_payload(tz: Tz, now: DateTime<Utc>) -> Value {
    let offset = |ts| {
        tz.timestamp_opt(ts, 0)
            .unwrap()
            .offset()
            .fix()
            .local_minus_utc()
    };
    let current = offset(now.timestamp());
    let mut previous = current;
    let mut cursor = now.timestamp();
    let mut transitions = Vec::new();
    for _ in 0..400 * 4 {
        cursor += 6 * 3600;
        let next = offset(cursor);
        if next != previous {
            let (mut lo, mut hi) = (cursor - 6 * 3600, cursor);
            while hi - lo > 1 {
                let mid = (lo + hi) / 2;
                if offset(mid) == previous {
                    lo = mid;
                } else {
                    hi = mid;
                }
            }
            transitions.push((hi * 1000, next));
            previous = next;
            if transitions.len() == 2 {
                break;
            }
        }
    }
    let first = transitions.first().copied().unwrap_or((0, current));
    let second = transitions.get(1).copied().unwrap_or((0, current));
    json!({"cmd":"NTP", "ts":now.timestamp_millis(), "code":0, "calibrationTag":false,
        "timezoneOffsetSeconds":current, "nextDSTOffsetSeconds":first.1, "nextDSTTransitionTs":first.0,
        "secondNextDSTOffsetSeconds":second.1, "secondNextDSTTransitionTs":second.0, "timezone":current as f64 / 3600.0})
}
pub fn config_payload(host: &str, port: u16, now: DateTime<Utc>) -> Value {
    json!({"cmd":"DEVICE_CONFIG_SYNC", "ts":now.timestamp_millis(), "msgId":id(),
        "mqttAddr":[{"host":host,"port":port}], "httpsAddr":"api.us.petlibro.com", "linkId":id()})
}
fn positive(value: &Value, name: &str) -> Result<()> {
    let integer = value
        .as_number()
        .map(ToString::to_string)
        .unwrap_or_default();
    ensure!(
        !integer.is_empty()
            && integer.bytes().all(|b| b.is_ascii_digit())
            && integer.bytes().any(|b| b != b'0'),
        "{name} must be a positive integer"
    );
    Ok(())
}
pub fn feed_payload(plate: &Value, duration: &Value, tz: Tz, now: DateTime<Utc>) -> Result<Value> {
    positive(plate, "plate")?;
    positive(duration, "duration")?;
    let local = now.with_timezone(&tz);
    Ok(
        json!({"cmd":"WET_GRAIN_FEEDING_PLAN_SERVICE", "ts":now.timestamp_millis(),
        "msgId":format!("local-{}", &id()[..12]), "plans":[{"planId":666666666,
        "executionTime":local.format("%H:%M").to_string(), "executionDay":local.format("%Y-%m-%d").to_string(),
        "plate":plate, "feedingDuration":duration, "feedNowState":true}]}),
    )
}
pub fn echo_payload(base: &str, topic: &str, data: &Value, now: DateTime<Utc>) -> Option<Value> {
    let obj = data.as_object()?;
    let cmd = obj.get("cmd")?.as_str()?;
    if topic != format!("{base}/event/post") || obj.contains_key("linkId") || !EVENTS.contains(&cmd)
    {
        return None;
    }
    let mut echo = json!({"cmd":cmd, "msgId":data.get("msgId").unwrap_or(&json!("")), "code":0, "linkId":id(), "ts":now.timestamp_millis()});
    if cmd == "WET_GRAIN_OUTPUT_EVENT" {
        echo["execStep"] = data.get("execStep").cloned().unwrap_or(json!(""));
    }
    Some(echo)
}
pub fn set_payload(data: &Value, now: DateTime<Utc>) -> Result<Value> {
    let attr = data.get("attr").and_then(Value::as_str).unwrap_or("");
    let value = data.get("value").unwrap_or(&Value::Null);
    ensure!(
        SETTABLE_ATTRS.contains(&attr) && !value.is_null(),
        "invalid or disallowed set"
    );
    let mut result = json!({"cmd":"ATTR_SET_SERVICE", "ts":now.timestamp_millis(), "msgId":format!("set-{}", &id()[..8])});
    result[attr] = value.clone();
    Ok(result)
}
/// Longest schedule the file may hold.
pub const MAX_SCHEDULES: usize = 24;

/// Deterministic, stable id for entries that arrive without one (hand-edited
/// files, older schedule files) so the HA list and its remove-by-id stay in
/// sync across reloads.
fn content_id(value: &Value) -> String {
    let text = serde_json::to_string(value).unwrap_or_default();
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.bytes() {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("h{hash:016x}")
}

/// Validate one schedule entry and return the canonical form that is stored and
/// published: `{id, time, plate, duration, days, enabled}`.
pub fn normalize_entry(entry: &Value) -> Result<Value> {
    ensure!(entry.is_object(), "schedule entry must be an object");
    let clock = entry["time"].as_str().unwrap_or("").to_owned();
    let b = clock.as_bytes();
    ensure!(
        b.len() == 5 && b[2] == b':' && [b[0], b[1], b[3], b[4]].iter().all(u8::is_ascii_digit),
        "schedule time must be HH:MM"
    );
    let hour: u32 = clock[..2].parse()?;
    let minute: u32 = clock[3..].parse()?;
    ensure!(hour <= 23 && minute <= 59, "schedule time out of range");
    let plate = entry.get("plate").cloned().unwrap_or(json!(1));
    positive(&plate, "plate")?;
    let plate = plate.as_i64().unwrap_or(1);
    ensure!((1..=3).contains(&plate), "plate must be 1..3");
    let duration = entry.get("duration").cloned().unwrap_or(json!(240));
    positive(&duration, "duration")?;
    let duration = duration.as_i64().unwrap_or(240);
    ensure!(
        (1..=3600).contains(&duration),
        "duration must be 1..3600 seconds"
    );
    let days = entry
        .get("days")
        .cloned()
        .unwrap_or(json!([0, 1, 2, 3, 4, 5, 6]));
    let days = days
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("schedule days must be integers 0..6"))?;
    let mut days_out: Vec<u64> = Vec::new();
    for day in days {
        match day.as_u64() {
            Some(d) if d <= 6 => {
                if !days_out.contains(&d) {
                    days_out.push(d);
                }
            }
            _ => bail!("schedule days must be integers 0..6"),
        }
    }
    days_out.sort_unstable();
    ensure!(!days_out.is_empty(), "schedule needs at least one day");
    let enabled = match entry.get("enabled") {
        Some(Value::Bool(flag)) => *flag,
        Some(_) => bail!("schedule enabled must be a boolean"),
        None => true,
    };
    let id = match entry.get("id").and_then(Value::as_str) {
        Some(id)
            if !id.is_empty()
                && id.len() <= 40
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') =>
        {
            id.to_owned()
        }
        Some(_) => bail!("schedule id must be 1-40 chars of [A-Za-z0-9_-]"),
        None => String::new(),
    };
    let seed = json!({
        "time":clock, "plate":plate, "duration":duration, "days":days_out
    });
    let id = if id.is_empty() { content_id(&seed) } else { id };
    Ok(json!({
        "id":id, "time":clock, "plate":plate, "duration":duration,
        "days":days_out, "enabled":enabled
    }))
}

/// Read the schedule file, discarding entries that no longer validate.
pub fn read_entries(path: &std::path::Path) -> Result<Vec<Value>> {
    let raw = match std::fs::read(path) {
        Ok(raw) => raw,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err.into()),
    };
    let value = serde_json::from_slice::<Value>(&raw).unwrap_or(Value::Null);
    Ok(value
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|entry| normalize_entry(entry).ok())
                .collect()
        })
        .unwrap_or_default())
}

/// Write the canonical schedule atomically (temp file + rename).
pub fn write_entries(path: &std::path::Path, entries: &[Value]) -> Result<()> {
    let body = serde_json::to_vec_pretty(&Value::Array(entries.to_vec()))?;
    let tmp = path.with_extension("json.tmp");
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    std::fs::write(&tmp, body)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// The retained `polar/schedule` payload: count + every entry (1-based index).
pub fn schedule_state(entries: &[Value]) -> Value {
    let items: Vec<Value> = entries
        .iter()
        .enumerate()
        .map(|(i, entry)| {
            let mut entry = entry.clone();
            entry["index"] = json!(i + 1);
            entry
        })
        .collect();
    json!({"count": items.len(), "entries": items})
}

pub fn schedule_summary(path: &std::path::Path) -> Result<Value> {
    Ok(schedule_state(&read_entries(path)?)["entries"].clone())
}

/// Resolve a command's `index` (1-based) or `id` to a position in `entries`.
fn schedule_index(data: &Value, entries: &[Value]) -> Result<usize> {
    if let Some(index) = data.get("index").and_then(Value::as_u64) {
        let index = index as usize;
        ensure!(
            index >= 1 && index <= entries.len(),
            "schedule index out of range"
        );
        return Ok(index - 1);
    }
    if let Some(id) = data.get("id").and_then(Value::as_str) {
        if let Some(pos) = entries
            .iter()
            .position(|entry| entry["id"].as_str() == Some(id))
        {
            return Ok(pos);
        }
        bail!("no schedule entry with id {id}");
    }
    bail!("schedule command needs index or id")
}

pub type ScheduleKey = (String, String, String, String);
pub fn schedule_due(
    entry: &Value,
    tz: Tz,
    now: DateTime<Utc>,
    previous: Option<i64>,
) -> Result<Option<ScheduleKey>> {
    let entry = normalize_entry(entry)?;
    if !entry["enabled"].as_bool().unwrap_or(true) {
        return Ok(None);
    }
    let clock = entry["time"].as_str().unwrap_or("").to_owned();
    let hour: u32 = clock[..2].parse()?;
    let minute: u32 = clock[3..].parse()?;
    let plate = entry["plate"].as_i64().unwrap_or(1);
    let days = entry["days"].as_array().cloned().unwrap_or_default();
    let current = now.timestamp().div_euclid(60);
    let start = previous.map_or(current, |p| (current - 5).max(p.min(current)));
    for m in start..=current {
        let local = tz.timestamp_opt(m * 60, 0).unwrap();
        if days.contains(&json!(local.weekday().num_days_from_monday()))
            && (local.hour(), local.minute()) == (hour, minute)
        {
            return Ok(Some((
                local.date_naive().to_string(),
                clock,
                plate.to_string(),
                entry["id"].as_str().unwrap_or("").to_owned(),
            )));
        }
    }
    Ok(None)
}

pub struct Cloud {
    pub base: String,
    pub tz: Tz,
    pub host: String,
    pub port: u16,
    pub connected: bool,
    pub config_due: Option<Instant>,
    pub attr_due: Option<Instant>,
    pub last_status: Option<serde_json::Map<String, Value>>,
    pub last_heart: Option<Instant>,
    pub status_online: bool,
    pub attrs: serde_json::Map<String, Value>,
    pub schedule_file: std::path::PathBuf,
    // shortcut: deduplication is process-local; add a durable ledger for restart safety.
    pub last_fired: HashMap<ScheduleKey, i64>,
    pub previous_minute: Option<i64>,
    /// Optional override for which plate a due schedule entry serves. Called
    /// with the canonical entry, only while connected; returns the plate to
    /// open. Must be side-effect free: it can run again on every tick until a
    /// publish succeeds. Deduplication keys stay on the original entry, so a
    /// changing answer can never re-fire a slot.
    pub pick_plate: Option<PlatePicker>,
    /// Called once per slot, after its feed publish was accepted, with the
    /// canonical entry and the plate actually sent. Commit side effects here.
    pub on_fired: Option<FiredHook>,
}
/// Plate override hook, see [`Cloud::pick_plate`].
pub type PlatePicker = Box<dyn FnMut(&Value, DateTime<Utc>) -> i64 + Send>;
/// Slot-fired hook, see [`Cloud::on_fired`].
pub type FiredHook = Box<dyn FnMut(&Value, i64, DateTime<Utc>) + Send>;
// Return true only when the MQTT client accepted the QoS 1 publication.
pub type Publisher<'a> = dyn FnMut(&str, Value, bool) -> bool + 'a;
impl Cloud {
    pub fn new(serial: &str, tz: Tz, host: String, port: u16) -> Self {
        Self {
            base: format!("dl/PLAF109/{serial}/device"),
            tz,
            host,
            port,
            connected: false,
            config_due: None,
            attr_due: None,
            last_status: None,
            last_heart: None,
            status_online: false,
            attrs: serde_json::Map::new(),
            schedule_file: "/root/polar_schedule.json".into(),
            last_fired: HashMap::new(),
            previous_minute: None,
            pick_plate: None,
            on_fired: None,
        }
    }
    pub fn subscriptions(&self) -> [String; 2] {
        [format!("{}/+/post", self.base), "polar/cmd/#".into()]
    }
    /// Mark the broker session live and schedule an attribute refresh.
    ///
    /// Attributes live only in memory, so every (re)connect starts from an empty
    /// map. Without a fetch the attribute-backed HA entities (light/sound/volume)
    /// render `off` until the device volunteers an ATTR_PUSH_EVENT, which it may
    /// never do.
    pub fn on_connect(&mut self, mono: Instant) {
        self.connected = true;
        self.attr_due = Some(mono + Duration::from_secs(2));
    }
    pub fn attr_request(&self, now: DateTime<Utc>) -> Value {
        json!({"cmd":"ATTR_GET_SERVICE", "ts":now.timestamp_millis(), "msgId":format!("attr-{}", &id()[..8])})
    }
    /// Republish the retained status with the current attribute map, when a
    /// heartbeat has already established the rest of the payload.
    fn publish_status(&self, send: &mut Publisher<'_>) -> bool {
        let Some(status) = self.last_status.as_ref() else {
            return false;
        };
        let mut status = status.clone();
        status.insert("attrs".into(), Value::Object(self.attrs.clone()));
        self.publish("polar/status", Value::Object(status), true, send)
    }
    fn publish(&self, topic: &str, data: Value, retained: bool, send: &mut Publisher<'_>) -> bool {
        if !self.connected {
            eprintln!("publish skipped while disconnected: {topic}");
            return false;
        }
        let ok = send(topic, data, retained);
        if !ok {
            eprintln!("publish failed: topic={topic}");
        }
        ok
    }
    pub fn message(
        &mut self,
        topic: &str,
        raw: &[u8],
        retained: bool,
        now: DateTime<Utc>,
        mono: Instant,
        send: &mut Publisher<'_>,
    ) -> Result<()> {
        // The bell takes no arguments, so a plain-text payload (an MQTT button
        // sending its default "PRESS") must not be rejected as invalid JSON.
        let data: Value = match serde_json::from_slice(raw) {
            Ok(value) => value,
            Err(_) if topic == "polar/cmd/bell" => json!({}),
            Err(err) => return Err(err.into()),
        };
        if retained || !data.is_object() || data.get("linkId").is_some() {
            return Ok(());
        }
        let Some(cmd) = data
            .get("cmd")
            .unwrap_or(&json!(""))
            .as_str()
            .map(str::to_owned)
        else {
            return Ok(());
        };
        let service = format!("{}/service/sub", self.base);
        if topic == format!("{}/heart/post", self.base) && cmd == "HEARTBEAT" {
            self.last_heart = Some(mono);
            self.status_online = true;
            let mut status = serde_json::Map::new();
            status.insert("online".into(), json!(true));
            status.insert("count".into(), data["count"].clone());
            status.insert("rssi".into(), data["rssi"].clone());
            status.insert("temperature".into(), data["temperature"].clone());
            status.insert("device_ts".into(), data["ts"].clone());
            status.insert("seen_at".into(), json!(now.timestamp_millis()));
            status.insert("attrs".into(), Value::Object(self.attrs.clone()));
            status.insert("schedule".into(), schedule_summary(&self.schedule_file)?);
            self.last_status = Some(status.clone());
            self.publish("polar/status", Value::Object(status), true, send);
        } else if topic == format!("{}/ntp/post", self.base) && cmd == "NTP" {
            self.publish(
                &format!("{}/ntp/sub", self.base),
                ntp_payload(self.tz, now),
                false,
                send,
            );
        } else if topic == format!("{}/event/post", self.base) {
            // ATTR_PUSH_EVENT carries a spontaneous change; the ATTR_GET_SERVICE
            // reply to our own post-connect fetch carries the full attribute set.
            if cmd == "ATTR_PUSH_EVENT"
                || (cmd == "ATTR_GET_SERVICE" && data.get("code") == Some(&json!(0)))
            {
                let mut changed = false;
                for (key, value) in data.as_object().unwrap() {
                    if SETTABLE_ATTRS.contains(&key.as_str()) {
                        self.attrs.insert(key.clone(), value.clone());
                        changed = true;
                    }
                }
                if changed {
                    self.publish_status(send);
                }
            }
            if let Some(echo) = echo_payload(&self.base, topic, &data, now) {
                self.publish(&format!("{}/event/sub", self.base), echo, false, send);
            }
            if cmd == "DEVICE_START_EVENT" && self.config_due.is_none() {
                self.config_due = Some(mono + Duration::from_millis(1500));
            }
        } else if topic == "polar/cmd/feed" {
            let payload = feed_payload(
                data.get("plate").unwrap_or(&json!(1)),
                data.get("duration").unwrap_or(&json!(60)),
                self.tz,
                now,
            )?;
            self.publish(&service, payload, false, send);
        } else if topic == "polar/cmd/config" {
            self.publish(
                &service,
                config_payload(&self.host, self.port, now),
                false,
                send,
            );
        } else if topic == "polar/cmd/set" {
            let payload = set_payload(&data, now)?;
            self.attrs.insert(
                data["attr"].as_str().unwrap().to_owned(),
                data["value"].clone(),
            );
            self.publish(&service, payload, false, send);
        } else if topic == "polar/cmd/schedule" {
            self.schedule_command(&data, send)?;
        } else if topic == "polar/cmd/bell" {
            // Captured from the vendor cloud: the chime is a function test, not an
            // attribute write. `ATTR_SET_SERVICE {ringerMode:"RING"}` is accepted
            // (code 0, echoed in ATTR_PUSH_EVENT) but never makes a sound.
            self.publish(&service, json!({"cmd":"DEVICE_FUNCTION_TEST_SERVICE","ts":now.timestamp_millis(),"action":"AUDIO","linkId":id()}), false, send);
        }
        Ok(())
    }
    pub fn timers(&mut self, now: DateTime<Utc>, mono: Instant, send: &mut Publisher<'_>) {
        if self.attr_due.is_some_and(|due| mono >= due)
            && self.publish(
                &format!("{}/service/sub", self.base),
                self.attr_request(now),
                false,
                send,
            )
        {
            self.attr_due = None;
        }
        if self.config_due.is_some_and(|due| mono >= due)
            && self.publish(
                &format!("{}/service/sub", self.base),
                config_payload(&self.host, self.port, now),
                false,
                send,
            )
        {
            self.config_due = None;
        }
        if let Some(heart) = self.last_heart {
            let silence = mono.duration_since(heart);
            if self.status_online && silence > Duration::from_secs(240) {
                self.status_online = false;
                self.last_status = None;
                self.publish("polar/status", json!({"online":false,"seen_at":now.timestamp_millis() - silence.as_millis() as i64}), true, send);
            }
        }
    }
    /// Republish the retained `polar/schedule` state (entries + count).
    pub fn publish_schedule(&self, send: &mut Publisher<'_>) -> bool {
        let entries = read_entries(&self.schedule_file).unwrap_or_default();
        self.publish("polar/schedule", schedule_state(&entries), true, send)
    }
    /// Apply a `polar/cmd/schedule` request and persist the result.
    ///
    /// Actions: `list`, `add`, `remove`, `enable`, `disable`, `clear`,
    /// `replace` (`{"entries":[...]}`, all-or-nothing). `remove` and
    /// `enable`/`disable` accept either a 1-based `index` or an entry `id`.
    pub fn schedule_command(&mut self, data: &Value, send: &mut Publisher<'_>) -> Result<()> {
        let action = data.get("action").and_then(Value::as_str).unwrap_or("list");
        let mut entries = read_entries(&self.schedule_file)?;
        match action {
            "list" => {}
            "add" => {
                ensure!(
                    entries.len() < MAX_SCHEDULES,
                    "schedule is full ({MAX_SCHEDULES} entries max)"
                );
                let entry = normalize_entry(data)?;
                ensure!(
                    !entries.iter().any(|existing| existing["id"] == entry["id"]),
                    "that schedule entry already exists"
                );
                entries.push(entry);
                write_entries(&self.schedule_file, &entries)?;
            }
            "remove" => {
                let index = schedule_index(data, &entries)?;
                entries.remove(index);
                write_entries(&self.schedule_file, &entries)?;
            }
            "enable" | "disable" => {
                let index = schedule_index(data, &entries)?;
                entries[index]["enabled"] = json!(action == "enable");
                write_entries(&self.schedule_file, &entries)?;
            }
            "clear" => {
                entries.clear();
                write_entries(&self.schedule_file, &entries)?;
            }
            "replace" => {
                // Atomic clear + add: every entry is validated before the
                // file is touched, so a bad entry leaves the schedule intact.
                let items = data
                    .get("entries")
                    .and_then(Value::as_array)
                    .ok_or_else(|| anyhow::anyhow!("replace needs an entries array"))?;
                ensure!(
                    items.len() <= MAX_SCHEDULES,
                    "schedule is full ({MAX_SCHEDULES} entries max)"
                );
                let mut fresh: Vec<Value> = Vec::with_capacity(items.len());
                for item in items {
                    let entry = normalize_entry(item)?;
                    ensure!(
                        !fresh.iter().any(|existing| existing["id"] == entry["id"]),
                        "duplicate schedule entry {}",
                        entry["id"]
                    );
                    fresh.push(entry);
                }
                entries = fresh;
                write_entries(&self.schedule_file, &entries)?;
            }
            other => bail!("unknown schedule action: {other}"),
        }
        if let Some(status) = self.last_status.as_mut() {
            status.insert(
                "schedule".into(),
                schedule_state(&entries)["entries"].clone(),
            );
        }
        self.publish("polar/schedule", schedule_state(&entries), true, send);
        Ok(())
    }
    pub fn schedule(
        &mut self,
        entries: &Value,
        now: DateTime<Utc>,
        send: &mut Publisher<'_>,
    ) -> Result<()> {
        let Some(entries) = entries.as_array() else {
            bail!("schedule must be an array");
        };
        let current = now.timestamp().div_euclid(60);
        self.previous_minute.get_or_insert(current);
        let mut failed = false;
        for entry in entries {
            match schedule_due(entry, self.tz, now, self.previous_minute) {
                Ok(Some(key)) if !self.last_fired.contains_key(&key) => {
                    let mut plate = entry.get("plate").cloned().unwrap_or(json!(1));
                    let canonical = normalize_entry(entry).ok();
                    // A disconnected publish fails anyway; don't consult the
                    // hook for a slot that will be retried on the next tick.
                    if let (true, Some(pick), Some(canonical)) =
                        (self.connected, self.pick_plate.as_mut(), canonical.as_ref())
                    {
                        let chosen = pick(canonical, now);
                        if (1..=3).contains(&chosen) {
                            plate = json!(chosen);
                        }
                    }
                    let payload = feed_payload(
                        &plate,
                        entry.get("duration").unwrap_or(&json!(240)),
                        self.tz,
                        now,
                    )?;
                    if self.publish(&format!("{}/service/sub", self.base), payload, false, send) {
                        self.last_fired.insert(key, now.timestamp());
                        if let (Some(fired), Some(canonical)) =
                            (self.on_fired.as_mut(), canonical.as_ref())
                        {
                            fired(canonical, plate.as_i64().unwrap_or(1), now);
                        }
                    } else {
                        failed = true;
                    }
                }
                Err(err) => eprintln!("invalid schedule entry: {err}"),
                _ => {}
            }
        }
        if self.connected && !failed {
            self.previous_minute = Some(current);
        }
        self.last_fired
            .retain(|_, ts| *ts > now.timestamp() - 3 * 86400);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
