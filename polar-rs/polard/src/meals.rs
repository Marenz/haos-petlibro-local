//! Meal queue for one feeder: which plate holds an uneaten meal, and when to
//! offer it again.
//!
//! Plates are meals in loading order (1, 2, 3). After `polarctl loaded` the
//! queue knows each plate is full; from then on every door cycle is scored by
//! the presence that overlapped the open door. A scheduled slot serves the
//! oldest still-uneaten plate; an untouched plate is reopened after a delay
//! unless the next slot would serve it anyway. Plates expire after
//! `max_age_hours` since loading or `max_open_minutes` of total open time.
//!
//! Door cycles are robust to lost events: a repeated OPEN_DOOR within a minute
//! is one event, an OPEN_DOOR while another cycle is still open finishes that
//! cycle first, and a cycle whose CLOSE_DOOR never arrives is closed at its
//! scheduled end once `CLOSE_GRACE_SECS` have passed. Open time per cycle is
//! clamped to the door duration plus that grace.
//!
//! Safety rule: the queue never withholds food. Without a load mark, or when
//! every tracked plate is eaten/expired, a slot serves its scheduled plate as
//! before. All times are epoch seconds (f64).

use crate::config::{MealConfig, Mode};
use chrono::{Datelike, TimeZone, Utc};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// Slack for a door cycle whose CLOSE_DOOR arrives late or never.
pub const CLOSE_GRACE_SECS: f64 = 600.0;
/// Two OPEN_DOOR events for the same plate this close together are one event.
const DUPLICATE_OPEN_SECS: f64 = 60.0;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Plate {
    pub loaded_at: Option<f64>,
    pub opens: u32,
    pub retries: u32,
    pub open_secs: f64,
    pub presence_secs: f64,
    pub eaten_at: Option<f64>,
    pub discarded_at: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Open {
    pub plate: i64,
    pub since: f64,
    /// Door-open duration from the device event (minutes).
    pub duration: i64,
    pub presence: f64,
}

impl Open {
    fn scheduled_end(&self) -> f64 {
        self.since + self.duration as f64 * 60.0
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Retry {
    pub plate: i64,
    pub at: f64,
    pub duration: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Meals {
    pub plates: [Plate; 3],
    pub open: Option<Open>,
    pub retry: Option<Retry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// No load mark: we don't know what's on it.
    Unknown,
    /// Loaded and not yet eaten.
    Waiting,
    Eaten,
    Discarded,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Unknown => "unknown",
            Status::Waiting => "waiting",
            Status::Eaten => "eaten",
            Status::Discarded => "discarded",
        }
    }
}

/// Something worth logging; `polard` writes these to `meal_log`.
#[derive(Debug, Clone, PartialEq)]
pub struct Decision {
    pub kind: &'static str,
    pub plate: Option<i64>,
    pub detail: String,
}

fn decision(
    kind: &'static str,
    plate: impl Into<Option<i64>>,
    detail: impl Into<String>,
) -> Decision {
    Decision {
        kind,
        plate: plate.into(),
        detail: detail.into(),
    }
}

fn valid(plate: i64) -> bool {
    (1..=3).contains(&plate)
}

/// The next slot, if a door opened at `at` for `duration` minutes (plus the
/// guard) would still be busy when it starts. A slot before `at` counts too:
/// it serves the oldest uneaten plate itself.
fn slot_conflict(cfg: &MealConfig, at: f64, duration: i64, next_slot: Option<f64>) -> Option<f64> {
    let busy_until = at + (duration + cfg.retry_guard_minutes) as f64 * 60.0;
    next_slot.filter(|&slot| slot < busy_until)
}

impl Meals {
    fn plate(&self, p: i64) -> &Plate {
        &self.plates[(p - 1) as usize]
    }
    fn plate_mut(&mut self, p: i64) -> &mut Plate {
        &mut self.plates[(p - 1) as usize]
    }

    fn expired(plate: &Plate, cfg: &MealConfig, now: f64) -> bool {
        plate
            .loaded_at
            .is_some_and(|t| now - t > cfg.max_age_hours as f64 * 3600.0)
            || plate.open_secs >= cfg.max_open_minutes as f64 * 60.0
    }

    pub fn status(&self, p: i64, cfg: &MealConfig, now: f64) -> Status {
        let plate = self.plate(p);
        if plate.loaded_at.is_none() {
            Status::Unknown
        } else if plate.eaten_at.is_some() {
            Status::Eaten
        } else if plate.discarded_at.is_some() || Self::expired(plate, cfg, now) {
            Status::Discarded
        } else {
            Status::Waiting
        }
    }

    /// Oldest plate that is loaded and not yet eaten or expired.
    pub fn oldest_waiting(&self, cfg: &MealConfig, now: f64) -> Option<i64> {
        (1..=3).find(|&p| self.status(p, cfg, now) == Status::Waiting)
    }

    /// Mark plates as freshly filled.
    pub fn loaded(&mut self, plates: &[i64], now: f64) -> Vec<Decision> {
        let mut out = Vec::new();
        for &p in plates.iter().filter(|&&p| valid(p)) {
            *self.plate_mut(p) = Plate {
                loaded_at: Some(now),
                ..Plate::default()
            };
            if self.retry.as_ref().is_some_and(|r| r.plate == p) {
                self.retry = None;
            }
            // A cycle still marked open for a refilled plate is stale.
            if self.open.as_ref().is_some_and(|o| o.plate == p) {
                self.open = None;
            }
            out.push(decision("loaded", p, "plate marked full"));
        }
        out
    }

    /// Persist expiry so it shows up once in the log.
    pub fn expire(&mut self, cfg: &MealConfig, now: f64) -> Vec<Decision> {
        let mut out = Vec::new();
        for p in 1..=3 {
            let plate = self.plate(p);
            if plate.loaded_at.is_some()
                && plate.eaten_at.is_none()
                && plate.discarded_at.is_none()
                && Self::expired(plate, cfg, now)
            {
                let why = if plate.open_secs >= cfg.max_open_minutes as f64 * 60.0 {
                    format!("open {:.0} min in total", plate.open_secs / 60.0)
                } else {
                    format!("older than {} h", cfg.max_age_hours)
                };
                self.plate_mut(p).discarded_at = Some(now);
                if self.retry.as_ref().is_some_and(|r| r.plate == p) {
                    self.retry = None;
                }
                out.push(decision("discarded", p, why));
            }
        }
        out
    }

    /// A schedule slot is due for `scheduled` plate: which plate to open.
    /// Shadow mode returns the scheduled plate and only logs the choice.
    pub fn pick(&mut self, scheduled: i64, cfg: &MealConfig, now: f64) -> (i64, Decision) {
        let Some(best) = self.oldest_waiting(cfg, now) else {
            return (
                scheduled,
                decision(
                    "serve",
                    scheduled,
                    "no tracked uneaten plate; serving the scheduled plate",
                ),
            );
        };
        // The slot serves this plate now; a pending reopen of it is redundant.
        if self.retry.as_ref().is_some_and(|r| r.plate == best) {
            self.retry = None;
        }
        let detail = if best == scheduled {
            format!("plate {best} is the oldest uneaten meal")
        } else {
            format!("oldest uneaten meal is plate {best}, schedule said {scheduled}")
        };
        match cfg.mode {
            Mode::Active => (best, decision("serve", best, detail)),
            _ => (scheduled, decision("would-serve", best, detail)),
        }
    }

    pub fn on_open(
        &mut self,
        plate: i64,
        duration: i64,
        cfg: &MealConfig,
        tz: Tz,
        now: f64,
        next_slot: Option<f64>,
    ) -> Vec<Decision> {
        if !valid(plate) {
            return Vec::new();
        }
        let mut out = Vec::new();
        if let Some(open) = &self.open {
            if open.plate == plate && now - open.since < DUPLICATE_OPEN_SECS {
                return out; // the same OPEN_DOOR reported twice
            }
            // The previous cycle's CLOSE_DOOR never arrived.
            let end = now.min(open.scheduled_end());
            out.extend(self.finish(cfg, tz, end, next_slot, true));
        }
        self.open = Some(Open {
            plate,
            since: now,
            duration,
            presence: 0.0,
        });
        self.plate_mut(plate).opens += 1;
        if self.retry.as_ref().is_some_and(|r| r.plate == plate) {
            self.retry = None;
        }
        out.push(decision(
            "opened",
            plate,
            format!("door open for {duration} min"),
        ));
        out
    }

    /// Credit the part of a visit `[near, leave]` that overlaps the open door.
    pub fn on_presence(&mut self, near: f64, leave: f64) {
        if let Some(open) = self.open.as_mut() {
            open.presence += (leave - near.max(open.since)).max(0.0);
        }
    }

    /// Door closed. `next_slot` is the next scheduled slot after now, if any.
    pub fn on_close(
        &mut self,
        cfg: &MealConfig,
        tz: Tz,
        now: f64,
        next_slot: Option<f64>,
    ) -> Vec<Decision> {
        self.finish(cfg, tz, now, next_slot, false)
    }

    /// Close a cycle whose CLOSE_DOOR never came, at its scheduled end.
    pub fn close_stale(
        &mut self,
        cfg: &MealConfig,
        tz: Tz,
        now: f64,
        next_slot: Option<f64>,
    ) -> Vec<Decision> {
        match &self.open {
            Some(open) if now > open.scheduled_end() + CLOSE_GRACE_SECS => {
                let end = open.scheduled_end();
                self.finish(cfg, tz, end, next_slot, true)
            }
            _ => Vec::new(),
        }
    }

    fn finish(
        &mut self,
        cfg: &MealConfig,
        tz: Tz,
        end: f64,
        next_slot: Option<f64>,
        missed: bool,
    ) -> Vec<Decision> {
        let Some(open) = self.open.take() else {
            return Vec::new();
        };
        let p = open.plate;
        let max_secs = open.duration as f64 * 60.0 + CLOSE_GRACE_SECS;
        {
            let plate = self.plate_mut(p);
            plate.open_secs += (end - open.since).clamp(0.0, max_secs);
            plate.presence_secs += open.presence;
        }
        let plate = self.plate(p).clone();
        let mut out = vec![decision(
            "closed",
            p,
            format!(
                "{:.0} s presence this time, {:.0} s in total{}",
                open.presence,
                plate.presence_secs,
                if missed { " (close event missed)" } else { "" }
            ),
        )];
        let tracked =
            plate.loaded_at.is_some() && plate.eaten_at.is_none() && plate.discarded_at.is_none();
        if !tracked {
            return out;
        }
        // Eaten wins over expiry: the cycle that hits max_open can still be the meal.
        if plate.presence_secs >= cfg.eaten_seconds {
            self.plate_mut(p).eaten_at = Some(end);
            out.push(decision(
                "eaten",
                p,
                format!("{:.0} s presence", plate.presence_secs),
            ));
            return out;
        }
        if self.status(p, cfg, end) != Status::Waiting {
            return out; // expired; expire() logs the discard
        }
        if plate.retries >= cfg.max_retries {
            out.push(decision(
                "untouched",
                p,
                format!("no reopen left ({} used)", plate.retries),
            ));
            return out;
        }
        if let Some(pending) = self.retry.as_ref().filter(|r| r.plate < p) {
            let why = format!("reopen of older plate {} already pending", pending.plate);
            out.push(decision("untouched", p, why));
            return out;
        }
        let at = end + cfg.retry_after_minutes as f64 * 60.0;
        match slot_conflict(cfg, at, open.duration, next_slot) {
            Some(slot) => out.push(decision(
                "untouched",
                p,
                format!("next slot at {} serves it; no reopen", hhmm(slot, tz)),
            )),
            None => {
                self.retry = Some(Retry {
                    plate: p,
                    at,
                    duration: open.duration,
                });
                out.push(decision(
                    "untouched",
                    p,
                    format!("reopen planned at {}", hhmm(at, tz)),
                ));
            }
        }
        out
    }

    /// The pending reopen, if it is due now and still makes sense. A reopen
    /// waits while another door is open and is dropped if the next slot is
    /// too close (e.g. after polard was down past its time).
    pub fn due_retry(
        &mut self,
        cfg: &MealConfig,
        tz: Tz,
        now: f64,
        next_slot: Option<f64>,
    ) -> (Option<Retry>, Option<Decision>) {
        let Some(retry) = self.retry.clone() else {
            return (None, None);
        };
        if retry.at > now || self.open.is_some() {
            return (None, None);
        }
        if self.status(retry.plate, cfg, now) != Status::Waiting {
            self.retry = None;
            return (None, None);
        }
        if let Some(slot) = slot_conflict(cfg, now, retry.duration, next_slot) {
            self.retry = None;
            let why = format!("next slot at {} is too close", hhmm(slot, tz));
            return (None, Some(decision("reopen-skipped", retry.plate, why)));
        }
        (Some(retry), None)
    }

    /// The reopen was sent (active) or would have been (shadow).
    pub fn retry_sent(&mut self, cfg: &MealConfig) -> Option<Decision> {
        let retry = self.retry.take()?;
        let plate = self.plate_mut(retry.plate);
        plate.retries += 1;
        let kind = if cfg.mode == Mode::Active {
            "reopen"
        } else {
            "would-reopen"
        };
        Some(decision(
            kind,
            retry.plate,
            format!("reopen {} for {} min", plate.retries, retry.duration),
        ))
    }

    pub fn summary(&self, cfg: &MealConfig, now: f64) -> Value {
        let mode = match cfg.mode {
            Mode::Off => "off",
            Mode::Shadow => "shadow",
            Mode::Active => "active",
        };
        let plates: Vec<Value> = (1..=3)
            .map(|p| {
                let pl = self.plate(p);
                json!({
                    "plate": p,
                    "status": self.status(p, cfg, now).as_str(),
                    "loaded_at": pl.loaded_at.map(|t| t as i64),
                    "opens": pl.opens,
                    "retries": pl.retries,
                    "open_minutes": (pl.open_secs / 60.0).round() as i64,
                    "presence_seconds": pl.presence_secs.round() as i64,
                })
            })
            .collect();
        json!({
            "mode": mode,
            "plates": plates,
            "open": self.open.as_ref().map(|o| json!({"plate": o.plate, "since": o.since as i64, "presence_seconds": o.presence.round() as i64})),
            "retry": self.retry.as_ref().map(|r| json!({"plate": r.plate, "at": r.at as i64})),
            "next_up": self.oldest_waiting(cfg, now),
        })
    }
}

fn hhmm(ts: f64, tz: Tz) -> String {
    chrono::DateTime::<Utc>::from_timestamp(ts as i64, 0)
        .map(|t| t.with_timezone(&tz).format("%H:%M").to_string())
        .unwrap_or_default()
}

/// Next enabled slot strictly after `after` (epoch seconds) across all entries.
pub fn next_slot(entries: &[Value], tz: Tz, after: f64) -> Option<f64> {
    let start = chrono::DateTime::<Utc>::from_timestamp(after as i64, 0)?.with_timezone(&tz);
    let mut best: Option<f64> = None;
    for entry in entries {
        let Ok(e) = polar_cloud::normalize_entry(entry) else {
            continue;
        };
        if e["enabled"] == json!(false) {
            continue;
        }
        let clock = e["time"].as_str().unwrap_or("00:00");
        let (h, m): (u32, u32) = (clock[..2].parse().ok()?, clock[3..].parse().ok()?);
        let days = e["days"].as_array().cloned().unwrap_or_default();
        for offset in 0..=7 {
            let date = start.date_naive() + chrono::Days::new(offset);
            if !days.contains(&json!(date.weekday().num_days_from_monday())) {
                continue;
            }
            let Some(local) = date.and_hms_opt(h, m, 0) else {
                continue;
            };
            let Some(t) = tz.from_local_datetime(&local).earliest() else {
                continue;
            };
            let ts = t.timestamp() as f64;
            if ts > after {
                best = Some(best.map_or(ts, |b: f64| b.min(ts)));
                break;
            }
        }
    }
    best
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(mode: Mode) -> MealConfig {
        MealConfig {
            mode,
            ..MealConfig::default()
        }
    }
    const TZ: Tz = chrono_tz::Europe::Berlin;
    const H: f64 = 3600.0;
    const M: f64 = 60.0;

    /// One full door cycle of `minutes` with `presence` seconds inside it.
    fn cycle(
        m: &mut Meals,
        c: &MealConfig,
        plate: i64,
        at: f64,
        presence: f64,
        next: Option<f64>,
    ) -> Vec<Decision> {
        m.on_open(plate, 60, c, TZ, at, next);
        m.on_presence(at + 10.0, at + 10.0 + presence);
        m.on_close(c, TZ, at + H, next)
    }

    #[test]
    fn unloaded_plates_serve_schedule_and_never_retry() {
        let c = cfg(Mode::Active);
        let mut m = Meals::default();
        let (p, d) = m.pick(2, &c, 0.0);
        assert_eq!((p, d.kind), (2, "serve"));
        let out = cycle(&mut m, &c, 2, 0.0, 0.0, None);
        assert_eq!(out.len(), 1, "only the close record: {out:?}");
        assert!(m.retry.is_none());
    }

    #[test]
    fn oldest_uneaten_plate_is_served_first() {
        let c = cfg(Mode::Active);
        let mut m = Meals::default();
        m.loaded(&[1, 2, 3], 0.0);
        assert_eq!(m.pick(1, &c, 1.0).0, 1);
        cycle(&mut m, &c, 1, 1.0, 3.0, Some(5.0 * H)); // a sniff; next slot far enough away
        assert_eq!(m.retry.as_ref().unwrap().plate, 1);
        // Next slot (schedule says plate 2) still serves plate 1.
        let (p, d) = m.pick(2, &c, 5.0 * H);
        assert_eq!(p, 1, "{d:?}");
        assert!(m.retry.is_none(), "slot replaces the pending reopen");
        let out = cycle(&mut m, &c, 1, 5.0 * H, 120.0, None);
        assert!(out.iter().any(|d| d.kind == "eaten" && d.plate == Some(1)));
        assert_eq!(m.status(1, &c, 7.0 * H), Status::Eaten);
        assert_eq!(
            m.pick(3, &c, 7.0 * H).0,
            2,
            "plate 2 is next even though the schedule says 3"
        );
    }

    #[test]
    fn shadow_feeds_schedule_but_logs_choice() {
        let c = cfg(Mode::Shadow);
        let mut m = Meals::default();
        m.loaded(&[1, 2, 3], 0.0);
        let (p, d) = m.pick(3, &c, 1.0);
        assert_eq!(p, 3);
        assert_eq!((d.kind, d.plate), ("would-serve", Some(1)));
    }

    #[test]
    fn presence_accumulates_across_openings() {
        let c = cfg(Mode::Active);
        let mut m = Meals::default();
        m.loaded(&[1], 0.0);
        cycle(&mut m, &c, 1, 0.0, 30.0, None);
        assert_eq!(m.status(1, &c, H), Status::Waiting);
        cycle(&mut m, &c, 1, 3.0 * H, 20.0, None);
        assert_eq!(m.status(1, &c, 4.0 * H), Status::Eaten, "30 + 20 >= 45");
    }

    #[test]
    fn presence_counts_only_overlap_with_open_door() {
        let c = cfg(Mode::Active);
        let mut m = Meals::default();
        m.loaded(&[1], 0.0);
        m.on_presence(0.0, 50.0); // door not open yet: ignored
        m.on_open(1, 60, &c, TZ, 100.0, None);
        m.on_presence(80.0, 130.0); // started before the door opened: 30 s count
        assert_eq!(m.open.as_ref().unwrap().presence, 30.0);
        // A visit still going at CLOSE_DOOR is credited up to the close.
        m.on_presence(H + 70.0, H + 100.0);
        m.on_close(&c, TZ, H + 100.0, None);
        assert_eq!(m.plates[0].presence_secs, 60.0);
        assert_eq!(m.status(1, &c, H + 100.0), Status::Eaten);
    }

    #[test]
    fn reopen_respects_next_slot_guard_and_limit() {
        let c = cfg(Mode::Active); // retry 90 min, guard 30 min, 2 retries
        let mut m = Meals::default();
        m.loaded(&[1], 0.0);
        // Door closes at 1 h. A reopen at 2.5 h would be open until 3.5 h, +30 min guard = 4 h.
        let out = cycle(&mut m, &c, 1, 0.0, 0.0, Some(3.9 * H));
        assert!(m.retry.is_none(), "{out:?}");
        assert!(out.iter().any(|d| d.detail.contains("next slot")));

        let mut m = Meals::default();
        m.loaded(&[1], 0.0);
        for round in 0..3 {
            let t = round as f64 * 3.0 * H;
            cycle(&mut m, &c, 1, t, 0.0, None);
            if round < 2 {
                let r = m.retry.clone().expect("reopen planned");
                assert_eq!(r.at, t + H + 90.0 * M);
                assert!(m.due_retry(&c, TZ, r.at - 1.0, None).0.is_none());
                assert_eq!(m.due_retry(&c, TZ, r.at, None).0.unwrap().plate, 1);
                assert_eq!(m.retry_sent(&c).unwrap().kind, "reopen");
            } else {
                assert!(m.retry.is_none(), "max_retries reached");
            }
        }
        assert_eq!(m.plates[0].retries, 2);
        assert_eq!(m.plates[0].opens, 3);
        assert!(m.retry_sent(&c).is_none(), "no retry pending: no panic");
    }

    #[test]
    fn late_reopen_skipped_when_next_slot_is_close() {
        let c = cfg(Mode::Active);
        let mut m = Meals::default();
        m.loaded(&[1], 0.0);
        cycle(&mut m, &c, 1, 0.0, 0.0, None);
        let at = m.retry.as_ref().unwrap().at;
        // polard was down; it comes back 20 min before the next slot.
        let now = at + 3.0 * H;
        let (r, d) = m.due_retry(&c, TZ, now, Some(now + 20.0 * M));
        assert!(r.is_none());
        assert_eq!(d.unwrap().kind, "reopen-skipped");
        assert!(m.retry.is_none());
    }

    #[test]
    fn reopen_waits_while_another_door_is_open() {
        let c = cfg(Mode::Active);
        let mut m = Meals::default();
        m.loaded(&[1, 2], 0.0);
        cycle(&mut m, &c, 1, 0.0, 0.0, None);
        let at = m.retry.as_ref().unwrap().at;
        m.on_open(2, 10, &c, TZ, at - 60.0, None); // manual feed of plate 2
        assert_eq!(m.due_retry(&c, TZ, at, None), (None, None));
        assert!(m.retry.is_some(), "postponed, not dropped");
        m.on_close(&c, TZ, at + 600.0, None);
        assert_eq!(m.due_retry(&c, TZ, at + 601.0, None).0.unwrap().plate, 1);
    }

    #[test]
    fn missed_close_is_recovered() {
        let c = cfg(Mode::Active);
        let mut m = Meals::default();
        m.loaded(&[1, 2], 0.0);
        m.on_open(1, 60, &c, TZ, 0.0, None);
        // Same OPEN_DOOR reported again: ignored.
        assert!(m.on_open(1, 60, &c, TZ, 5.0, None).is_empty());
        assert_eq!(m.plates[0].opens, 1);
        // CLOSE_DOOR lost; next day's OPEN for the same plate finishes the old cycle.
        let out = m.on_open(1, 60, &c, TZ, 24.0 * H - 1.0, None);
        assert!(
            out.iter().any(|d| d.detail.contains("close event missed")),
            "{out:?}"
        );
        assert_eq!(
            m.plates[0].open_secs,
            60.0 * M,
            "clamped to the door duration"
        );
        assert_eq!(m.plates[0].opens, 2);
        // An OPEN for another plate finishes the current cycle too.
        m.on_presence(24.0 * H, 24.0 * H + 10.0);
        m.on_open(2, 60, &c, TZ, 24.0 * H + 100.0, None);
        assert_eq!(m.plates[0].presence_secs, 10.0, "presence kept");
        assert_eq!(m.open.as_ref().unwrap().plate, 2);
    }

    #[test]
    fn stale_open_closes_after_grace() {
        let c = cfg(Mode::Active);
        let mut m = Meals::default();
        m.loaded(&[1], 0.0);
        m.on_open(1, 60, &c, TZ, 0.0, None);
        assert!(m.close_stale(&c, TZ, H + CLOSE_GRACE_SECS, None).is_empty());
        let out = m.close_stale(&c, TZ, H + CLOSE_GRACE_SECS + 1.0, None);
        assert!(out.iter().any(|d| d.kind == "closed"));
        assert!(m.open.is_none());
        assert_eq!(m.plates[0].open_secs, H);
        assert_eq!(
            m.retry.as_ref().unwrap().at,
            H + 90.0 * M,
            "retry counted from the scheduled end"
        );
        // A very late CLOSE is clamped as well.
        m.on_open(1, 60, &c, TZ, 10.0 * H, None);
        m.on_close(&c, TZ, 20.0 * H, None);
        assert_eq!(m.plates[0].open_secs, 2.0 * H + CLOSE_GRACE_SECS);
    }

    #[test]
    fn loaded_clears_stale_open_of_that_plate() {
        let c = cfg(Mode::Active);
        let mut m = Meals::default();
        m.on_open(2, 60, &c, TZ, 0.0, None);
        m.loaded(&[1], 10.0);
        assert!(m.open.is_some(), "other plate untouched");
        m.loaded(&[2], 20.0);
        assert!(m.open.is_none());
    }

    #[test]
    fn eaten_on_the_cycle_that_reaches_max_open() {
        let c = cfg(Mode::Active); // max_open 240 min
        let mut m = Meals::default();
        m.loaded(&[1], 0.0);
        m.plates[0].open_secs = 180.0 * M;
        let out = cycle(&mut m, &c, 1, 0.0, 120.0, None);
        assert!(out.iter().any(|d| d.kind == "eaten"), "{out:?}");
        assert_eq!(m.status(1, &c, H), Status::Eaten);
        assert!(m.expire(&c, H).is_empty());
    }

    #[test]
    fn plates_expire_by_age_and_open_time() {
        let c = cfg(Mode::Active);
        let mut m = Meals::default();
        m.loaded(&[1, 2], 0.0);
        m.plates[1].open_secs = 240.0 * M;
        let out = m.expire(&c, H);
        assert_eq!(out.len(), 1);
        assert_eq!(m.status(2, &c, H), Status::Discarded);
        assert_eq!(m.status(1, &c, 24.0 * H), Status::Waiting);
        assert_eq!(m.status(1, &c, 24.0 * H + 1.0), Status::Discarded);
        assert_eq!(m.expire(&c, 25.0 * H).len(), 1);
        assert!(m.expire(&c, 26.0 * H).is_empty(), "logged once");
        // Nothing left: fall back to the scheduled plate, never withhold food.
        let (p, d) = m.pick(3, &c, 26.0 * H);
        assert_eq!((p, d.kind), (3, "serve"));
    }

    #[test]
    fn due_retry_dropped_when_plate_no_longer_waiting() {
        let c = cfg(Mode::Active);
        let mut m = Meals::default();
        m.loaded(&[1], 0.0);
        cycle(&mut m, &c, 1, 0.0, 0.0, None);
        let at = m.retry.as_ref().unwrap().at;
        m.loaded(&[1], H + 1.0); // refilled: reopen is moot
        assert!(m.retry.is_none());
        cycle(&mut m, &c, 1, 2.0 * H, 0.0, None);
        m.plates[0].eaten_at = Some(3.0 * H);
        assert_eq!(m.due_retry(&c, TZ, at + 10.0 * H, None), (None, None));
        assert!(m.retry.is_none());
    }

    #[test]
    fn serde_roundtrip() {
        let c = cfg(Mode::Active);
        let mut m = Meals::default();
        m.loaded(&[1, 2, 3], 5.0);
        m.on_open(2, 60, &c, TZ, 6.0, None);
        let text = serde_json::to_string(&m).unwrap();
        assert_eq!(serde_json::from_str::<Meals>(&text).unwrap(), m);
    }

    #[test]
    fn next_slot_finds_soonest_enabled_entry() {
        let entries = vec![
            json!({"time":"15:00","plate":1}),
            json!({"time":"19:00","plate":2}),
            json!({"time":"21:00","plate":3,"enabled":false}),
        ];
        let at = |s: &str| chrono::DateTime::parse_from_rfc3339(s).unwrap().timestamp() as f64;
        assert_eq!(
            next_slot(&entries, TZ, at("2026-12-08T15:00:00+01:00")),
            Some(at("2026-12-08T19:00:00+01:00"))
        );
        assert_eq!(
            next_slot(&entries, TZ, at("2026-12-08T20:00:00+01:00")),
            Some(at("2026-12-09T15:00:00+01:00"))
        );
        assert_eq!(next_slot(&[], TZ, 0.0), None);
    }
}
