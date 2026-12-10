//! One feeder: the upstream `polar-local-cloud` loop (unchanged behaviour via
//! `polar_cloud::Cloud`) plus presence logging and the meal queue.

use crate::config::{Config, Feeder, Mode};
use crate::meals::{self, Decision, Meals};
use crate::store::{Presence, Store};
use anyhow::Result;
use chrono::Utc;
use chrono_tz::Tz;
use polar_cloud::{feed_payload, read_entries, Cloud};
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use serde_json::{json, Value};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

pub struct Shared {
    pub cfg: Config,
    pub tz: Tz,
    pub store: Mutex<Store>,
}

/// Meal state of one feeder plus what's needed to log, persist and publish it.
struct Queue {
    shared: Arc<Shared>,
    serial: String,
    meals: Mutex<Meals>,
    /// Retained `polar/meals` needs republishing.
    dirty: AtomicBool,
}

fn epoch() -> f64 {
    Utc::now().timestamp_millis() as f64 / 1000.0
}

impl Queue {
    fn mode_str(&self) -> &'static str {
        match self.shared.cfg.meals.mode {
            Mode::Off => "off",
            Mode::Shadow => "shadow",
            Mode::Active => "active",
        }
    }

    fn tracking(&self) -> bool {
        self.shared.cfg.meals.mode != Mode::Off
    }

    fn record(&self, decisions: &[Decision]) {
        if decisions.is_empty() {
            return;
        }
        let ts = epoch();
        let store = self.shared.store.lock().unwrap();
        for d in decisions {
            eprintln!(
                "{} meals[{}] {} plate={:?} {}",
                self.serial,
                self.mode_str(),
                d.kind,
                d.plate,
                d.detail
            );
            if let Err(err) = store.log(
                &self.serial,
                ts,
                self.mode_str(),
                d.kind,
                d.plate,
                &d.detail,
            ) {
                eprintln!("{} meal_log write failed: {err}", self.serial);
            }
        }
    }

    fn save(&self, meals: &Meals) {
        let text = serde_json::to_string(meals).unwrap_or_default();
        let store = self.shared.store.lock().unwrap();
        if let Err(err) = store.save_meals(&self.serial, epoch(), &text) {
            eprintln!("{} meal_state write failed: {err}", self.serial);
        }
    }

    /// The only way meal state changes: mutate, then log, persist and mark
    /// `polar/meals` for republishing.
    fn update<F: FnOnce(&mut Meals) -> Vec<Decision>>(&self, f: F) {
        let (decisions, snapshot) = {
            let mut meals = self.meals.lock().unwrap();
            let before = meals.clone();
            let decisions = f(&mut meals);
            let changed = *meals != before;
            (decisions, changed.then(|| meals.clone()))
        };
        self.record(&decisions);
        if let Some(meals) = &snapshot {
            self.save(meals);
        }
        if snapshot.is_some() || !decisions.is_empty() {
            self.dirty.store(true, Ordering::Relaxed);
        }
    }

    fn summary(&self) -> Value {
        let meals = self.meals.lock().unwrap();
        meals.summary(&self.shared.cfg.meals, epoch())
    }
}

pub async fn run(shared: Arc<Shared>, feeder: Feeder) -> Result<()> {
    let tz = shared.tz;
    let mcfg = shared.cfg.meals.clone();
    let serial = feeder.serial.clone();
    let base = format!("dl/PLAF109/{serial}/device");
    let service = format!("{base}/service/sub");

    let initial = {
        let store = shared.store.lock().unwrap();
        match store.load_meals(&serial)? {
            Some(text) => serde_json::from_str(&text).unwrap_or_else(|err| {
                eprintln!("{serial}: discarding unreadable meal state: {err}");
                Meals::default()
            }),
            None => Meals::default(),
        }
    };
    let queue = Arc::new(Queue {
        shared: shared.clone(),
        serial: serial.clone(),
        meals: Mutex::new(initial),
        dirty: AtomicBool::new(true),
    });

    let mut cloud = Cloud::new(&serial, tz, feeder.local_host.clone(), feeder.local_port);
    cloud.schedule_file = feeder.schedule.clone();
    if queue.tracking() {
        // Pure: may run on every tick until the publish is accepted.
        let (q, c) = (queue.clone(), mcfg.clone());
        cloud.pick_plate = Some(Box::new(move |entry, now| {
            let scheduled = entry["plate"].as_i64().unwrap_or(1);
            let ts = now.timestamp_millis() as f64 / 1000.0;
            let mut meals = q.meals.lock().unwrap().clone();
            meals.expire(&c, ts);
            meals.pick(scheduled, &c, ts).0
        }));
        // Commit once the slot's feed was accepted.
        let (q, c) = (queue.clone(), mcfg.clone());
        cloud.on_fired = Some(Box::new(move |entry, _plate, now| {
            let scheduled = entry["plate"].as_i64().unwrap_or(1);
            let ts = now.timestamp_millis() as f64 / 1000.0;
            q.update(|m| {
                let mut out = m.expire(&c, ts);
                out.push(m.pick(scheduled, &c, ts).1);
                out
            });
        }));
    }

    let mut options = MqttOptions::new(
        format!("polard-{}", feeder.name),
        feeder.broker.clone(),
        feeder.port,
    );
    options.set_keep_alive(Duration::from_secs(60));
    let (client, mut events) = AsyncClient::new(options, 32);
    let mut send = |topic: &str, payload: Value, retain: bool| {
        client
            .try_publish(topic, QoS::AtLeastOnce, retain, payload.to_string())
            .is_ok()
    };

    let mut presence = Presence::default();
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut next_schedule = Instant::now();
    let mut reconnect_at = tokio::time::Instant::now();
    let mut delay = 2;

    loop {
        tokio::select! {
            event = async { tokio::time::sleep_until(reconnect_at).await; events.poll().await } => {
                match event {
                    Ok(Event::Incoming(Packet::ConnAck(_))) => {
                        cloud.on_connect(Instant::now());
                        delay = 2;
                        for topic in cloud.subscriptions() { client.try_subscribe(topic, QoS::AtLeastOnce)?; }
                        cloud.publish_schedule(&mut send);
                        queue.dirty.store(true, Ordering::Relaxed);
                        eprintln!("{serial}: broker {}:{} connected", feeder.broker, feeder.port);
                    }
                    Ok(Event::Incoming(Packet::Publish(msg))) => {
                        let ts = epoch();
                        let topic = msg.topic.as_str();
                        if topic == "polar/cmd/loaded" {
                            if msg.retain {
                                // ignore stale retained commands
                            } else if queue.tracking() {
                                let data: Value = serde_json::from_slice(&msg.payload).unwrap_or(json!({}));
                                let plates: Vec<i64> = data.get("plates").and_then(Value::as_array)
                                    .map(|a| a.iter().filter_map(Value::as_i64).collect())
                                    .unwrap_or_else(|| vec![1, 2, 3]);
                                queue.update(|m| m.loaded(&plates, ts));
                            } else {
                                eprintln!("{serial}: loaded ignored, meals mode is off");
                            }
                            queue.dirty.store(true, Ordering::Relaxed);
                        } else if topic == "polar/cmd/meals" {
                            queue.dirty.store(true, Ordering::Relaxed);
                        } else {
                            if !msg.retain && (topic == format!("{base}/event/post") || topic == format!("{base}/service/post")) {
                                if let Ok(payload) = serde_json::from_slice::<Value>(&msg.payload) {
                                    observe(&queue, &cloud, &mut presence, topic, &payload, ts);
                                }
                            }
                            if let Err(err) = cloud.message(topic, &msg.payload, msg.retain, Utc::now(), Instant::now(), &mut send) {
                                eprintln!("{serial}: invalid message on {topic}: {err}");
                            }
                        }
                    }
                    Err(err) => {
                        cloud.connected = false;
                        eprintln!("{serial}: broker disconnected: {err}");
                        reconnect_at = tokio::time::Instant::now() + Duration::from_secs(delay);
                        delay = (delay * 2).min(30);
                    }
                    _ => {}
                }
            }
            _ = tick.tick() => {
                let now = Utc::now();
                let mono = Instant::now();
                cloud.timers(now, mono, &mut send);
                if mono >= next_schedule {
                    next_schedule = mono + Duration::from_secs(20);
                    match read_entries(&cloud.schedule_file) {
                        Ok(entries) => {
                            if let Err(err) = cloud.schedule(&Value::Array(entries.clone()), now, &mut send) {
                                eprintln!("{serial}: scheduler error: {err}");
                            }
                            if queue.tracking() {
                                meal_tick(&queue, &entries, cloud.connected, &mut |plate, duration| {
                                    match feed_payload(&json!(plate), &json!(duration), tz, now) {
                                        Ok(payload) => send(&service, payload, false),
                                        Err(err) => { eprintln!("{serial}: reopen payload: {err}"); false }
                                    }
                                });
                            }
                        }
                        Err(err) => eprintln!("{serial}: cannot read schedule: {err}"),
                    }
                }
            }
        }
        // Republish right away so polarctl sees the effect of its command.
        if queue.dirty.load(Ordering::Relaxed)
            && cloud.connected
            && send("polar/meals", queue.summary(), true)
        {
            queue.dirty.store(false, Ordering::Relaxed);
        }
    }
}

/// Periodic meal work: close cycles whose CLOSE_DOOR never came, expire old
/// plates, and send a due reopen (active) or log it (shadow).
fn meal_tick(
    queue: &Queue,
    entries: &[Value],
    connected: bool,
    feed: &mut dyn FnMut(i64, i64) -> bool,
) {
    let mcfg = &queue.shared.cfg.meals;
    let tz = queue.shared.tz;
    let ts = epoch();
    let next = meals::next_slot(entries, tz, ts);
    queue.update(|m| {
        let mut out = m.close_stale(mcfg, tz, ts, next);
        out.extend(m.expire(mcfg, ts));
        out
    });
    let mut due = None;
    queue.update(|m| {
        let (retry, skipped) = m.due_retry(mcfg, tz, ts, next);
        due = retry;
        skipped.into_iter().collect()
    });
    let Some(retry) = due else { return };
    let sent = match mcfg.mode {
        Mode::Active => connected && feed(retry.plate, retry.duration),
        _ => true, // shadow: record what would have happened
    };
    if sent {
        queue.update(|m| m.retry_sent(mcfg).into_iter().collect());
    }
}

/// Log a device post and feed it to presence + meal tracking.
fn observe(
    queue: &Queue,
    cloud: &Cloud,
    presence: &mut Presence,
    topic: &str,
    payload: &Value,
    ts: f64,
) {
    let serial = &queue.serial;
    let tz = queue.shared.tz;
    let mcfg = &queue.shared.cfg.meals;
    {
        let store = queue.shared.store.lock().unwrap();
        if let Err(err) = store.raw(serial, ts, topic, payload) {
            eprintln!("{serial}: raw write failed: {err}");
        }
    }
    if let Some((near, source)) = presence.handle(payload, ts) {
        let secs = {
            let store = queue.shared.store.lock().unwrap();
            store.visit(serial, near, ts, source).unwrap_or(ts - near)
        };
        eprintln!("{serial}: visit {secs:.1}s ({source})");
        if queue.tracking() {
            queue.update(|m| {
                m.on_presence(near, ts);
                Vec::new()
            });
        }
    }
    if payload.get("cmd").and_then(Value::as_str) != Some("WET_GRAIN_OUTPUT_EVENT") {
        return;
    }
    {
        let store = queue.shared.store.lock().unwrap();
        if let Err(err) = store.feed(serial, ts, payload) {
            eprintln!("{serial}: feed write failed: {err}");
        }
    }
    let step = payload
        .get("execStep")
        .and_then(Value::as_str)
        .unwrap_or("");
    let plate = payload.get("plate").and_then(Value::as_i64).unwrap_or(0);
    eprintln!("{serial}: feed {step} plate={plate}");
    if !queue.tracking() || !matches!(step, "OPEN_DOOR" | "CLOSE_DOOR" | "GRAIN_END") {
        return;
    }
    let entries = read_entries(&cloud.schedule_file).unwrap_or_default();
    let next = meals::next_slot(&entries, tz, ts);
    if step == "OPEN_DOOR" {
        let duration = payload
            .get("feedingDuration")
            .and_then(Value::as_i64)
            .unwrap_or(60);
        queue.update(|m| m.on_open(plate, duration, mcfg, tz, ts, next));
    } else {
        // A cat still at the bowl when the door closes counts up to the close.
        let ongoing = presence.near();
        queue.update(|m| {
            if let Some(near) = ongoing {
                m.on_presence(near, ts);
            }
            m.on_close(mcfg, tz, ts, next)
        });
    }
}
