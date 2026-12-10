//! `polarctl`: control and inspect the feeders run by `polard`.
//!
//! Commands go over each feeder's MQTT broker (`polar/cmd/*`); state comes from
//! the daemon's retained topics (`polar/status`, `polar/schedule`,
//! `polar/meals`) and, for `log`, from the SQLite database (read-only).

use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, TimeZone, Utc};
use chrono_tz::Tz;
use clap::{Parser, Subcommand};
use polard::{
    config::{self, Config, Feeder},
    store::Store,
};
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use serde_json::{json, Value};
use std::{collections::HashMap, path::PathBuf, time::Duration};

#[derive(Parser)]
#[command(about = "Control the Polar feeders run by polard")]
struct Cli {
    /// Config file (default: $POLAR_CONFIG or /etc/polar/polard.toml).
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    /// Only this feeder (name or serial suffix); default: all.
    #[arg(long, short, global = true)]
    feeder: Option<String>,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Online state, schedule and meal queue per feeder.
    Status,
    /// Show or change the feeding schedule.
    Schedule {
        #[command(subcommand)]
        action: Option<SchedCmd>,
    },
    /// Open a plate now.
    Feed {
        #[arg(long, short, default_value_t = 1)]
        plate: i64,
        /// Door-open duration (as stored in the schedule, default 60).
        #[arg(long, short, default_value_t = 60)]
        duration: i64,
    },
    /// Mark plates as freshly filled (resets the meal queue).
    Loaded {
        /// Plates to mark, e.g. 1,2,3 (default all).
        #[arg(long, value_delimiter = ',', default_values_t = [1, 2, 3])]
        plates: Vec<i64>,
    },
    /// Door cycles with presence, and meal-queue decisions.
    Log {
        /// How many days back (1 = since midnight).
        #[arg(long, default_value_t = 1)]
        days: i64,
    },
}

#[derive(Subcommand)]
enum SchedCmd {
    /// List entries (default).
    List,
    /// Replace the schedule: times get plates 1, 2, 3 in order.
    Set {
        /// HH:MM times, e.g. 15:00 19:00 21:00
        #[arg(required = true)]
        times: Vec<String>,
        #[arg(long, short, default_value_t = 60)]
        duration: i64,
    },
    /// Add one entry.
    Add {
        time: String,
        #[arg(long, short)]
        plate: i64,
        #[arg(long, short, default_value_t = 60)]
        duration: i64,
        /// Weekdays, Monday=0 (default every day).
        #[arg(long, value_delimiter = ',')]
        days: Option<Vec<u8>>,
    },
    /// Remove an entry by index (1-based) or id.
    Remove { entry: String },
    /// Enable an entry by index or id.
    Enable { entry: String },
    /// Disable an entry by index or id.
    Disable { entry: String },
}

fn selector(entry: &str) -> Value {
    match entry.parse::<u64>() {
        Ok(i) => json!({"index": i}),
        Err(_) => json!({"id": entry}),
    }
}

/// Validate exactly like polard will, so bad input never reaches the feeder.
fn entry(time: &str, plate: i64, duration: i64, days: Option<&[u8]>) -> Result<Value> {
    let mut raw = json!({"time": time, "plate": plate, "duration": duration});
    if let Some(days) = days {
        raw["days"] = json!(days);
    }
    polar_cloud::normalize_entry(&raw).with_context(|| format!("entry {time} plate {plate}"))
}

/// Publish `cmds` (QoS 1), then read the retained `want` topics.
async fn session(
    f: &Feeder,
    cmds: &[(&str, Value)],
    want: &[&str],
) -> Result<HashMap<String, Value>> {
    let id = format!("polarctl-{}-{}", std::process::id(), f.name);
    let mut opts = MqttOptions::new(id, f.broker.clone(), f.port);
    opts.set_keep_alive(Duration::from_secs(30));
    let (client, mut events) = AsyncClient::new(opts, 64);
    for (topic, payload) in cmds {
        client
            .publish(*topic, QoS::AtLeastOnce, false, payload.to_string())
            .await?;
    }
    let mut pending_acks = cmds.len();
    let mut subscribed = false;
    let mut out = HashMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    loop {
        if pending_acks == 0 && !subscribed {
            if !cmds.is_empty() {
                // Let polard apply the commands before reading its retained state.
                tokio::time::sleep(Duration::from_millis(800)).await;
            }
            for topic in want {
                client.subscribe(*topic, QoS::AtLeastOnce).await?;
            }
            subscribed = true;
            if want.is_empty() {
                break;
            }
        }
        let event = match tokio::time::timeout_at(deadline, events.poll()).await {
            Err(_) => break,
            Ok(Err(err)) => bail!("{} ({}:{}): {err}", f.name, f.broker, f.port),
            Ok(Ok(event)) => event,
        };
        match event {
            Event::Incoming(Packet::PubAck(_)) => pending_acks = pending_acks.saturating_sub(1),
            Event::Incoming(Packet::Publish(msg)) => {
                if let Ok(v) = serde_json::from_slice::<Value>(&msg.payload) {
                    out.insert(msg.topic.clone(), v);
                }
                if subscribed && want.iter().all(|t| out.contains_key(*t)) {
                    break;
                }
            }
            _ => {}
        }
    }
    ensure!(
        pending_acks == 0,
        "{}: broker did not acknowledge the command",
        f.name
    );
    // Drive the event loop until DISCONNECT is on the wire.
    if client.disconnect().await.is_ok() {
        let _ = tokio::time::timeout(Duration::from_millis(500), async {
            while let Ok(event) = events.poll().await {
                if matches!(event, Event::Outgoing(rumqttc::Outgoing::Disconnect)) {
                    break;
                }
            }
        })
        .await;
    }
    Ok(out)
}

fn local(ts_ms: i64, tz: Tz) -> String {
    tz.timestamp_millis_opt(ts_ms)
        .single()
        .map(|t| t.format("%H:%M").to_string())
        .unwrap_or_else(|| "?".into())
}

fn ago(ts_ms: i64) -> String {
    let secs = (Utc::now().timestamp_millis() - ts_ms) / 1000;
    match secs {
        s if s < 120 => format!("{s}s ago"),
        s if s < 7200 => format!("{}m ago", s / 60),
        s => format!("{}h ago", s / 3600),
    }
}

fn fmt_schedule(sched: Option<&Value>) -> String {
    let Some(entries) = sched.and_then(|s| s["entries"].as_array()) else {
        return "unknown (no retained polar/schedule)".into();
    };
    if entries.is_empty() {
        return "empty".into();
    }
    entries
        .iter()
        .map(|e| {
            let days = e["days"].as_array().map_or(7, Vec::len);
            format!(
                "[{}] {} plate {} ({} min{}{})",
                e["index"],
                e["time"].as_str().unwrap_or("?"),
                e["plate"],
                e["duration"],
                if days < 7 {
                    format!(", days {}", e["days"])
                } else {
                    String::new()
                },
                if e["enabled"] == json!(false) {
                    ", DISABLED"
                } else {
                    ""
                },
            )
        })
        .collect::<Vec<_>>()
        .join("\n              ")
}

fn fmt_meals(m: Option<&Value>, tz: Tz) -> String {
    let Some(m) = m else {
        return "unknown (no retained polar/meals)".into();
    };
    let plates = m["plates"]
        .as_array()
        .map(|ps| {
            ps.iter()
                .map(|p| {
                    let mut s = format!("p{} {}", p["plate"], p["status"].as_str().unwrap_or("?"));
                    if p["opens"].as_u64().unwrap_or(0) > 0 {
                        s += &format!(" ({}x, {}s)", p["opens"], p["presence_seconds"]);
                    }
                    s
                })
                .collect::<Vec<_>>()
                .join(" · ")
        })
        .unwrap_or_default();
    let mut out = format!("[{}] {plates}", m["mode"].as_str().unwrap_or("?"));
    if let Some(n) = m["next_up"].as_i64() {
        out += &format!("   next up: p{n}");
    }
    if let Some(r) = m["retry"].as_object() {
        out += &format!(
            "   reopen p{} at {}",
            r["plate"],
            local(r["at"].as_i64().unwrap_or(0) * 1000, tz)
        );
    }
    if let Some(o) = m["open"].as_object() {
        out += &format!(
            "\n              door OPEN: p{} since {}, {}s presence",
            o["plate"],
            local(o["since"].as_i64().unwrap_or(0) * 1000, tz),
            o["presence_seconds"]
        );
    }
    out
}

async fn status(cfg: &Config, feeders: &[&Feeder]) -> Result<()> {
    let tz = cfg.tz()?;
    for f in feeders {
        let got = session(f, &[], &["polar/status", "polar/schedule", "polar/meals"]).await;
        let tail = &f.serial[f.serial.len().saturating_sub(4)..];
        println!("{} (…{tail}, {}:{})", f.name, f.broker, f.port);
        let got = match got {
            Ok(g) => g,
            Err(err) => {
                println!("  unreachable: {err:#}\n");
                continue;
            }
        };
        match got.get("polar/status") {
            Some(s) if s["online"] == json!(true) => println!(
                "  device:     online, {}°C, rssi {}, heartbeat {}",
                s["temperature"],
                s["rssi"],
                ago(s["seen_at"].as_i64().unwrap_or(0))
            ),
            Some(s) => println!(
                "  device:     OFFLINE (last seen {})",
                ago(s["seen_at"].as_i64().unwrap_or(0))
            ),
            None => println!("  device:     no status yet"),
        }
        println!("  schedule:   {}", fmt_schedule(got.get("polar/schedule")));
        println!("  meals:      {}\n", fmt_meals(got.get("polar/meals"), tz));
    }
    Ok(())
}

fn log(cfg: &Config, feeders: &[&Feeder], days: i64) -> Result<()> {
    let store =
        Store::open_readonly(&cfg.db).with_context(|| format!("opening {}", cfg.db.display()))?;
    let con = store.con();
    let tz = cfg.tz()?;
    let today = Utc::now()
        .with_timezone(&tz)
        .date_naive()
        .and_hms_opt(0, 0, 0)
        .unwrap();
    let since = tz
        .from_local_datetime(&(today - chrono::Days::new((days - 1).max(0) as u64)))
        .earliest()
        .unwrap()
        .timestamp() as f64;
    let fmt = |ts: f64| {
        DateTime::<Utc>::from_timestamp(ts as i64, 0)
            .unwrap()
            .with_timezone(&tz)
            .format("%a %d.%m %H:%M")
            .to_string()
    };
    println!(
        "door cycles (presence while open; ≥{:.0}s counts as eaten, summed per plate in polard):",
        cfg.meals.eaten_seconds
    );
    let mut rows = Vec::new();
    for f in feeders {
        let mut q = con.prepare(
            "SELECT ts, step, plate, duration FROM feeds WHERE device=? AND ts>=? AND step IN ('OPEN_DOOR','CLOSE_DOOR','GRAIN_END') ORDER BY ts",
        )?;
        let events: Vec<(f64, String, i64, i64)> = q
            .query_map(rusqlite::params![f.serial, since], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get::<_, Option<i64>>(2)?.unwrap_or(0),
                    r.get::<_, Option<i64>>(3)?.unwrap_or(0),
                ))
            })?
            .collect::<Result<_, _>>()?;
        let mut open: Option<(f64, i64)> = None;
        let mut cycles = Vec::new();
        for (ts, step, plate, _) in events {
            match step.as_str() {
                "OPEN_DOOR" => open = Some((ts, plate)),
                _ => {
                    if let Some((start, p)) = open.take() {
                        cycles.push((start, Some(ts), p));
                    }
                }
            }
        }
        if let Some((start, p)) = open {
            cycles.push((start, None, p));
        }
        for (start, end, plate) in cycles {
            let stop = end.unwrap_or_else(|| Utc::now().timestamp() as f64);
            // Same rule as polard: only the part of a visit that overlaps the open door.
            let presence: f64 = con.query_row(
                "SELECT COALESCE(SUM(MAX(0, MIN(leave_ts, ?3) - MAX(near_ts, ?2))), 0)
                 FROM visits WHERE device=?1 AND near_ts < ?3 AND leave_ts > ?2",
                rusqlite::params![f.serial, start, stop],
                |r| r.get(0),
            )?;
            let verdict = if presence >= cfg.meals.eaten_seconds {
                "ate"
            } else if presence > 0.0 {
                "sniffed"
            } else {
                "untouched"
            };
            let state = if end.is_none() {
                " (door open now)"
            } else {
                ""
            };
            rows.push((
                start,
                format!(
                    "  {}  {:<6} plate {}  {:>4.0} min  {:>5.0} s  {verdict}{state}",
                    fmt(start),
                    f.name,
                    plate,
                    (stop - start) / 60.0,
                    presence
                ),
            ));
        }
    }
    rows.sort_by(|a, b| a.0.total_cmp(&b.0));
    if rows.is_empty() {
        println!("  none");
    }
    for (_, line) in rows {
        println!("{line}");
    }
    let names: HashMap<&str, &str> = feeders
        .iter()
        .map(|f| (f.serial.as_str(), f.name.as_str()))
        .collect();
    let mut q = con.prepare(
        "SELECT ts, device, mode, kind, plate, detail FROM meal_log WHERE ts>=? ORDER BY ts",
    )?;
    let decisions: Vec<(f64, String, String, String, Option<i64>, String)> = q
        .query_map([since], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })?
        .collect::<Result<_, _>>()?;
    let decisions: Vec<_> = decisions
        .into_iter()
        .filter(|d| names.contains_key(d.1.as_str()))
        .collect();
    if !decisions.is_empty() {
        println!("\nmeal queue:");
        for (ts, dev, mode, kind, plate, detail) in decisions {
            let plate = plate.map(|p| format!("plate {p}")).unwrap_or_default();
            println!(
                "  {}  {:<6} [{mode}] {kind:<12} {plate:<8} {detail}",
                fmt(ts),
                names[dev.as_str()]
            );
        }
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let path = cli
        .config
        .or_else(|| std::env::var("POLAR_CONFIG").ok().map(Into::into))
        .unwrap_or_else(|| config::DEFAULT_PATH.into());
    let cfg = Config::load(&path)?;
    let feeders = cfg.select(cli.feeder.as_deref())?;

    let sched_cmds: Vec<Value> = match &cli.cmd {
        Cmd::Status => return status(&cfg, &feeders).await,
        Cmd::Log { days } => return log(&cfg, &feeders, *days),
        Cmd::Schedule {
            action: None | Some(SchedCmd::List),
        } => vec![],
        Cmd::Schedule {
            action: Some(SchedCmd::Set { times, duration }),
        } => {
            ensure!(
                times.len() <= polar_cloud::MAX_SCHEDULES,
                "at most {} entries",
                polar_cloud::MAX_SCHEDULES
            );
            let mut entries: Vec<Value> = Vec::new();
            for (i, t) in times.iter().enumerate() {
                let e = entry(t, (i % 3) as i64 + 1, *duration, None)?;
                ensure!(
                    !entries.iter().any(|x| x["id"] == e["id"]),
                    "{t} plate {} is listed twice",
                    e["plate"]
                );
                entries.push(e);
            }
            // One atomic command: polard validates all entries before writing.
            vec![json!({"action":"replace","entries":entries})]
        }
        Cmd::Schedule {
            action:
                Some(SchedCmd::Add {
                    time,
                    plate,
                    duration,
                    days,
                }),
        } => {
            let mut add = entry(time, *plate, *duration, days.as_deref())?;
            add["action"] = json!("add");
            vec![add]
        }
        Cmd::Schedule {
            action: Some(SchedCmd::Remove { entry }),
        } => {
            let mut c = selector(entry);
            c["action"] = json!("remove");
            vec![c]
        }
        Cmd::Schedule {
            action: Some(SchedCmd::Enable { entry }),
        } => {
            let mut c = selector(entry);
            c["action"] = json!("enable");
            vec![c]
        }
        Cmd::Schedule {
            action: Some(SchedCmd::Disable { entry }),
        } => {
            let mut c = selector(entry);
            c["action"] = json!("disable");
            vec![c]
        }
        Cmd::Feed { plate, duration } => {
            ensure!((1..=3).contains(plate), "plate must be 1..3");
            ensure!(*duration > 0, "duration must be positive");
            for f in &feeders {
                session(
                    f,
                    &[("polar/cmd/feed", json!({"plate":plate,"duration":duration}))],
                    &[],
                )
                .await?;
                println!("{}: opening plate {plate} for {duration}", f.name);
            }
            return Ok(());
        }
        Cmd::Loaded { plates } => {
            ensure!(
                plates.iter().all(|p| (1..=3).contains(p)),
                "plates must be 1..3"
            );
            for f in &feeders {
                let got = session(
                    f,
                    &[("polar/cmd/loaded", json!({"plates":plates}))],
                    &["polar/meals"],
                )
                .await?;
                println!(
                    "{}: {}",
                    f.name,
                    fmt_meals(got.get("polar/meals"), cfg.tz()?)
                );
            }
            return Ok(());
        }
    };
    for f in &feeders {
        let cmds: Vec<(&str, Value)> = sched_cmds
            .iter()
            .map(|c| ("polar/cmd/schedule", c.clone()))
            .collect();
        let got = session(f, &cmds, &["polar/schedule"]).await?;
        println!(
            "{}\n  schedule:   {}",
            f.name,
            fmt_schedule(got.get("polar/schedule"))
        );
    }
    Ok(())
}
