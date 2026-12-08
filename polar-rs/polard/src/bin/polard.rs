use anyhow::{bail, Result};
use polard::{
    config::{self, Config},
    feeder::{self, Shared},
    store::Store,
};
use std::{path::PathBuf, sync::Arc, sync::Mutex};

#[tokio::main]
async fn main() -> Result<()> {
    let path: PathBuf = std::env::args()
        .nth(1)
        .or_else(|| std::env::var("POLAR_CONFIG").ok())
        .unwrap_or_else(|| config::DEFAULT_PATH.into())
        .into();
    let cfg = Config::load(&path)?;
    let tz = cfg.tz()?;
    let store = Store::open(&cfg.db)?;
    eprintln!(
        "polard: {} feeder(s), tz {}, db {}, meals {:?}",
        cfg.feeders.len(),
        cfg.timezone,
        cfg.db.display(),
        cfg.meals.mode
    );
    let feeders = cfg.feeders.clone();
    let retention_days = cfg.raw_retention_days;
    let shared = Arc::new(Shared {
        cfg,
        tz,
        store: Mutex::new(store),
    });
    if retention_days > 0 {
        let shared = shared.clone();
        tokio::spawn(async move {
            let mut hourly = tokio::time::interval(std::time::Duration::from_secs(3600));
            loop {
                hourly.tick().await;
                let before =
                    chrono::Utc::now().timestamp() as f64 - retention_days as f64 * 86400.0;
                match shared.store.lock().unwrap().prune_raw(before) {
                    Ok(0) => {}
                    Ok(n) => {
                        eprintln!("polard: pruned {n} raw posts older than {retention_days} days")
                    }
                    Err(err) => eprintln!("polard: raw pruning failed: {err}"),
                }
            }
        });
    }
    let mut tasks = tokio::task::JoinSet::new();
    for f in feeders {
        let shared = shared.clone();
        tasks.spawn(async move {
            let name = f.name.clone();
            (name, feeder::run(shared, f).await)
        });
    }
    // Feeder loops run forever; any exit is fatal so systemd restarts us.
    match tasks.join_next().await {
        Some(Ok((name, Err(err)))) => bail!("feeder {name} failed: {err:#}"),
        Some(Ok((name, Ok(())))) => bail!("feeder {name} stopped"),
        Some(Err(err)) => bail!("feeder task panicked: {err}"),
        None => bail!("no feeders"),
    }
}
