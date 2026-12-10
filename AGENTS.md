# polar-local — AGENTS.md

Fork of `rgnv/haos-petlibro-local` (remote `upstream`). Local additions live
in `polar-rs/polard/`; the rest is upstream and should stay mergeable.

## Deployment

`polard` runs one local-cloud task per configured feeder. It records presence,
feeds, raw posts, and meal state in SQLite; `polarctl` uses MQTT commands and
read-only database access. The files in `polard/deploy/` are placeholders.

Keep device addresses, serials, broker ports, state paths, and deployment
procedures in host-local configuration and documentation, not this repository.

## Everyday commands

```
polarctl status                       # online/temp, schedule, meal queue per feeder
polarctl schedule set 15:00 19:00 21:00   # plates 1,2,3 in order, 60 min doors
polarctl schedule add 07:00 --plate 1 | remove 2 | disable 3 | enable 3
polarctl -f ddb2 feed --plate 2       # open a plate now (one feeder)
polarctl loaded                       # plates refilled → resets the meal queue
polarctl log --days 2                 # door cycles with presence + queue decisions
```

## Build / test / deploy

```
cd polar-rs
cargo test --release            # upstream polar-cloud tests + polard tests
cargo clippy --release -p polard -p polar-cloud --all-targets
cargo build --release -p polard
sudo -A install -m 0755 target/release/polard target/release/polarctl /usr/local/bin/
sudo -A systemctl restart polard
```

End-to-end against a scratch broker: run `mosquitto -p 18841` (no config file:
AppArmor blocks mosquitto from reading configs outside /etc) and point a test
`polard.toml` at `127.0.0.1:18841` with a fake serial; publish device events
with `mosquitto_pub` on `dl/PLAF109/<serial>/device/event/post`.

Slot deduplication is process-local. Avoid restarting the daemon in a scheduled
slot's catch-up window, or provide a durable ledger first.

## Architecture (polard)

- `config.rs` — TOML; `select()` matches feeder by name or serial suffix.
- `feeder.rs` — per-feeder tokio task = upstream `polar-cloud/src/main.rs` loop
  + `observe()` (raw/visit/feed logging, meal tracking) + reopen timer.
  Extra MQTT commands: `polar/cmd/loaded {"plates":[..]}`, `polar/cmd/meals`
  (republish). Retained state: `polar/status`, `polar/schedule` (upstream),
  `polar/meals` (ours).
- `meals.rs` — pure meal-queue logic (unit-tested). Plates = meals in order.
  After `loaded`, each door cycle is scored by presence; slots serve the oldest
  uneaten plate; untouched plates are reopened after `retry_after_minutes`
  unless the next slot would cover it. **Never withholds food:** without a
  load mark or with nothing tracked left, slots serve their scheduled plate.
- `store.rs` — SQLite. `visits`/`feeds`/`raw` keep the old Python logger's
  schema (history was copied in); `meal_state` (JSON per device), `meal_log`.
- Upstream changes (keep them small, upstream-mergeable) in
  `polar-cloud/src/lib.rs`: `Cloud::pick_plate` (pure, only called while
  connected, may run repeatedly) + `Cloud::on_fired` (called once after the
  slot's publish was accepted — commit side effects there); schedule action
  `replace` (all-or-nothing, used by `polarctl schedule set`). Dedupe keys stay
  on the original entry so a changing pick can't re-fire.
- All meal-state changes go through `Queue::update()` in `feeder.rs` (logs,
  persists, marks `polar/meals` dirty; it's republished at the end of every
  loop iteration). Don't mutate `Meals` directly from the loop.
- Door cycles survive lost events: duplicate OPEN within 60 s ignored, OPEN
  while another cycle is open finishes it, no CLOSE → closed at scheduled end
  after 10 min grace; open time clamped. Presence = overlap of visit and open
  door (same rule in `polarctl log`); a visit still running at CLOSE is
  credited up to the close.
- MQTT client id is `polard-<feeder name>`; config rejects two feeders on one
  broker:port (`polar/*` topics aren't scoped by serial).
- `raw` is pruned hourly to `raw_retention_days` (default 90).

`[meals] mode`: `off` | `shadow` (default; logs `would-serve`/`would-reopen`,
feeds per schedule) | `active`. Switching = edit `/etc/polar/polard.toml` +
restart (mind the slot rule).

## Device facts / pitfalls

- `feedingDuration`/`duration` 60 keeps the door open **60 minutes** (upstream
  validator text says seconds; observed behaviour is minutes).
- Presence: `PET_DETECT_EVENT` NEAR/LEAVE and `MACHINE_INFRARED_EVENT irState`
  merged into visits. 2–3 s visits are sniffs; real meals show ~90–280 s.
  Days with zero presence were real (cats skipped meals), not sensor failure.
- No scale and no refill event: the queue only knows plates are full via
  `polarctl loaded`.
- Device clock (`ts` in payloads) is ~23 h off; always use receive time.
- `pkill -f` patterns that appear in your own command line kill your shell.
