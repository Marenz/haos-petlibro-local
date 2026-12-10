//! `polard`: one process for every Polar feeder (local cloud, presence log,
//! meal queue) and `polarctl`, its command-line client.

pub mod config;
pub mod feeder;
pub mod meals;
pub mod store;
