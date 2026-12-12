// Copyright 2022-23, Juspay India Pvt Ltd
// Adapted for DrHouse. SPDX-License-Identifier: AGPL-3.0-or-later
//! Doctor location index for DrHouse.
//!
//! The running path is authenticated GPS batch ingest, one Redis GEO key,
//! per-doctor presence with a short TTL, nearby search, a stale-member
//! sweeper, and a throttled presence snapshot to the DrHouse API.
//! Kafka, ride, bus, queue, special-location, and Namma Yatri callbacks are
//! not started by this process.

#![deny(clippy::unwrap_used)]
#![deny(clippy::expect_used)]
#![deny(clippy::panic)]

pub mod auth;
pub mod config;
pub mod error;
pub mod h3cell;
pub mod http;
pub mod ingest;
pub mod redis_store;
pub mod snapshot;
pub mod state;
pub mod validate;
pub mod visit_track;

pub use http::configure;

use std::net::Ipv4Addr;

use actix_web::{web, App, HttpServer};
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::watch;

use crate::config::load_runtime;
use crate::http::timeout::RequestTimeout;
use crate::redis_store::run_sweeper;
use crate::state::connect;

/// Load config, require secrets, and serve until SIGINT or SIGTERM.
pub async fn boot() -> Result<(), String> {
    let runtime = load_runtime()?;
    let rust_log = std::env::var("RUST_LOG").ok();
    let filter = match rust_log {
        Some(directive) => tracing_subscriber::EnvFilter::try_new(directive)
            .map_err(|err| format!("RUST_LOG is invalid: {err}"))?,
        None => tracing_subscriber::EnvFilter::try_new(runtime.settings.log_level.clone())
            .map_err(|err| format!("log_level is invalid: {err}"))?,
    };
    tracing_subscriber::fmt().with_env_filter(filter).init();

    let port = runtime.settings.port;
    let workers = runtime.settings.workers;
    let max_body = runtime.settings.max_body_bytes;
    let sweeper_every = std::time::Duration::from_secs(runtime.settings.sweeper_interval_sec);
    let state = connect(runtime).await?;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let sweeper = tokio::spawn(run_sweeper(
        state.redis.clone(),
        sweeper_every,
        shutdown_rx,
    ));
    let data = web::Data::new(state);

    let server = HttpServer::new(move || {
        App::new()
            .app_data(data.clone())
            .app_data(web::PayloadConfig::default().limit(max_body))
            .wrap(RequestTimeout)
            .configure(configure)
    })
    .workers(workers)
    .bind((Ipv4Addr::UNSPECIFIED, port))
    .map_err(|err| format!("bind {port}: {err}"))?
    .run();
    tracing::info!(port, "drhouse location service listening");
    let handle = server.handle();

    let mut sigterm = signal(SignalKind::terminate()).map_err(|err| err.to_string())?;
    let mut sigint = signal(SignalKind::interrupt()).map_err(|err| err.to_string())?;
    let stop_tx = shutdown_tx.clone();
    tokio::spawn(async move {
        tokio::select! {
            _ = sigterm.recv() => {}
            _ = sigint.recv() => {}
        }
        let _ = stop_tx.send(true);
        handle.stop(true).await;
    });

    let result = server.await.map_err(|err| format!("server stopped: {err}"));
    let _ = shutdown_tx.send(true);
    let _ = sweeper.await;
    result
}
