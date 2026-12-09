// Copyright 2022-23, Juspay India Pvt Ltd
// Adapted for DrHouse. SPDX-License-Identifier: AGPL-3.0-or-later

use redis::aio::ConnectionManager;

use crate::config::{RuntimeConfig, Settings};

pub struct AppState {
    pub redis: ConnectionManager,
    pub settings: Settings,
    pub location_session_secret: String,
    pub internal_service_token: String,
    pub drhouse_api_url: String,
    pub http: reqwest::Client,
}

pub async fn connect(runtime: RuntimeConfig) -> Result<AppState, String> {
    let client = redis::Client::open(runtime.redis_url.as_str())
        .map_err(|_| "redis url is invalid".to_string())?;
    let mut redis = ConnectionManager::new(client)
        .await
        .map_err(|_| "redis connection failed".to_string())?;
    let pong: String = redis::cmd("PING")
        .query_async(&mut redis)
        .await
        .map_err(|_| "redis ping failed".to_string())?;
    if pong != "PONG" {
        return Err("redis ping returned an unexpected reply".into());
    }
    let http = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(2))
        .build()
        .map_err(|_| "http client could not be built".to_string())?;
    if runtime.redis_from_env {
        tracing::info!("connected to the single location redis from REDIS_URL");
    } else {
        tracing::info!(
            redis_host = %runtime.settings.redis_host,
            redis_port = runtime.settings.redis_port,
            "connected to the single location redis"
        );
    }
    Ok(AppState {
        redis,
        settings: runtime.settings,
        location_session_secret: runtime.secrets.location_session_secret,
        internal_service_token: runtime.secrets.internal_service_token,
        drhouse_api_url: runtime.secrets.drhouse_api_url,
        http,
    })
}
