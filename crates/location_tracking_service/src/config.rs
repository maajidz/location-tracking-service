/*  Copyright 2022-23, Juspay India Pvt Ltd
    This program is free software: you can redistribute it and/or modify it under the terms of the GNU Affero General Public License
    as published by the Free Software Foundation, either version 3 of the License, or (at your option) any later version. This program
    is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY
    or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License for more details. You should have received a copy of
    the GNU Affero General Public License along with this program. If not, see <https://www.gnu.org/licenses/>.
*/

use serde::Deserialize;

/// Tunables from Dhall. Secrets never live in this struct.
#[derive(Debug, Clone, Deserialize, PartialEq)]
pub struct Settings {
    pub port: u16,
    pub redis_host: String,
    pub redis_port: u16,
    pub workers: usize,
    pub request_timeout_ms: u64,
    pub max_body_bytes: usize,
    pub presence_ttl_sec: u64,
    pub snapshot_interval_sec: u64,
    pub max_accuracy_m: f64,
    pub max_speed_mps: f64,
    pub jump_distance_floor_m: f64,
    pub max_batch_samples: usize,
    pub location_posts_per_minute: u32,
    pub max_sample_age_sec: u64,
    pub max_future_skew_sec: u64,
    pub nearby_default_limit: u32,
    pub nearby_max_limit: u32,
    pub nearby_fetch_cap: u32,
    pub nearby_max_radius_m: f64,
    pub location_session_max_ttl_sec: u64,
    pub sweeper_interval_sec: u64,
    pub log_level: String,
}

impl Settings {
    pub fn validate(&self) -> Result<(), String> {
        if self.workers == 0 {
            return Err("workers must be at least 1".into());
        }
        if self.redis_host.is_empty() || self.redis_port == 0 {
            return Err("redis_host and redis_port are required".into());
        }
        if self.request_timeout_ms == 0 || self.max_body_bytes < 1024 {
            return Err("request_timeout_ms and max_body_bytes are too small".into());
        }
        if self.presence_ttl_sec == 0 || self.snapshot_interval_sec == 0 {
            return Err("presence_ttl_sec and snapshot_interval_sec must be positive".into());
        }
        if self.snapshot_interval_sec >= self.presence_ttl_sec {
            return Err("snapshot_interval_sec must be shorter than presence_ttl_sec".into());
        }
        if self.sweeper_interval_sec == 0 {
            return Err("sweeper_interval_sec must be positive".into());
        }
        if !self.max_accuracy_m.is_finite() || self.max_accuracy_m <= 0.0 {
            return Err("max_accuracy_m must be a positive finite number".into());
        }
        if !self.max_speed_mps.is_finite() || self.max_speed_mps <= 0.0 {
            return Err("max_speed_mps must be a positive finite number".into());
        }
        if !self.jump_distance_floor_m.is_finite() || self.jump_distance_floor_m < 0.0 {
            return Err("jump_distance_floor_m must be finite and non-negative".into());
        }
        if !self.nearby_max_radius_m.is_finite() || self.nearby_max_radius_m <= 0.0 {
            return Err("nearby_max_radius_m must be a positive finite number".into());
        }
        if self.max_batch_samples == 0 || self.max_batch_samples > 100 {
            return Err("max_batch_samples must be from 1 to 100".into());
        }
        if self.location_posts_per_minute == 0 {
            return Err("location_posts_per_minute must be positive".into());
        }
        if self.max_sample_age_sec == 0 {
            return Err("max_sample_age_sec must be positive".into());
        }
        if self.max_future_skew_sec > 120 {
            return Err("max_future_skew_sec must be at most 120".into());
        }
        if self.nearby_default_limit == 0 || self.nearby_max_limit == 0 {
            return Err("nearby limits must be positive".into());
        }
        if self.nearby_default_limit > self.nearby_max_limit {
            return Err("nearby_default_limit cannot exceed nearby_max_limit".into());
        }
        if self.nearby_fetch_cap < self.nearby_max_limit {
            return Err("nearby_fetch_cap must be at least nearby_max_limit".into());
        }
        if !(60..=3600).contains(&self.location_session_max_ttl_sec) {
            return Err("location_session_max_ttl_sec must be from 60 to 3600".into());
        }
        if self.log_level.is_empty() {
            return Err("log_level is required".into());
        }
        Ok(())
    }
}

/// Process secrets. Debug is intentionally not derived.
pub struct Secrets {
    pub location_session_secret: String,
    pub internal_service_token: String,
    pub drhouse_api_url: String,
}

pub struct RuntimeConfig {
    pub settings: Settings,
    pub secrets: Secrets,
    pub redis_url: String,
    pub redis_from_env: bool,
}

pub fn load_runtime() -> Result<RuntimeConfig, String> {
    let path = std::env::var("DHALL_CONFIG").unwrap_or_else(|_| {
        "./dhall-configs/dev/location_tracking_service.dhall".to_string()
    });
    let mut settings: Settings = serde_dhall::from_file(&path)
        .parse()
        .map_err(|err| format!("reading {path}: {err}"))?;
    if let Ok(port) = std::env::var("SERVICE_PORT") {
        if !port.is_empty() {
            settings.port = port
                .parse()
                .map_err(|_| format!("SERVICE_PORT is not a u16: {port}"))?;
        }
    }
    settings.validate()?;
    let secrets = Secrets {
        location_session_secret: require_secret("REALTIME_SESSION_SECRET")?,
        internal_service_token: require_secret("INTERNAL_SERVICE_CREDENTIAL")?,
        drhouse_api_url: require_api_url()?,
    };
    let (redis_url, redis_from_env) = redis_url(&settings)?;
    Ok(RuntimeConfig {
        settings,
        secrets,
        redis_url,
        redis_from_env,
    })
}

fn require_secret(name: &str) -> Result<String, String> {
    let value = match std::env::var(name) {
        Ok(value) => value,
        Err(_) => return Err(format!("{name} is unset")),
    };
    if value.trim().is_empty() {
        return Err(format!("{name} is unset"));
    }
    if value.len() < 16 || value.len() > 512 {
        return Err(format!("{name} must be between 16 and 512 bytes"));
    }
    if !value.is_ascii() || value.bytes().any(|byte| byte.is_ascii_whitespace()) {
        return Err(format!("{name} must be a single-line ASCII secret"));
    }
    Ok(value)
}

fn require_api_url() -> Result<String, String> {
    let raw = match std::env::var("DRHOUSE_API_URL") {
        Ok(value) => value,
        Err(_) => return Err("DRHOUSE_API_URL is unset".into()),
    };
    let value = raw.trim().trim_end_matches('/').to_string();
    if value.is_empty() {
        return Err("DRHOUSE_API_URL is unset".into());
    }
    if !(value.starts_with("https://") || value.starts_with("http://")) {
        return Err("DRHOUSE_API_URL must be an http(s) URL".into());
    }
    if value.bytes().any(|byte| byte.is_ascii_whitespace()) {
        return Err("DRHOUSE_API_URL must not contain whitespace".into());
    }
    Ok(value)
}

fn redis_url(settings: &Settings) -> Result<(String, bool), String> {
    match std::env::var("REDIS_URL") {
        Ok(value) if value.trim().is_empty() => Err("REDIS_URL is unset".into()),
        Ok(value) => {
            let value = value.trim().to_string();
            if !(value.starts_with("redis://") || value.starts_with("rediss://")) {
                return Err("REDIS_URL must start with redis:// or rediss://".into());
            }
            if value.bytes().any(|byte| byte.is_ascii_whitespace()) {
                return Err("REDIS_URL must not contain whitespace".into());
            }
            Ok((value, true))
        }
        Err(_) => Ok((
            format!("redis://{}:{}/", settings.redis_host, settings.redis_port),
            false,
        )),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn dev_config_parses_and_aligns_presence_with_matching() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../dhall-configs/dev/location_tracking_service.dhall"
        );
        let settings: Settings = serde_dhall::from_file(path).parse().expect("dhall");
        settings.validate().expect("valid");
        assert_eq!(settings.presence_ttl_sec, 300);
        assert_eq!(settings.snapshot_interval_sec, 30);
        assert_eq!(settings.max_accuracy_m, 100.0);
        assert_eq!(settings.location_session_max_ttl_sec, 900);
        assert_eq!(settings.redis_port, 6380);
        assert_eq!(settings.nearby_default_limit, 50);
        assert_eq!(settings.nearby_max_limit, 50);
    }

    #[test]
    fn rejects_a_snapshot_interval_that_outlives_presence() {
        let mut settings = sample_settings();
        settings.snapshot_interval_sec = 90;
        settings.presence_ttl_sec = 90;
        assert!(settings.validate().is_err());
    }

    fn sample_settings() -> Settings {
        Settings {
            port: 8081,
            redis_host: "localhost".into(),
            redis_port: 6380,
            workers: 1,
            request_timeout_ms: 9000,
            max_body_bytes: 65536,
            presence_ttl_sec: 300,
            snapshot_interval_sec: 30,
            max_accuracy_m: 100.0,
            max_speed_mps: 55.0,
            jump_distance_floor_m: 500.0,
            max_batch_samples: 20,
            location_posts_per_minute: 60,
            max_sample_age_sec: 120,
            max_future_skew_sec: 30,
            nearby_default_limit: 50,
            nearby_max_limit: 50,
            nearby_fetch_cap: 200,
            nearby_max_radius_m: 20_000.0,
            location_session_max_ttl_sec: 900,
            sweeper_interval_sec: 30,
            log_level: "INFO".into(),
        }
    }
}
