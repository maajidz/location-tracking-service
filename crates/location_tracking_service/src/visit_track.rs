// Copyright 2022-23, Juspay India Pvt Ltd
// Adapted for DrHouse. SPDX-License-Identifier: AGPL-3.0-or-later

//! Booking-scoped visit GPS: server-side 50 m / 15 s dedupe, Redis latest keys,
//! and `POST /internal/v1/visit-location/emit` to the DrHouse API.

use chrono::{DateTime, TimeZone, Utc};
use serde::Serialize;
use uuid::Uuid;

use crate::error::AppError;
use crate::redis_store::{self, VisitDedupeState};
use crate::state::AppState;
use crate::validate::{haversine_m, screen_samples, select_accepted, LocationSample, SampleLimits};

pub const VISIT_LOCATION_MIN_DISTANCE_M: f64 = 50.0;
pub const VISIT_LOCATION_MIN_INTERVAL_SEC: i64 = 15;
pub const VISIT_LOCATION_REDIS_TTL_SEC: u64 = 7200;

const EMIT_INTERVAL_MS: i64 = VISIT_LOCATION_MIN_INTERVAL_SEC * 1000;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DedupeState {
    pub lat: f64,
    pub lng: f64,
    pub emitted_at_ms: i64,
}

impl From<VisitDedupeState> for DedupeState {
    fn from(value: VisitDedupeState) -> Self {
        Self {
            lat: value.lat,
            lng: value.lng,
            emitted_at_ms: value.emitted_at_ms,
        }
    }
}

/// Emit when distance from the last **emitted** point is at least 50 m, or at
/// least 15 s have passed since that emit. The first sample always emits.
pub fn should_emit_visit_sample(
    prev: Option<&DedupeState>,
    lat: f64,
    lng: f64,
    now_ms: i64,
) -> bool {
    match prev {
        None => true,
        Some(p) => {
            haversine_m(p.lat, p.lng, lat, lng) >= VISIT_LOCATION_MIN_DISTANCE_M
                || now_ms.saturating_sub(p.emitted_at_ms) >= EMIT_INTERVAL_MS
        }
    }
}

pub async fn ingest_visit_samples(
    state: &AppState,
    doctor_id: Uuid,
    booking_id: Uuid,
    samples: Vec<LocationSample>,
) -> Result<usize, AppError> {
    let now = Utc::now();
    let limits = visit_sample_limits(state);
    let screened = screen_samples(&samples, now, &limits)?;
    let mut conn = state.redis.clone();
    let lock = redis_store::acquire_lock(&mut conn, doctor_id).await?;
    let outcome =
        visit_write_locked(&state, &mut conn, doctor_id, booking_id, &screened, &limits, now)
            .await;
    if let Err(err) = redis_store::release_lock(&mut conn, lock).await {
        tracing::warn!(%doctor_id, %booking_id, error = %err, "failed to release doctor lock");
    }
    let outcome = outcome?;
    if let Some(sample) = outcome.emitted {
        spawn_visit_emit(state, booking_id, doctor_id, sample);
    }
    Ok(outcome.accepted)
}

struct VisitWriteOutcome {
    accepted: usize,
    emitted: Option<LocationSample>,
}

async fn visit_write_locked(
    state: &AppState,
    conn: &mut redis::aio::ConnectionManager,
    doctor_id: Uuid,
    booking_id: Uuid,
    samples: &[LocationSample],
    limits: &SampleLimits,
    now: DateTime<Utc>,
) -> Result<VisitWriteOutcome, AppError> {
    let hits = redis_store::hit_rate(conn, doctor_id).await?;
    if hits > i64::from(state.settings.location_posts_per_minute) {
        return Err(AppError::OverLimit);
    }
    let dedupe = redis_store::get_visit_dedupe(conn, booking_id).await?;
    let stored_sample = dedupe.as_ref().map(dedupe_as_sample);
    let accepted = select_accepted(stored_sample.as_ref(), samples, limits)?;
    let now_ms = now.timestamp_millis();
    let prev = dedupe.as_ref().map(|state| DedupeState {
        lat: state.lat,
        lng: state.lng,
        emitted_at_ms: state.emitted_at_ms,
    });
    if !should_emit_visit_sample(prev.as_ref(), accepted.latest.lat, accepted.latest.lng, now_ms)
    {
        return Ok(VisitWriteOutcome {
            accepted: accepted.accepted,
            emitted: None,
        });
    }
    redis_store::put_visit_emit(
        conn,
        booking_id,
        doctor_id,
        &accepted.latest,
        now_ms,
        VISIT_LOCATION_REDIS_TTL_SEC,
    )
    .await?;
    Ok(VisitWriteOutcome {
        accepted: accepted.accepted,
        emitted: Some(accepted.latest),
    })
}

fn dedupe_as_sample(dedupe: &VisitDedupeState) -> LocationSample {
    let captured_at = Utc
        .timestamp_millis_opt(dedupe.emitted_at_ms)
        .single()
        .unwrap_or_else(Utc::now);
    LocationSample {
        lat: dedupe.lat,
        lng: dedupe.lng,
        captured_at,
        accuracy_m: 0.0,
    }
}

fn visit_sample_limits(state: &AppState) -> SampleLimits {
    SampleLimits {
        max_accuracy_m: state.settings.max_accuracy_m,
        max_speed_mps: state.settings.max_speed_mps,
        jump_distance_floor_m: state.settings.jump_distance_floor_m,
        max_sample_age: chrono::Duration::seconds(i64::try_from(state.settings.max_sample_age_sec)
            .unwrap_or(i64::MAX)),
        max_future_skew: chrono::Duration::seconds(i64::try_from(state.settings.max_future_skew_sec)
            .unwrap_or(i64::MAX)),
    }
}

#[derive(Debug, Serialize)]
struct VisitEmitBody {
    booking_id: Uuid,
    doctor_id: Uuid,
    lat: f64,
    lng: f64,
    sampled_at: DateTime<Utc>,
    accuracy_m: Option<f64>,
}

fn spawn_visit_emit(state: &AppState, booking_id: Uuid, doctor_id: Uuid, sample: LocationSample) {
    let http = state.http.clone();
    let drhouse_api_url = state.drhouse_api_url.clone();
    let internal_service_token = state.internal_service_token.clone();
    tokio::spawn(async move {
        let url = format!("{drhouse_api_url}/internal/v1/visit-location/emit");
        let accuracy_m = (sample.accuracy_m.is_finite() && sample.accuracy_m > 0.0).then_some(sample.accuracy_m);
        let body = VisitEmitBody {
            booking_id,
            doctor_id,
            lat: sample.lat,
            lng: sample.lng,
            sampled_at: sample.captured_at,
            accuracy_m,
        };
        match http
            .post(url)
            .bearer_auth(&internal_service_token)
            .json(&body)
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => {}
            Ok(response) => {
                tracing::warn!(
                    %booking_id,
                    %doctor_id,
                    status = %response.status(),
                    "visit location emit was rejected"
                );
            }
            Err(err) => {
                tracing::warn!(%booking_id, %doctor_id, error = %err, "visit location emit request failed");
            }
        }
    });
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    const BASE_LAT: f64 = 12.97;
    const BASE_LNG: f64 = 77.59;

    fn offset_lat_for_distance_m(distance_m: f64) -> f64 {
        BASE_LAT + distance_m / 111_000.0
    }

    fn prev_at(lat: f64) -> DedupeState {
        DedupeState {
            lat,
            lng: BASE_LNG,
            emitted_at_ms: 1_000_000,
        }
    }

    #[test]
    fn haversine_boundary_49m_does_not_emit() {
        let lat = offset_lat_for_distance_m(49.0);
        assert!(haversine_m(BASE_LAT, BASE_LNG, lat, BASE_LNG) < 50.0);
        assert!(!should_emit_visit_sample(
            Some(&prev_at(BASE_LAT)),
            lat,
            BASE_LNG,
            1_000_000 + 14_000,
        ));
    }

    #[test]
    fn haversine_boundary_51m_emits() {
        let lat = offset_lat_for_distance_m(51.0);
        assert!(haversine_m(BASE_LAT, BASE_LNG, lat, BASE_LNG) >= 50.0);
        assert!(should_emit_visit_sample(
            Some(&prev_at(BASE_LAT)),
            lat,
            BASE_LNG,
            1_000_000 + 1_000,
        ));
    }

    #[test]
    fn interval_boundary_14s_does_not_emit() {
        assert!(!should_emit_visit_sample(
            Some(&prev_at(BASE_LAT)),
            BASE_LAT,
            BASE_LNG,
            1_000_000 + 14_000,
        ));
    }

    #[test]
    fn interval_boundary_16s_emits() {
        assert!(should_emit_visit_sample(
            Some(&prev_at(BASE_LAT)),
            BASE_LAT,
            BASE_LNG,
            1_000_000 + 16_000,
        ));
    }

    #[test]
    fn first_sample_always_emits() {
        assert!(should_emit_visit_sample(None, BASE_LAT, BASE_LNG, 0));
    }
}