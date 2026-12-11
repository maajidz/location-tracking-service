// Copyright 2022-23, Juspay India Pvt Ltd
// Adapted for DrHouse. SPDX-License-Identifier: AGPL-3.0-or-later

//! `POST {DRHOUSE_API_URL}/internal/v1/presence/snapshot`
//!
//! `Authorization: Bearer ${INTERNAL_SERVICE_CREDENTIAL}`
//!
//! ```json
//! { "doctor_id", "lat", "lng", "captured_at", "accuracy_m" }
//! ```
//!
//! The precise point remains in Redis. This process does not open Postgres.
//! The API computes `h3_res7` and the cell centroid.

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::state::AppState;
use crate::validate::LocationSample;

#[derive(Debug, Serialize)]
struct SnapshotBody {
    doctor_id: Uuid,
    lat: f64,
    lng: f64,
    captured_at: DateTime<Utc>,
    accuracy_m: f64,
}

/// Send when the res-7 cell changed, or when the last attempt is at least
/// `interval` old. Same-cell updates are therefore at most once per interval.
pub fn snapshot_due(
    previous_h3: Option<&str>,
    previous_at: Option<DateTime<Utc>>,
    h3: &str,
    now: DateTime<Utc>,
    interval: Duration,
) -> bool {
    match (previous_h3, previous_at) {
        (Some(cell), Some(at)) => cell != h3 || now.signed_duration_since(at) >= interval,
        _ => true,
    }
}

pub async fn post_presence_snapshot(
    state: &AppState,
    doctor_id: Uuid,
    sample: &LocationSample,
) -> Result<(), ()> {
    let url = format!(
        "{}/internal/v1/presence/snapshot",
        state.drhouse_api_url
    );
    let body = SnapshotBody {
        doctor_id,
        lat: sample.lat,
        lng: sample.lng,
        captured_at: sample.captured_at,
        accuracy_m: sample.accuracy_m,
    };
    match state
        .http
        .post(url)
        .bearer_auth(&state.internal_service_token)
        .json(&body)
        .send()
        .await
    {
        Ok(response) if response.status().is_success() => Ok(()),
        Ok(response) => {
            tracing::warn!(
                %doctor_id,
                status = %response.status(),
                "presence snapshot was rejected"
            );
            Err(())
        }
        Err(err) => {
            tracing::warn!(%doctor_id, error = %err, "presence snapshot request failed");
            Err(())
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FreshnessTouch {
    Applied,
    AlreadyFresh,
    NotStored,
}

/// Keep Redis only when Postgres confirmed a heartbeat.
/// An error or a null heartbeat must not leave this doctor in the GEO set.
pub fn keep_redis_presence(touch: Result<FreshnessTouch, ()>) -> bool {
    matches!(
        touch,
        Ok(FreshnessTouch::Applied | FreshnessTouch::AlreadyFresh)
    )
}

#[derive(Debug, Serialize)]
struct FreshnessBody {
    doctor_id: Uuid,
}

#[derive(Debug, Deserialize)]
struct FreshnessResponse {
    applied: bool,
    last_seen_at: Option<DateTime<Utc>>,
}

/// `POST {DRHOUSE_API_URL}/internal/v1/presence/freshness`
/// Body is only the doctor id. Bearer is the service token.
/// The API sets last_seen_at from Postgres now() and does not move the point.
pub async fn post_presence_freshness(
    state: &AppState,
    doctor_id: Uuid,
) -> Result<FreshnessTouch, ()> {
    let url = format!("{}/internal/v1/presence/freshness", state.drhouse_api_url);
    let body = FreshnessBody { doctor_id };
    match state
        .http
        .post(url)
        .bearer_auth(&state.internal_service_token)
        .json(&body)
        .send()
        .await
    {
        Ok(response) if response.status().is_success() => {
            match response.json::<FreshnessResponse>().await {
                Ok(parsed) if parsed.applied => Ok(FreshnessTouch::Applied),
                Ok(parsed) if parsed.last_seen_at.is_some() => Ok(FreshnessTouch::AlreadyFresh),
                Ok(_) => {
                    tracing::warn!(%doctor_id, "presence freshness stored no heartbeat");
                    Ok(FreshnessTouch::NotStored)
                }
                Err(err) => {
                    tracing::warn!(
                        %doctor_id,
                        error = %err,
                        "presence freshness response was not readable"
                    );
                    Err(())
                }
            }
        }
        Ok(response) => {
            tracing::warn!(
                %doctor_id,
                status = %response.status(),
                "presence freshness was rejected"
            );
            Err(())
        }
        Err(err) => {
            tracing::warn!(%doctor_id, error = %err, "presence freshness request failed");
            Err(())
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn at(seconds: i64) -> DateTime<Utc> {
        chrono::TimeZone::timestamp_opt(&Utc, seconds, 0)
            .single()
            .expect("time")
    }

    #[test]
    fn a_touch_that_did_not_store_a_heartbeat_drops_the_redis_claim() {
        assert!(keep_redis_presence(Ok(FreshnessTouch::Applied)));
        assert!(keep_redis_presence(Ok(FreshnessTouch::AlreadyFresh)));
        assert!(!keep_redis_presence(Ok(FreshnessTouch::NotStored)));
        assert!(!keep_redis_presence(Err(())));
    }

    #[test]
    fn sends_on_first_fix_cell_change_or_interval() {
        let interval = Duration::seconds(30);
        assert!(snapshot_due(None, None, "aaa", at(100), interval));
        assert!(!snapshot_due(Some("aaa"), Some(at(90)), "aaa", at(100), interval));
        assert!(snapshot_due(Some("aaa"), Some(at(70)), "aaa", at(100), interval));
        assert!(snapshot_due(Some("aaa"), Some(at(99)), "bbb", at(100), interval));
    }
}
