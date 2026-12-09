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
use serde::Serialize;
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
    fn sends_on_first_fix_cell_change_or_interval() {
        let interval = Duration::seconds(30);
        assert!(snapshot_due(None, None, "aaa", at(100), interval));
        assert!(!snapshot_due(Some("aaa"), Some(at(90)), "aaa", at(100), interval));
        assert!(snapshot_due(Some("aaa"), Some(at(70)), "aaa", at(100), interval));
        assert!(snapshot_due(Some("aaa"), Some(at(99)), "bbb", at(100), interval));
    }
}
