/*  Copyright 2022-23, Juspay India Pvt Ltd
    This program is free software: you can redistribute it and/or modify it under the terms of the GNU Affero General Public License
    as published by the Free Software Foundation, either version 3 of the License, or (at your option) any later version. This program
    is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY
    or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License for more details. You should have received a copy of
    the GNU Affero General Public License along with this program. If not, see <https://www.gnu.org/licenses/>.
*/

//! Inline Redis write. A drainer channel is unnecessary: each accepted batch
//! is one presence `SET` plus one `GEOADD` on the single doctor-pool key.

use chrono::{DateTime, Duration, Utc};
use uuid::Uuid;

use crate::error::AppError;
use crate::h3cell::h3_res7;
use crate::redis_store::{
    self, StoredPresence,
};
use crate::snapshot::{self, snapshot_due};
use crate::state::AppState;
use crate::validate::{
    screen_samples, select_accepted, LocationSample, SampleLimits,
};

struct WriteOutcome {
    accepted: usize,
    snapshot: Option<LocationSample>,
    persisted: bool,
}

pub async fn ingest_samples(
    state: &AppState,
    doctor_id: Uuid,
    samples: Vec<LocationSample>,
) -> Result<usize, AppError> {
    let now = Utc::now();
    let limits = sample_limits(state);
    let screened = screen_samples(&samples, now, &limits)?;
    let mut conn = state.redis.clone();
    let lock = redis_store::acquire_lock(&mut conn, doctor_id).await?;
    let outcome = write_locked(state, &mut conn, doctor_id, &screened, &limits).await;
    if let Err(err) = redis_store::release_lock(&mut conn, lock).await {
        tracing::warn!(%doctor_id, error = %err, "failed to release doctor lock");
    }
    let outcome = outcome?;
    if let Some(sample) = outcome.snapshot {
        let _ = snapshot::post_presence_snapshot(state, doctor_id, &sample).await;
    }
    if outcome.persisted {
        tracing::debug!(%doctor_id, accepted = outcome.accepted, "stored doctor location");
    }
    Ok(outcome.accepted)
}

async fn write_locked(
    state: &AppState,
    conn: &mut redis::aio::ConnectionManager,
    doctor_id: Uuid,
    samples: &[LocationSample],
    limits: &SampleLimits,
) -> Result<WriteOutcome, AppError> {
    let hits = redis_store::hit_rate(conn, doctor_id).await?;
    if hits > i64::from(state.settings.location_posts_per_minute) {
        return Err(AppError::OverLimit);
    }
    let stored = redis_store::get_presence(conn, doctor_id).await?;
    let stored_sample = stored.as_ref().map(presence_as_sample);
    let accepted = select_accepted(stored_sample.as_ref(), samples, limits)?;
    let now = Utc::now();
    let presence_ttl = Duration::seconds(duration_secs(state.settings.presence_ttl_sec));
    // Dispatch treats a doctor as fresh for the presence TTL. A capture older
    // than that window must not renew the TTL or move the GEO member: the
    // doctor would take a nearby slot that Postgres then rejects.
    if !sample_refreshes_presence(accepted.latest.captured_at, now, presence_ttl) {
        tracing::debug!(
            %doctor_id,
            captured_at = %accepted.latest.captured_at,
            "sample is older than the presence ttl; geo member and presence ttl left unchanged"
        );
        return Ok(WriteOutcome {
            accepted: accepted.accepted,
            snapshot: None,
            persisted: false,
        });
    }
    let h3 = h3_res7(accepted.latest.lat, accepted.latest.lng)?;
    let marker = redis_store::get_marker(conn, doctor_id).await?;
    let due = snapshot_due(
        marker.as_ref().map(|item| item.h3_res7.as_str()),
        marker.as_ref().map(|item| item.at),
        &h3,
        now,
        Duration::seconds(duration_secs(state.settings.snapshot_interval_sec)),
    );
    let presence = StoredPresence {
        lat: accepted.latest.lat,
        lng: accepted.latest.lng,
        captured_at: accepted.latest.captured_at,
        accuracy_m: accepted.latest.accuracy_m,
        h3_res7: h3.clone(),
    };
    redis_store::put_presence_and_geo(
        conn,
        doctor_id,
        &presence,
        state.settings.presence_ttl_sec,
    )
    .await?;
    if due {
        if let Err(err) = redis_store::put_marker(
            conn,
            doctor_id,
            &h3,
            now,
            state.settings.presence_ttl_sec,
        )
        .await
        {
            tracing::warn!(%doctor_id, error = %err, "failed to record snapshot attempt");
        }
    } else if let Err(err) =
        redis_store::touch_snapshot_ttl(conn, doctor_id, state.settings.presence_ttl_sec).await
    {
        tracing::warn!(%doctor_id, error = %err, "failed to refresh snapshot marker ttl");
    }
    Ok(WriteOutcome {
        accepted: accepted.accepted,
        snapshot: due.then_some(accepted.latest),
        persisted: true,
    })
}

/// True when `captured_at` is within the presence TTL, including a capture
/// exactly `presence_ttl` old. An older capture does not refresh presence.
fn sample_refreshes_presence(
    captured_at: DateTime<Utc>,
    now: DateTime<Utc>,
    presence_ttl: Duration,
) -> bool {
    now.signed_duration_since(captured_at) <= presence_ttl
}

fn presence_as_sample(presence: &StoredPresence) -> LocationSample {
    LocationSample {
        lat: presence.lat,
        lng: presence.lng,
        captured_at: presence.captured_at,
        accuracy_m: presence.accuracy_m,
    }
}

fn sample_limits(state: &AppState) -> SampleLimits {
    SampleLimits {
        max_accuracy_m: state.settings.max_accuracy_m,
        max_speed_mps: state.settings.max_speed_mps,
        jump_distance_floor_m: state.settings.jump_distance_floor_m,
        max_sample_age: Duration::seconds(duration_secs(state.settings.max_sample_age_sec)),
        max_future_skew: Duration::seconds(duration_secs(state.settings.max_future_skew_sec)),
    }
}

fn duration_secs(seconds: u64) -> i64 {
    i64::try_from(seconds).unwrap_or(i64::MAX)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::sample_refreshes_presence;
    use chrono::{Duration, TimeZone, Utc};

    fn now() -> chrono::DateTime<Utc> {
        Utc.timestamp_opt(1_700_000_000, 0).single().expect("time")
    }

    #[test]
    fn a_capture_within_the_presence_ttl_refreshes_presence() {
        let now = now();
        let ttl = Duration::seconds(90);
        assert!(sample_refreshes_presence(now, now, ttl));
        assert!(sample_refreshes_presence(now - Duration::seconds(89), now, ttl));
        assert!(sample_refreshes_presence(now - Duration::seconds(90), now, ttl));
    }

    #[test]
    fn a_capture_older_than_the_presence_ttl_does_not_refresh_presence() {
        let now = now();
        let ttl = Duration::seconds(90);
        let just_over = now - Duration::seconds(90) - Duration::milliseconds(1);
        assert!(!sample_refreshes_presence(just_over, now, ttl));
        assert!(!sample_refreshes_presence(now - Duration::seconds(120), now, ttl));
    }
}
