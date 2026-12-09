/*  Copyright 2022-23, Juspay India Pvt Ltd
    This program is free software: you can redistribute it and/or modify it under the terms of the GNU Affero General Public License
    as published by the Free Software Foundation, either version 3 of the License, or (at your option) any later version. This program
    is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY
    or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License for more details. You should have received a copy of
    the GNU Affero General Public License along with this program. If not, see <https://www.gnu.org/licenses/>.
*/

use chrono::{DateTime, Duration, Utc};
use serde::Deserialize;

use crate::error::AppError;

/// One GPS sample from `POST /v1/location`. `doctor_id` is not a field.
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct LocationSampleBody {
    pub lat: f64,
    pub lng: f64,
    pub captured_at: DateTime<Utc>,
    pub accuracy_m: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LocationSample {
    pub lat: f64,
    pub lng: f64,
    pub captured_at: DateTime<Utc>,
    pub accuracy_m: f64,
}

impl From<LocationSampleBody> for LocationSample {
    fn from(body: LocationSampleBody) -> Self {
        Self {
            lat: body.lat,
            lng: body.lng,
            captured_at: body.captured_at,
            accuracy_m: body.accuracy_m,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct SampleLimits {
    pub max_accuracy_m: f64,
    pub max_speed_mps: f64,
    pub jump_distance_floor_m: f64,
    pub max_sample_age: Duration,
    pub max_future_skew: Duration,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AcceptedBatch {
    pub latest: LocationSample,
    pub accepted: usize,
}

/// Drop samples that are too old. Reject non-finite coordinates, bad accuracy,
/// and timestamps too far in the future.
pub fn screen_samples(
    samples: &[LocationSample],
    now: DateTime<Utc>,
    limits: &SampleLimits,
) -> Result<Vec<LocationSample>, AppError> {
    let mut kept = Vec::with_capacity(samples.len());
    for sample in samples {
        match classify(sample, now, limits)? {
            Class::Keep => kept.push(sample.clone()),
            Class::DropOld => {}
        }
    }
    if kept.is_empty() {
        return Err(AppError::StaleSample(
            "sample is older than the accepted window".into(),
        ));
    }
    Ok(kept)
}

/// Keep samples strictly newer than the last accepted point. Reject the whole
/// batch when a step exceeds the jump ceiling. Write nothing on that error.
pub fn select_accepted(
    stored: Option<&LocationSample>,
    samples: &[LocationSample],
    limits: &SampleLimits,
) -> Result<AcceptedBatch, AppError> {
    let mut ordered = samples.to_vec();
    ordered.sort_by(|left, right| {
        left.captured_at
            .cmp(&right.captured_at)
            .then(left.lng.total_cmp(&right.lng))
            .then(left.lat.total_cmp(&right.lat))
    });
    let mut cursor = stored.cloned();
    let mut accepted = 0usize;
    let mut latest = None;
    for sample in ordered {
        if let Some(previous) = &cursor {
            if sample.captured_at <= previous.captured_at {
                continue;
            }
            if implausible_jump(previous, &sample, limits) {
                return Err(AppError::ImplausibleJump(
                    "sample moved faster than a doctor can travel".into(),
                ));
            }
        }
        cursor = Some(sample.clone());
        latest = Some(sample);
        accepted += 1;
    }
    match latest {
        Some(latest) => Ok(AcceptedBatch { latest, accepted }),
        None => {
            // Start seeds Redis with the same GPS fix the watch immediately re-sends.
            // That duplicate timestamp is not a stale regression.
            if let Some(previous) = stored {
                let newest_in_batch = samples.iter().map(|sample| sample.captured_at).max();
                if newest_in_batch == Some(previous.captured_at) {
                    return Ok(AcceptedBatch {
                        latest: previous.clone(),
                        accepted: 0,
                    });
                }
            }
            Err(AppError::StaleSample(
                "sample is older than the last accepted point".into(),
            ))
        }
    }
}

pub fn haversine_m(lat1: f64, lng1: f64, lat2: f64, lng2: f64) -> f64 {
    const EARTH_RADIUS_M: f64 = 6_371_000.0;
    let phi1 = lat1.to_radians();
    let phi2 = lat2.to_radians();
    let d_phi = (lat2 - lat1).to_radians();
    let d_lambda = (lng2 - lng1).to_radians();
    let a = (d_phi / 2.0).sin().powi(2)
        + phi1.cos() * phi2.cos() * (d_lambda / 2.0).sin().powi(2);
    let c = 2.0 * a.sqrt().atan2((1.0 - a).sqrt());
    EARTH_RADIUS_M * c
}

fn classify(
    sample: &LocationSample,
    now: DateTime<Utc>,
    limits: &SampleLimits,
) -> Result<Class, AppError> {
    if !sample.lat.is_finite() || !sample.lng.is_finite() {
        return Err(AppError::InvalidRequest(
            "coordinates must be finite".into(),
        ));
    }
    if !(-90.0..=90.0).contains(&sample.lat) || !(-180.0..=180.0).contains(&sample.lng) {
        return Err(AppError::InvalidRequest(
            "coordinates are out of range".into(),
        ));
    }
    if !sample.accuracy_m.is_finite() {
        return Err(AppError::InvalidRequest(
            "accuracy_m must be finite".into(),
        ));
    }
    if sample.accuracy_m < 0.0 {
        return Err(AppError::InvalidRequest(
            "accuracy_m must be zero or positive".into(),
        ));
    }
    if sample.accuracy_m > limits.max_accuracy_m {
        return Err(AppError::AccuracyExceeded(format!(
            "accuracy_m is worse than {} meters",
            limits.max_accuracy_m
        )));
    }
    if sample.captured_at > now + limits.max_future_skew {
        return Err(AppError::InvalidRequest(
            "captured_at is in the future".into(),
        ));
    }
    if now - sample.captured_at > limits.max_sample_age {
        return Ok(Class::DropOld);
    }
    Ok(Class::Keep)
}

fn implausible_jump(previous: &LocationSample, next: &LocationSample, limits: &SampleLimits) -> bool {
    let elapsed_ms = next
        .captured_at
        .signed_duration_since(previous.captured_at)
        .num_milliseconds();
    if elapsed_ms <= 0 {
        return false;
    }
    let elapsed_sec = elapsed_ms as f64 / 1000.0;
    let distance = haversine_m(previous.lat, previous.lng, next.lat, next.lng);
    distance > limits.jump_distance_floor_m && distance / elapsed_sec > limits.max_speed_mps
}

enum Class {
    Keep,
    DropOld,
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn limits() -> SampleLimits {
        SampleLimits {
            max_accuracy_m: 100.0,
            max_speed_mps: 55.0,
            jump_distance_floor_m: 500.0,
            max_sample_age: Duration::seconds(120),
            max_future_skew: Duration::seconds(30),
        }
    }

    fn sample(lat: f64, lng: f64, at: DateTime<Utc>) -> LocationSample {
        LocationSample {
            lat,
            lng,
            captured_at: at,
            accuracy_m: 15.0,
        }
    }

    fn now() -> DateTime<Utc> {
        "2026-12-03T10:00:00Z".parse().expect("time")
    }

    #[test]
    fn rejects_non_finite_coordinates_and_bad_accuracy() {
        let mut bad = sample(12.97, 77.59, now());
        bad.lat = f64::NAN;
        assert!(matches!(
            screen_samples(&[bad], now(), &limits()),
            Err(AppError::InvalidRequest(_))
        ));
        let mut coarse = sample(12.97, 77.59, now());
        coarse.accuracy_m = 100.0;
        assert!(screen_samples(&[coarse], now(), &limits()).is_ok());
        let mut worse = sample(12.97, 77.59, now());
        worse.accuracy_m = 100.1;
        assert!(matches!(
            screen_samples(&[worse], now(), &limits()),
            Err(AppError::AccuracyExceeded(_))
        ));
    }

    #[test]
    fn rejects_samples_older_than_the_last_accepted_point() {
        let stored = sample(12.97, 77.59, now() - Duration::seconds(20));
        let older = sample(12.9701, 77.5901, now() - Duration::seconds(30));
        let err = select_accepted(Some(&stored), &[older], &limits()).expect_err("stale");
        assert!(matches!(err, AppError::StaleSample(_)));
    }

    #[test]
    fn accepts_an_idempotent_batch_at_the_same_timestamp_as_stored() {
        let at = now() - Duration::seconds(5);
        let stored = sample(12.97, 77.59, at);
        let duplicate = sample(12.97, 77.59, at);
        let accepted = select_accepted(Some(&stored), &[duplicate], &limits()).expect("duplicate");
        assert_eq!(accepted.accepted, 0);
        assert_eq!(accepted.latest.captured_at, at);
    }

    #[test]
    fn keeps_a_newer_point_and_drops_an_older_one_in_the_same_batch() {
        let stored = sample(12.97, 77.59, now() - Duration::seconds(30));
        let older = sample(12.9701, 77.5901, now() - Duration::seconds(40));
        let newer = sample(12.971, 77.591, now() - Duration::seconds(5));
        let accepted = select_accepted(Some(&stored), &[older, newer.clone()], &limits())
            .expect("accepted");
        assert_eq!(accepted.accepted, 1);
        assert_eq!(accepted.latest.captured_at, newer.captured_at);
    }

    #[test]
    fn a_sample_between_presence_ttl_and_max_age_stays_in_the_jump_filter() {
        let aged = sample(12.97, 77.59, now() - Duration::seconds(100));
        let kept = screen_samples(&[aged], now(), &limits()).expect("within 120s");
        assert_eq!(kept.len(), 1);
        let stored = sample(12.97, 77.59, now() - Duration::seconds(110));
        let jumped = sample(13.2, 77.59, now() - Duration::seconds(100));
        let err = select_accepted(Some(&stored), &[jumped], &limits()).expect_err("jump");
        assert!(matches!(err, AppError::ImplausibleJump(_)));
        let mut coarse = sample(12.97, 77.59, now() - Duration::seconds(100));
        coarse.accuracy_m = 100.1;
        assert!(matches!(
            screen_samples(&[coarse], now(), &limits()),
            Err(AppError::AccuracyExceeded(_))
        ));
    }

    #[test]
    fn rejects_an_implausible_jump() {
        let stored = sample(12.97, 77.59, now() - Duration::seconds(10));
        let jumped = sample(13.2, 77.59, now() - Duration::seconds(5));
        let err = select_accepted(Some(&stored), &[jumped], &limits()).expect_err("jump");
        assert!(matches!(err, AppError::ImplausibleJump(_)));
    }

    #[test]
    fn allows_city_speed_movement() {
        let stored = sample(12.97, 77.59, now() - Duration::seconds(60));
        let moved = sample(12.975, 77.595, now() - Duration::seconds(5));
        let accepted = select_accepted(Some(&stored), &[moved], &limits()).expect("move");
        assert_eq!(accepted.accepted, 1);
    }

    #[test]
    fn body_rejects_a_doctor_id() {
        let raw = r#"{"lat":12.97,"lng":77.59,"captured_at":"2026-12-03T10:00:00Z","accuracy_m":5.0,"doctor_id":"11111111-1111-4111-8111-111111111111"}"#;
        assert!(serde_json::from_str::<LocationSampleBody>(raw).is_err());
    }

    #[test]
    fn identical_points_have_zero_distance() {
        assert!(haversine_m(12.97, 77.59, 12.97, 77.59) < 0.001);
    }
}
