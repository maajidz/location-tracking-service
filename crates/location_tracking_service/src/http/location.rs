// Copyright 2022-23, Juspay India Pvt Ltd
// Adapted for DrHouse. SPDX-License-Identifier: AGPL-3.0-or-later

use std::time::Duration;

use actix_web::{
    http::header,
    post,
    web::{self, Data},
    HttpRequest, HttpResponse,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::auth::{parse_bearer, resolve_location_session, service_tokens_match, IngestMode};
use crate::error::AppError;
use crate::http::body::read_json_body;
use crate::ingest::ingest_samples;
use crate::visit_track::ingest_visit_samples;
use crate::state::AppState;
use crate::validate::{LocationSample, LocationSampleBody};

#[derive(Serialize)]
struct LocationAccepted {
    accepted: usize,
}

/// `POST /v1/location`
///
/// `Authorization: Bearer <location-session JWT>`
///
/// Body is a JSON array of `{ lat, lng, captured_at, accuracy_m }`.
/// `captured_at` is RFC3339. The doctor id comes from the session `sub`.
#[post("/v1/location")]
pub async fn post_location(
    state: Data<AppState>,
    request: HttpRequest,
    payload: web::Payload,
) -> Result<HttpResponse, AppError> {
    let header = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok());
    let token = parse_bearer(header)?;
    let mut conn = state.redis.clone();
    let session = resolve_location_session(
        &mut conn,
        &token,
        &state.location_session_secret,
        Utc::now(),
        Duration::from_secs(state.settings.location_session_max_ttl_sec),
    )
    .await?;
    let samples: Vec<LocationSampleBody> =
        read_json_body(payload, state.settings.max_body_bytes).await?;
    if samples.is_empty() {
        return Err(AppError::InvalidRequest("batch is empty".into()));
    }
    if samples.len() > state.settings.max_batch_samples {
        return Err(AppError::InvalidRequest(format!(
            "batch is larger than {} samples",
            state.settings.max_batch_samples
        )));
    }
    let samples = samples.into_iter().map(LocationSample::from).collect();
    let accepted = match session.ingest_mode {
        IngestMode::Visit => {
            let booking_id = session.visit_booking_id.ok_or(AppError::Unauthorized)?;
            ingest_visit_samples(&state, session.doctor_id, booking_id, samples).await?
        }
        IngestMode::Matching => ingest_samples(&state, session.doctor_id, samples).await?,
    };
    Ok(HttpResponse::Ok().json(LocationAccepted { accepted }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InternalLocationBody {
    doctor_id: Uuid,
    lat: f64,
    lng: f64,
    captured_at: chrono::DateTime<Utc>,
    accuracy_m: f64,
}

/// `POST /internal/v1/doctors/location`
///
/// Service credential. One sample, same ingest as a phone batch, so Start
/// seeds Redis even when the device batch is lost.
#[post("/internal/v1/doctors/location")]
pub async fn post_internal_location(
    state: Data<AppState>,
    request: HttpRequest,
    payload: web::Payload,
) -> Result<HttpResponse, AppError> {
    let header = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok());
    let token = parse_bearer(header)?;
    if !service_tokens_match(&token, &state.internal_service_token) {
        return Err(AppError::InvalidToken);
    }
    let body: InternalLocationBody = read_json_body(payload, state.settings.max_body_bytes).await?;
    let sample = LocationSample::from(LocationSampleBody {
        lat: body.lat,
        lng: body.lng,
        captured_at: body.captured_at,
        accuracy_m: body.accuracy_m,
    });
    let accepted = ingest_samples(&state, body.doctor_id, vec![sample]).await?;
    Ok(HttpResponse::Ok().json(LocationAccepted { accepted }))
}
