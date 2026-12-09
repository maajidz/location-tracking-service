/*  Copyright 2022-23, Juspay India Pvt Ltd
    This program is free software: you can redistribute it and/or modify it under the terms of the GNU Affero General Public License
    as published by the Free Software Foundation, either version 3 of the License, or (at your option) any later version. This program
    is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY
    or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License for more details. You should have received a copy of
    the GNU Affero General Public License along with this program. If not, see <https://www.gnu.org/licenses/>.
*/

use actix_web::{
    http::header,
    post,
    web::{self, Data},
    HttpRequest, HttpResponse,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::auth::{parse_bearer, service_tokens_match};
use crate::error::AppError;
use crate::http::body::read_json_body;
use crate::redis_store::{self, NearbyDoctor};
use crate::state::AppState;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NearbyBody {
    lat: f64,
    lng: f64,
    radius_m: f64,
    #[serde(default)]
    limit: Option<u32>,
}

#[derive(Serialize)]
struct NearbyResponse {
    doctors: Vec<NearbyHit>,
}

#[derive(Serialize)]
struct NearbyHit {
    doctor_id: Uuid,
    distance_m: f64,
}

/// `POST /internal/v1/doctors/nearby`
///
/// `Authorization: Bearer ${INTERNAL_SERVICE_CREDENTIAL}`
///
/// Returns doctors who still have a presence key, closest first, with
/// distance in meters. `limit` is honored and capped at `nearby_max_limit`.
/// An omitted `limit` uses `nearby_default_limit` (50 in the dev config).
/// Members whose presence key is missing are removed from the single GEO key.
/// Search continues until that many live doctors are collected or 1000
/// members have been examined.
#[post("/internal/v1/doctors/nearby")]
pub async fn nearby_doctors(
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
    let body: NearbyBody = read_json_body(payload, state.settings.max_body_bytes).await?;
    if !body.lat.is_finite()
        || !body.lng.is_finite()
        || !(-90.0..=90.0).contains(&body.lat)
        || !(-180.0..=180.0).contains(&body.lng)
    {
        return Err(AppError::InvalidRequest(
            "coordinates must be finite and in range".into(),
        ));
    }
    if !body.radius_m.is_finite()
        || body.radius_m <= 0.0
        || body.radius_m > state.settings.nearby_max_radius_m
    {
        return Err(AppError::InvalidRequest(
            "radius_m is outside the allowed range".into(),
        ));
    }
    let limit = resolve_nearby_limit(
        body.limit,
        state.settings.nearby_default_limit,
        state.settings.nearby_max_limit,
    );
    let limit = usize::try_from(limit).map_err(|_| AppError::Internal)?;
    let fetch_cap = usize::try_from(state.settings.nearby_fetch_cap).map_err(|_| AppError::Internal)?;
    let mut conn = state.redis.clone();
    let doctors = redis_store::search_nearby(
        &mut conn,
        body.lng,
        body.lat,
        body.radius_m,
        limit,
        fetch_cap,
    )
    .await?;
    Ok(HttpResponse::Ok().json(NearbyResponse {
        doctors: doctors.into_iter().map(hit).collect(),
    }))
}

fn hit(doctor: NearbyDoctor) -> NearbyHit {
    NearbyHit {
        doctor_id: doctor.doctor_id,
        distance_m: doctor.distance_m,
    }
}

/// Honor a requested page size. An omitted limit uses the dev default (50).
/// The result is always at least 1 and at most `max_limit` (50 in dev).
fn resolve_nearby_limit(requested: Option<u32>, default_limit: u32, max_limit: u32) -> u32 {
    let cap = max_limit.max(1);
    requested.unwrap_or(default_limit).clamp(1, cap)
}

#[cfg(test)]
mod tests {
    use super::resolve_nearby_limit;

    #[test]
    fn omitted_limit_defaults_to_50_and_a_request_is_capped_at_50() {
        assert_eq!(resolve_nearby_limit(None, 50, 50), 50);
        assert_eq!(resolve_nearby_limit(Some(50), 50, 50), 50);
        assert_eq!(resolve_nearby_limit(Some(80), 50, 50), 50);
        assert_eq!(resolve_nearby_limit(Some(1), 50, 50), 1);
        assert_eq!(resolve_nearby_limit(Some(0), 50, 50), 1);
    }
}
