// Copyright 2022-23, Juspay India Pvt Ltd
// Adapted for DrHouse. SPDX-License-Identifier: AGPL-3.0-or-later

use actix_web::{get, web, HttpResponse};
use serde::Serialize;

use crate::error::AppError;
use crate::redis_store;
use crate::state::AppState;

#[derive(Serialize)]
struct HealthBody<'a> {
    status: &'a str,
    service: &'a str,
}

#[get("/health")]
pub async fn health(state: web::Data<AppState>) -> Result<HttpResponse, AppError> {
    ready(&state).await
}

#[get("/healthcheck")]
pub async fn healthcheck(state: web::Data<AppState>) -> Result<HttpResponse, AppError> {
    ready(&state).await
}

async fn ready(state: &AppState) -> Result<HttpResponse, AppError> {
    let mut conn = state.redis.clone();
    redis_store::ping(&mut conn).await?;
    Ok(HttpResponse::Ok().json(HealthBody {
        status: "ok",
        service: "drhouse-location",
    }))
}
