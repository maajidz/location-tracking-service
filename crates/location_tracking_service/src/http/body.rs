// Copyright 2022-23, Juspay India Pvt Ltd
// Adapted for DrHouse. SPDX-License-Identifier: AGPL-3.0-or-later

use actix_web::{error::PayloadError, web};
use futures_util::StreamExt;
use serde::de::DeserializeOwned;

use crate::error::AppError;

pub async fn read_json_body<T: DeserializeOwned>(
    mut payload: web::Payload,
    limit: usize,
) -> Result<T, AppError> {
    let mut body = web::BytesMut::new();
    while let Some(chunk) = payload.next().await {
        match chunk {
            Ok(chunk) => {
                if body.len().saturating_add(chunk.len()) > limit {
                    return Err(AppError::PayloadTooLarge);
                }
                body.extend_from_slice(&chunk);
            }
            Err(PayloadError::Overflow) => return Err(AppError::PayloadTooLarge),
            Err(err) => {
                tracing::debug!(error = %err, "request body could not be read");
                return Err(AppError::InvalidRequest(
                    "request body could not be read".into(),
                ));
            }
        }
    }
    if body.is_empty() {
        return Err(AppError::InvalidRequest("request body is required".into()));
    }
    serde_json::from_slice(&body).map_err(|err| AppError::InvalidRequest(err.to_string()))
}
