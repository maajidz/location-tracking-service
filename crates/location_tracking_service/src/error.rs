// Copyright 2022-23, Juspay India Pvt Ltd
// Adapted for DrHouse. SPDX-License-Identifier: AGPL-3.0-or-later

use actix_web::{
    http::{header::ContentType, StatusCode},
    HttpResponse, ResponseError,
};
use serde::Serialize;

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("A location session is required")]
    Unauthorized,
    #[error("Location session is invalid")]
    InvalidToken,
    #[error("Location session has expired")]
    TokenExpired,
    #[error("{0}")]
    InvalidRequest(String),
    #[error("{0}")]
    StaleSample(String),
    #[error("{0}")]
    ImplausibleJump(String),
    #[error("{0}")]
    AccuracyExceeded(String),
    #[error("Doctor location update limit exceeded")]
    OverLimit,
    #[error("Location update is already in progress")]
    Busy,
    #[error("Payload is too large")]
    PayloadTooLarge,
    #[error("Request timed out")]
    RequestTimeout,
    #[error("internal error")]
    Internal,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: ErrorDetail,
}

#[derive(Debug, Serialize)]
struct ErrorDetail {
    code: &'static str,
    message: String,
}

impl AppError {
    fn code(&self) -> &'static str {
        match self {
            AppError::Unauthorized => "unauthorized",
            AppError::InvalidToken => "invalid_token",
            AppError::TokenExpired => "token_expired",
            AppError::InvalidRequest(_) => "invalid_request",
            AppError::StaleSample(_) => "stale_sample",
            AppError::ImplausibleJump(_) => "implausible_jump",
            AppError::AccuracyExceeded(_) => "accuracy_exceeded",
            AppError::OverLimit => "over_limit",
            AppError::Busy => "busy",
            AppError::PayloadTooLarge => "payload_too_large",
            AppError::RequestTimeout => "request_timeout",
            AppError::Internal => "internal",
        }
    }

    fn client_message(&self) -> String {
        match self {
            AppError::Internal => "Something went wrong".to_string(),
            other => other.to_string(),
        }
    }
}

impl ResponseError for AppError {
    fn status_code(&self) -> StatusCode {
        match self {
            AppError::Unauthorized | AppError::InvalidToken | AppError::TokenExpired => {
                StatusCode::UNAUTHORIZED
            }
            AppError::InvalidRequest(_) | AppError::AccuracyExceeded(_) => StatusCode::BAD_REQUEST,
            AppError::StaleSample(_) | AppError::ImplausibleJump(_) => {
                StatusCode::UNPROCESSABLE_ENTITY
            }
            AppError::OverLimit | AppError::Busy => StatusCode::TOO_MANY_REQUESTS,
            AppError::PayloadTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            AppError::RequestTimeout => StatusCode::REQUEST_TIMEOUT,
            AppError::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn error_response(&self) -> HttpResponse {
        if matches!(self, AppError::Internal) {
            tracing::error!(code = self.code(), "location request failed");
        }
        let body = ErrorBody {
            error: ErrorDetail {
                code: self.code(),
                message: self.client_message(),
            },
        };
        HttpResponse::build(self.status_code())
            .insert_header(ContentType::json())
            .json(body)
    }
}

pub fn redis_err(err: redis::RedisError) -> AppError {
    tracing::error!(error = %err, "redis command failed");
    AppError::Internal
}
