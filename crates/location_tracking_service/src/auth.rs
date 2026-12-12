// Copyright 2022-23, Juspay India Pvt Ltd
// Adapted for DrHouse. SPDX-License-Identifier: AGPL-3.0-or-later

//! DrHouse location-session credentials.
//!
//! The doctor app presents an HS256 JWT minted by the DrHouse API with
//! `REALTIME_SESSION_SECRET`. This process must be given that same secret.
//!
//! ```text
//! aud: "location"
//! purpose: "location_ingest"
//! sub: <doctors.id UUID>
//! iat: unix seconds
//! exp: unix seconds
//! ```
//!
//! Notification sessions use the same secret with audience `notification` and
//! purpose `notification_stream`. This service rejects those. A patient
//! GoTrue JWT is signed by Supabase and fails this HMAC check.
//! The doctor id is taken from `sub`. A doctor id in the request body is not
//! a credential.
//!
//! The verified mapping is cached in Redis only until `exp`.

use std::time::Duration;

use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine;
use chrono::{DateTime, TimeZone, Utc};
use hmac::{Hmac, Mac};
use redis::aio::ConnectionManager;
use serde_json::Value;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use uuid::Uuid;

use crate::error::{redis_err, AppError};
use crate::redis_store::session_cache_key;

/// Audience of a doctor location session minted by the API.
pub const LOCATION_SESSION_AUDIENCE: &str = "location";

/// Purpose of a doctor location session minted by the API.
pub const LOCATION_SESSION_PURPOSE: &str = "location_ingest";

/// Audience of a doctor notification session. Rejected by this service.
pub const NOTIFICATION_SESSION_AUDIENCE: &str = "notification";

const CLOCK_SKEW_SEC: i64 = 30;
const MAX_BEARER_LEN: usize = 8192;
const MAX_SERVICE_TOKEN_LEN: usize = 512;

type HmacSha256 = Hmac<Sha256>;

/// How `POST /v1/location` routes a batch after JWT verification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestMode {
    Matching,
    Visit,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedSession {
    pub doctor_id: Uuid,
    pub expires_at_unix: i64,
    pub ingest_mode: IngestMode,
    pub visit_booking_id: Option<Uuid>,
}

pub fn parse_bearer(header: Option<&str>) -> Result<String, AppError> {
    let header = header.ok_or(AppError::Unauthorized)?;
    let (scheme, token) = header
        .split_once(' ')
        .ok_or(AppError::InvalidToken)?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return Err(AppError::InvalidToken);
    }
    if token.is_empty()
        || token.len() > MAX_BEARER_LEN
        || token.bytes().any(|byte| byte.is_ascii_whitespace())
    {
        return Err(AppError::InvalidToken);
    }
    Ok(token.to_string())
}

/// Constant-time compare of the internal service credential.
pub fn service_tokens_match(presented: &str, expected: &str) -> bool {
    if presented.len() > MAX_SERVICE_TOKEN_LEN || expected.len() > MAX_SERVICE_TOKEN_LEN {
        return false;
    }
    let left = Sha256::digest(presented.as_bytes());
    let right = Sha256::digest(expected.as_bytes());
    bool::from(left.as_slice().ct_eq(right.as_slice()))
}

pub fn verify_location_session(
    token: &str,
    secret: &str,
    now: DateTime<Utc>,
    max_ttl: Duration,
) -> Result<VerifiedSession, AppError> {
    let (header_b64, payload_b64, signature_b64) = split_jwt(token)?;
    let header = decode_json(header_b64)?;
    let alg = header.get("alg").and_then(Value::as_str).unwrap_or("");
    if alg != "HS256" || header.get("crit").is_some() {
        tracing::debug!(reason = "header", "rejected location session");
        return Err(AppError::InvalidToken);
    }
    let signing_input = format!("{header_b64}.{payload_b64}");
    let expected = hmac_sha256(secret.as_bytes(), signing_input.as_bytes())?;
    let presented = b64_decode(signature_b64).ok_or(AppError::InvalidToken)?;
    if !mac_matches(&expected, &presented) {
        tracing::debug!(reason = "signature", "rejected location session");
        return Err(AppError::InvalidToken);
    }

    let payload = decode_json(payload_b64)?;
    let aud = payload.get("aud").and_then(Value::as_str).unwrap_or("");
    if aud != LOCATION_SESSION_AUDIENCE {
        tracing::debug!(reason = "audience", "rejected location session");
        return Err(AppError::InvalidToken);
    }
    let purpose = payload.get("purpose").and_then(Value::as_str).unwrap_or("");
    if purpose != LOCATION_SESSION_PURPOSE {
        tracing::debug!(reason = "purpose", "rejected location session");
        return Err(AppError::InvalidToken);
    }
    let sub = payload
        .get("sub")
        .and_then(Value::as_str)
        .ok_or(AppError::InvalidToken)?;
    let doctor_id = Uuid::parse_str(sub).map_err(|_| AppError::InvalidToken)?;
    if doctor_id.is_nil() {
        return Err(AppError::InvalidToken);
    }
    if let Some(doctor_claim) = payload.get("doctor_id").and_then(Value::as_str) {
        if doctor_claim != doctor_id.to_string() {
            return Err(AppError::InvalidToken);
        }
    }
    let exp = payload
        .get("exp")
        .and_then(json_i64)
        .ok_or(AppError::InvalidToken)?;
    let now_ts = now.timestamp();
    if let Some(nbf) = payload.get("nbf").and_then(json_i64) {
        if now_ts + CLOCK_SKEW_SEC < nbf {
            return Err(AppError::InvalidToken);
        }
    }
    if now_ts >= exp {
        return Err(AppError::TokenExpired);
    }
    // The API mints `exp = now + 900`, and this process allows the same maximum.
    // A clock up to `CLOCK_SKEW_SEC` behind the API must still accept that token.
    let max_ttl_sec = i64::try_from(max_ttl.as_secs()).unwrap_or(i64::MAX);
    if exp.saturating_sub(now_ts) > max_ttl_sec.saturating_add(CLOCK_SKEW_SEC) {
        tracing::debug!(reason = "lifetime", "rejected location session");
        return Err(AppError::InvalidToken);
    }
    let ingest_mode = match payload.get("ingest_mode").and_then(Value::as_str) {
        None | Some("matching") => IngestMode::Matching,
        Some("visit") => IngestMode::Visit,
        Some(_) => {
            tracing::debug!(reason = "ingest_mode", "rejected location session");
            return Err(AppError::InvalidToken);
        }
    };
    let visit_booking_id = match payload.get("visit_booking_id") {
        None => None,
        Some(value) => {
            let raw = value.as_str().ok_or(AppError::InvalidToken)?;
            let id = Uuid::parse_str(raw).map_err(|_| AppError::InvalidToken)?;
            if id.is_nil() {
                return Err(AppError::InvalidToken);
            }
            Some(id)
        }
    };
    match ingest_mode {
        IngestMode::Visit => {
            if visit_booking_id.is_none() {
                tracing::debug!(reason = "visit_booking_id", "rejected visit location session");
                return Err(AppError::Unauthorized);
            }
        }
        IngestMode::Matching => {
            if visit_booking_id.is_some() {
                tracing::debug!(reason = "visit_booking_id", "rejected matching location session");
                return Err(AppError::InvalidToken);
            }
        }
    }
    Ok(VerifiedSession {
        doctor_id,
        expires_at_unix: exp,
        ingest_mode,
        visit_booking_id,
    })
}

/// Verify the JWT, then cache `token -> doctors.id` until the token's own exp.
pub async fn resolve_location_session(
    conn: &mut ConnectionManager,
    token: &str,
    secret: &str,
    now: DateTime<Utc>,
    max_ttl: Duration,
) -> Result<VerifiedSession, AppError> {
    let verified = verify_location_session(token, secret, now, max_ttl)?;
    let ttl = verified.expires_at_unix.saturating_sub(now.timestamp());
    if ttl < 1 {
        return Err(AppError::TokenExpired);
    }
    let ttl = u64::try_from(ttl).unwrap_or(1);
    let key = session_cache_key(&sha256_hex(token.as_bytes()));
    let cached: Option<String> = redis::cmd("GET")
        .arg(&key)
        .query_async(conn)
        .await
        .map_err(redis_err)?;
    let doctor_id = verified.doctor_id.to_string();
    if let Some(existing) = cached {
        if existing != doctor_id {
            let _: Result<i64, _> = redis::cmd("DEL").arg(&key).query_async(conn).await;
            tracing::error!("location session cache did not match the verified doctor");
            return Err(AppError::InvalidToken);
        }
    }
    let _: String = redis::cmd("SET")
        .arg(&key)
        .arg(&doctor_id)
        .arg("EX")
        .arg(ttl)
        .query_async(conn)
        .await
        .map_err(redis_err)?;
    Ok(verified)
}

/// Same as [`resolve_location_session`], returning only the doctor id (matching path).
pub async fn resolve_doctor_id(
    conn: &mut ConnectionManager,
    token: &str,
    secret: &str,
    now: DateTime<Utc>,
    max_ttl: Duration,
) -> Result<Uuid, AppError> {
    Ok(resolve_location_session(conn, token, secret, now, max_ttl)
        .await?
        .doctor_id)
}

fn split_jwt(token: &str) -> Result<(&str, &str, &str), AppError> {
    let mut parts = token.split('.');
    let header = parts.next().ok_or(AppError::InvalidToken)?;
    let payload = parts.next().ok_or(AppError::InvalidToken)?;
    let signature = parts.next().ok_or(AppError::InvalidToken)?;
    if parts.next().is_some() || header.is_empty() || payload.is_empty() || signature.is_empty() {
        return Err(AppError::InvalidToken);
    }
    Ok((header, payload, signature))
}

fn decode_json(part: &str) -> Result<Value, AppError> {
    let bytes = b64_decode(part).ok_or(AppError::InvalidToken)?;
    serde_json::from_slice(&bytes).map_err(|_| AppError::InvalidToken)
}

fn b64_decode(input: &str) -> Option<Vec<u8>> {
    URL_SAFE_NO_PAD
        .decode(input)
        .ok()
        .or_else(|| URL_SAFE.decode(input).ok())
}

fn hmac_sha256(secret: &[u8], data: &[u8]) -> Result<[u8; 32], AppError> {
    let mut mac = HmacSha256::new_from_slice(secret).map_err(|_| {
        tracing::error!("location session secret was rejected by hmac");
        AppError::Internal
    })?;
    mac.update(data);
    let bytes = mac.finalize().into_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(&bytes);
    Ok(out)
}

fn mac_matches(expected: &[u8], presented: &[u8]) -> bool {
    if presented.len() != expected.len() {
        let _ = expected.ct_eq(expected);
        return false;
    }
    bool::from(expected.ct_eq(presented))
}

fn json_i64(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|number| i64::try_from(number).ok()))
        .or_else(|| {
            let number = value.as_f64()?;
            if number.fract() == 0.0 && number >= i64::MIN as f64 && number <= i64::MAX as f64 {
                Some(number as i64)
            } else {
                None
            }
        })
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex_encode(Sha256::digest(bytes).as_slice())
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    const SECRET: &str = "location-session-test-secret";
    const DOCTOR: &str = "11111111-1111-4111-8111-111111111111";
    /// Hono `sign()` of `{ sub, aud: "location", purpose: "location_ingest", iat, exp }`
    /// with `location-session-test-secret`. Same claim order as `issueRealtimeSession`.
    const HONO_TOKEN: &str = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMTExMTExMS0xMTExLTQxMTEtODExMS0xMTExMTExMTExMTEiLCJhdWQiOiJsb2NhdGlvbiIsInB1cnBvc2UiOiJsb2NhdGlvbl9pbmdlc3QiLCJpYXQiOjE5OTk5OTk4ODAsImV4cCI6MjAwMDAwMDAwMH0.9hgorYe1x--SgJOO4UnaODqTWTg45Z3GBNFxfGV87WA";
    /// Same secret and subject, notification audience and purpose.
    const NOTIFICATION_TOKEN: &str = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMTExMTExMS0xMTExLTQxMTEtODExMS0xMTExMTExMTExMTEiLCJhdWQiOiJub3RpZmljYXRpb24iLCJwdXJwb3NlIjoibm90aWZpY2F0aW9uX3N0cmVhbSIsImlhdCI6MTk5OTk5OTg4MCwiZXhwIjoyMDAwMDAwMDAwfQ.ZIFhfDd8sHQczT5-txb5HwOUXG7vBSvxbLXh1mFjQGg";
    /// Location audience with the notification purpose. Must not ingest.
    const WRONG_PURPOSE_TOKEN: &str = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMTExMTExMS0xMTExLTQxMTEtODExMS0xMTExMTExMTExMTEiLCJhdWQiOiJsb2NhdGlvbiIsInB1cnBvc2UiOiJub3RpZmljYXRpb25fc3RyZWFtIiwiaWF0IjoxOTk5OTk5ODgwLCJleHAiOjIwMDAwMDAwMDB9.ZQkTYHxz306z5FdtJIWxkYxoknJKF65z_pXaLGkqf6U";

    fn at(unix: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(unix, 0).single().expect("timestamp")
    }

    #[test]
    fn accepts_a_hono_location_session() {
        let session = verify_location_session(
            HONO_TOKEN,
            SECRET,
            at(2_000_000_000 - 120),
            Duration::from_secs(900),
        )
        .expect("valid");
        assert_eq!(session.doctor_id.to_string(), DOCTOR);
    }

    #[test]
    fn rejects_the_notification_audience() {
        let err = verify_location_session(
            NOTIFICATION_TOKEN,
            SECRET,
            at(2_000_000_000 - 120),
            Duration::from_secs(900),
        )
        .expect_err("audience");
        assert!(matches!(err, AppError::InvalidToken));
        assert_ne!(LOCATION_SESSION_AUDIENCE, NOTIFICATION_SESSION_AUDIENCE);
        assert_eq!(LOCATION_SESSION_PURPOSE, "location_ingest");
    }

    #[test]
    fn rejects_a_location_audience_with_the_wrong_purpose() {
        let err = verify_location_session(
            WRONG_PURPOSE_TOKEN,
            SECRET,
            at(2_000_000_000 - 120),
            Duration::from_secs(900),
        )
        .expect_err("purpose");
        assert!(matches!(err, AppError::InvalidToken));
    }

    #[test]
    fn accepts_the_backend_ttl_within_clock_skew() {
        let session = verify_location_session(
            HONO_TOKEN,
            SECRET,
            at(2_000_000_000 - 900 - CLOCK_SKEW_SEC),
            Duration::from_secs(900),
        )
        .expect("skew");
        assert_eq!(session.doctor_id.to_string(), DOCTOR);
        let err = verify_location_session(
            HONO_TOKEN,
            SECRET,
            at(2_000_000_000 - 900 - CLOCK_SKEW_SEC - 1),
            Duration::from_secs(900),
        )
        .expect_err("beyond skew");
        assert!(matches!(err, AppError::InvalidToken));
    }

    #[test]
    fn rejects_a_tampered_signature() {
        let mut chars: Vec<u8> = HONO_TOKEN.bytes().collect();
        let last = chars.len() - 1;
        chars[last] = if chars[last] == b'A' { b'B' } else { b'A' };
        let token = String::from_utf8(chars).expect("ascii");
        let err = verify_location_session(
            &token,
            SECRET,
            at(2_000_000_000 - 120),
            Duration::from_secs(900),
        )
        .expect_err("tamper");
        assert!(matches!(err, AppError::InvalidToken));
    }

    #[test]
    fn rejects_an_expired_session() {
        let err = verify_location_session(
            HONO_TOKEN,
            SECRET,
            at(2_000_000_000 + 120),
            Duration::from_secs(900),
        )
        .expect_err("expired");
        assert!(matches!(err, AppError::TokenExpired));
    }

    #[test]
    fn rejects_a_session_that_lives_too_long() {
        let err = verify_location_session(
            HONO_TOKEN,
            SECRET,
            at(2_000_000_000 - 5_000),
            Duration::from_secs(900),
        )
        .expect_err("ttl");
        assert!(matches!(err, AppError::InvalidToken));
    }

    #[test]
    fn rejects_alg_none() {
        let token = format!(
            "{}.{}",
            base64_part(br#"{"alg":"none","typ":"JWT"}"#),
            HONO_TOKEN.split_once('.').unwrap().1
        );
        let err = verify_location_session(
            &token,
            SECRET,
            at(2_000_000_000 - 120),
            Duration::from_secs(900),
        )
        .expect_err("none");
        assert!(matches!(err, AppError::InvalidToken));
    }

    #[test]
    fn service_credential_compare_is_exact() {
        assert!(service_tokens_match(
            "service-token-test-value",
            "service-token-test-value"
        ));
        assert!(!service_tokens_match(
            "service-token-test-value",
            "service-token-test-other"
        ));
        assert!(!service_tokens_match("short", "service-token-test-value"));
        assert!(!service_tokens_match(&"x".repeat(600), "service-token-test-value"));
    }

    #[test]
    fn bearer_requires_the_scheme() {
        assert!(parse_bearer(None).is_err());
        assert_eq!(
            parse_bearer(Some("Bearer abc.def.ghi")).expect("bearer"),
            "abc.def.ghi"
        );
        assert!(parse_bearer(Some("abc.def.ghi")).is_err());
    }

    fn base64_part(bytes: &[u8]) -> String {
        URL_SAFE_NO_PAD.encode(bytes)
    }

    #[test]
    fn visit_mode_requires_booking_id() {
        let header = base64_part(br#"{"alg":"HS256","typ":"JWT"}"#);
        let payload = base64_part(
            br#"{"sub":"11111111-1111-4111-8111-111111111111","aud":"location","purpose":"location_ingest","ingest_mode":"visit","iat":1999999880,"exp":2000000000}"#,
        );
        let signing_input = format!("{header}.{payload}");
        let sig = hmac_sha256(SECRET.as_bytes(), signing_input.as_bytes()).expect("hmac");
        let token = format!(
            "{header}.{payload}.{}",
            URL_SAFE_NO_PAD.encode(sig)
        );
        let err = verify_location_session(
            &token,
            SECRET,
            at(2_000_000_000 - 120),
            Duration::from_secs(900),
        )
        .expect_err("visit without booking");
        assert!(matches!(err, AppError::Unauthorized));
    }

    #[test]
    fn matching_mode_rejects_visit_booking_id() {
        let header = base64_part(br#"{"alg":"HS256","typ":"JWT"}"#);
        let payload = base64_part(
            br#"{"sub":"11111111-1111-4111-8111-111111111111","aud":"location","purpose":"location_ingest","ingest_mode":"matching","visit_booking_id":"22222222-2222-4222-8222-222222222222","iat":1999999880,"exp":2000000000}"#,
        );
        let signing_input = format!("{header}.{payload}");
        let sig = hmac_sha256(SECRET.as_bytes(), signing_input.as_bytes()).expect("hmac");
        let token = format!(
            "{header}.{payload}.{}",
            URL_SAFE_NO_PAD.encode(sig)
        );
        let err = verify_location_session(
            &token,
            SECRET,
            at(2_000_000_000 - 120),
            Duration::from_secs(900),
        )
        .expect_err("matching with booking");
        assert!(matches!(err, AppError::InvalidToken));
    }
}
