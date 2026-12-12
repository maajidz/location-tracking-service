/*  Copyright 2022-23, Juspay India Pvt Ltd
    This program is free software: you can redistribute it and/or modify it under the terms of the GNU Affero General Public License
    as published by the Free Software Foundation, either version 3 of the License, or (at your option) any later version. This program
    is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY
    or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License for more details. You should have received a copy of
    the GNU Affero General Public License along with this program. If not, see <https://www.gnu.org/licenses/>.
*/

//! One standalone Redis. The doctor pool is a single GEO key.
//! `EXPIRE` is never applied to that key: it would drop every doctor.
//! Presence for each doctor is a separate string with a short TTL.
//! Nearby search and the sweeper both delete GEO members whose presence key is gone.
//! Multi-key GEOSEARCH is not used (it raises CROSSSLOT on a Redis cluster).

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use uuid::Uuid;

use crate::error::{redis_err, AppError};

/// The only GEO key. Not bucketed by time, city, or vehicle.
pub const DOCTOR_GEO_KEY: &str = "drhouse:doctors:geo";

/// Members examined in one nearby search. Live doctors past this window stay
/// in the key; the sweeper still deletes members whose presence key is gone.
pub const NEARBY_EXAMINE_CAP: usize = 1000;

const LOCK_TTL_MS: u64 = 8_000;
const RATE_WINDOW_SEC: u64 = 60;
const SWEEP_PAGE: i64 = 200;

const RELEASE_LOCK: &str = r#"
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"#;

const ROLLBACK_PRESENCE: &str = r#"
local raw = redis.call('GET', KEYS[1])
if raw == false then
  redis.call('ZREM', KEYS[2], ARGV[2])
  return 1
end
if raw == ARGV[1] then
  redis.call('DEL', KEYS[1])
  redis.call('ZREM', KEYS[2], ARGV[2])
  return 1
end
return 0
"#;

const HIT_RATE: &str = r#"
redis.call('SET', KEYS[1], '0', 'EX', ARGV[1], 'NX')
return redis.call('INCR', KEYS[1])
"#;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StoredPresence {
    pub lat: f64,
    pub lng: f64,
    pub captured_at: DateTime<Utc>,
    pub accuracy_m: f64,
    pub h3_res7: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SnapshotMarker {
    pub at: DateTime<Utc>,
    pub h3_res7: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NearbyDoctor {
    pub doctor_id: Uuid,
    pub distance_m: f64,
}

pub struct DoctorLock {
    key: String,
    token: String,
}

pub fn presence_key(doctor_id: &Uuid) -> String {
    format!("drhouse:doctor:{doctor_id}:presence")
}

pub fn snapshot_key(doctor_id: &Uuid) -> String {
    format!("drhouse:doctor:{doctor_id}:snapshot")
}

pub fn session_cache_key(token_hash_hex: &str) -> String {
    format!("drhouse:loc-session:{token_hash_hex}")
}

fn lock_key(doctor_id: &Uuid) -> String {
    format!("drhouse:doctor:{doctor_id}:lock")
}

fn rate_key(doctor_id: &Uuid) -> String {
    format!("drhouse:doctor:{doctor_id}:rate")
}

fn presence_key_for_member(member: &str) -> String {
    format!("drhouse:doctor:{member}:presence")
}

pub async fn ping(conn: &mut ConnectionManager) -> Result<(), AppError> {
    let pong: String = redis::cmd("PING")
        .query_async(conn)
        .await
        .map_err(redis_err)?;
    if pong == "PONG" {
        Ok(())
    } else {
        tracing::error!("redis ping returned an unexpected reply");
        Err(AppError::Internal)
    }
}

pub async fn acquire_lock(
    conn: &mut ConnectionManager,
    doctor_id: Uuid,
) -> Result<DoctorLock, AppError> {
    let token = Uuid::new_v4().to_string();
    let key = lock_key(&doctor_id);
    let acquired: Option<String> = redis::cmd("SET")
        .arg(&key)
        .arg(&token)
        .arg("NX")
        .arg("PX")
        .arg(LOCK_TTL_MS)
        .query_async(conn)
        .await
        .map_err(redis_err)?;
    if acquired.is_none() {
        return Err(AppError::Busy);
    }
    Ok(DoctorLock { key, token })
}

pub async fn release_lock(conn: &mut ConnectionManager, lock: DoctorLock) -> Result<(), AppError> {
    let _: i64 = redis::cmd("EVAL")
        .arg(RELEASE_LOCK)
        .arg(1)
        .arg(lock.key)
        .arg(lock.token)
        .query_async(conn)
        .await
        .map_err(redis_err)?;
    Ok(())
}

/// Fixed one-minute window. Returns the count after this hit.
pub async fn hit_rate(
    conn: &mut ConnectionManager,
    doctor_id: Uuid,
) -> Result<i64, AppError> {
    redis::cmd("EVAL")
        .arg(HIT_RATE)
        .arg(1)
        .arg(rate_key(&doctor_id))
        .arg(RATE_WINDOW_SEC)
        .query_async(conn)
        .await
        .map_err(redis_err)
}

pub async fn get_presence(
    conn: &mut ConnectionManager,
    doctor_id: Uuid,
) -> Result<Option<StoredPresence>, AppError> {
    let raw: Option<String> = redis::cmd("GET")
        .arg(presence_key(&doctor_id))
        .query_async(conn)
        .await
        .map_err(redis_err)?;
    Ok(raw.and_then(|raw| parse_json(&raw, "presence")))
}

pub async fn put_presence_and_geo(
    conn: &mut ConnectionManager,
    doctor_id: Uuid,
    presence: &StoredPresence,
    ttl_sec: u64,
) -> Result<(), AppError> {
    let payload = serde_json::to_string(presence).map_err(|err| {
        tracing::error!(error = %err, "could not encode presence");
        AppError::Internal
    })?;
    let mut pipe = redis::pipe();
    pipe.cmd("SET")
        .arg(presence_key(&doctor_id))
        .arg(payload)
        .arg("EX")
        .arg(ttl_sec);
    // GEOADD updates one member of the single pool key. Do not EXPIRE that key.
    pipe.cmd("GEOADD")
        .arg(DOCTOR_GEO_KEY)
        .arg(presence.lng)
        .arg(presence.lat)
        .arg(doctor_id.to_string());
    let (_set, _added): (String, i64) = pipe.query_async(conn).await.map_err(redis_err)?;
    Ok(())
}

/// True when this ingest still owns the presence string, or that string is already gone.
/// A different payload belongs to a later ingest and must be left alone.
pub fn claim_still_ours(stored: Option<&str>, written: &str) -> bool {
    match stored {
        None => true,
        Some(raw) => raw == written,
    }
}

/// Drops this ingest's presence key and GEO member when the touch did not store a heartbeat.
/// Compares the raw JSON from `put_presence_and_geo` (`serde_json::to_string` of `StoredPresence`).
/// Does not `EXPIRE` `drhouse:doctors:geo`.
pub async fn rollback_presence_claim(
    conn: &mut ConnectionManager,
    doctor_id: Uuid,
    written: &StoredPresence,
) -> Result<(), AppError> {
    let payload = serde_json::to_string(written).map_err(|err| {
        tracing::error!(error = %err, "could not encode presence");
        AppError::Internal
    })?;
    let _: i64 = redis::cmd("EVAL")
        .arg(ROLLBACK_PRESENCE)
        .arg(2)
        .arg(presence_key(&doctor_id))
        .arg(DOCTOR_GEO_KEY)
        .arg(payload)
        .arg(doctor_id.to_string())
        .query_async(conn)
        .await
        .map_err(redis_err)?;
    Ok(())
}

pub async fn get_marker(
    conn: &mut ConnectionManager,
    doctor_id: Uuid,
) -> Result<Option<SnapshotMarker>, AppError> {
    let raw: Option<String> = redis::cmd("GET")
        .arg(snapshot_key(&doctor_id))
        .query_async(conn)
        .await
        .map_err(redis_err)?;
    Ok(raw.and_then(|raw| parse_json(&raw, "snapshot marker")))
}

pub async fn put_marker(
    conn: &mut ConnectionManager,
    doctor_id: Uuid,
    h3_res7: &str,
    at: DateTime<Utc>,
    ttl_sec: u64,
) -> Result<(), AppError> {
    let payload = serde_json::to_string(&SnapshotMarker {
        at,
        h3_res7: h3_res7.to_string(),
    })
    .map_err(|_| AppError::Internal)?;
    let _: String = redis::cmd("SET")
        .arg(snapshot_key(&doctor_id))
        .arg(payload)
        .arg("EX")
        .arg(ttl_sec)
        .query_async(conn)
        .await
        .map_err(redis_err)?;
    Ok(())
}

pub async fn touch_snapshot_ttl(
    conn: &mut ConnectionManager,
    doctor_id: Uuid,
    ttl_sec: u64,
) -> Result<(), AppError> {
    let _: i64 = redis::cmd("EXPIRE")
        .arg(snapshot_key(&doctor_id))
        .arg(ttl_sec)
        .query_async(conn)
        .await
        .map_err(redis_err)?;
    Ok(())
}

pub async fn search_nearby(
    conn: &mut ConnectionManager,
    lng: f64,
    lat: f64,
    radius_m: f64,
    limit: usize,
    fetch_cap: usize,
) -> Result<Vec<NearbyDoctor>, AppError> {
    // GEOSEARCH has no offset. Live doctors stay in the key, so each next
    // COUNT includes them. Stale members are removed between calls, which
    // lets the following call reach doctors who were farther out.
    let page = fetch_cap.max(1);
    let mut live = Vec::new();
    let mut seen = HashSet::new();
    let mut examined = 0usize;
    for _ in 0..NEARBY_EXAMINE_CAP {
        if live.len() >= limit || examined >= NEARBY_EXAMINE_CAP {
            break;
        }
        let Some(count) = next_search_count(live.len(), examined, page, NEARBY_EXAMINE_CAP) else {
            break;
        };
        let rows = geosearch(conn, lng, lat, radius_m, count).await?;
        let returned = rows.len();
        let room = NEARBY_EXAMINE_CAP - examined;
        let mut pending = Vec::new();
        for (member, distance) in &rows {
            if seen.contains(member) {
                continue;
            }
            pending.push((member.clone(), distance.clone()));
            if pending.len() == room {
                break;
            }
        }
        if pending.is_empty() {
            break;
        }
        let members: Vec<String> = pending.iter().map(|(member, _)| member.clone()).collect();
        let flags = presence_flags(conn, &members).await?;
        if flags.len() != pending.len() {
            return Err(AppError::Internal);
        }
        let hits: Vec<(String, String, bool)> = pending
            .into_iter()
            .zip(flags)
            .map(|((member, distance), present)| (member, distance, present))
            .collect();
        let (found, stale, next_examined) = absorb_nearby_hits(
            &hits,
            &mut seen,
            live.len(),
            limit,
            examined,
            NEARBY_EXAMINE_CAP,
        );
        if next_examined == examined {
            break;
        }
        examined = next_examined;
        live.extend(found);
        // Further pages only reach farther doctors after the stale members are
        // gone. A full live page can still be returned if that delete fails.
        if let Err(err) = remove_members(conn, &stale).await {
            if live.len() >= limit || examined >= NEARBY_EXAMINE_CAP {
                tracing::warn!(error = %err, "stale geo members were left in place after nearby scan");
            } else {
                return Err(err);
            }
        }
        if live.len() >= limit || examined >= NEARBY_EXAMINE_CAP || returned < count {
            break;
        }
    }
    if live.len() > limit {
        live.truncate(limit);
    }
    Ok(live)
}

async fn geosearch(
    conn: &mut ConnectionManager,
    lng: f64,
    lat: f64,
    radius_m: f64,
    count: usize,
) -> Result<Vec<(String, String)>, AppError> {
    redis::cmd("GEOSEARCH")
        .arg(DOCTOR_GEO_KEY)
        .arg("FROMLONLAT")
        .arg(lng)
        .arg(lat)
        .arg("BYRADIUS")
        .arg(radius_m)
        .arg("m")
        .arg("ASC")
        .arg("COUNT")
        .arg(count)
        .arg("WITHDIST")
        .query_async(conn)
        .await
        .map_err(redis_err)
}

/// How many closest members to ask for next. `live_kept` still occupy the
/// front of the key. Returns none once `examined` has reached `cap`.
fn next_search_count(live_kept: usize, examined: usize, page: usize, cap: usize) -> Option<usize> {
    if cap == 0 || examined >= cap {
        return None;
    }
    let step = page.max(1).min(cap - examined);
    Some(live_kept.saturating_add(step).max(1))
}

/// Classify one GEOSEARCH page. Already-seen members are skipped and do not
/// count toward the examine cap. Stale members are the ones to `ZREM`.
fn absorb_nearby_hits(
    hits: &[(String, String, bool)],
    seen: &mut HashSet<String>,
    live_count: usize,
    limit: usize,
    examined: usize,
    cap: usize,
) -> (Vec<NearbyDoctor>, Vec<String>, usize) {
    let mut live = Vec::new();
    let mut stale = Vec::new();
    let mut examined = examined;
    let mut live_count = live_count;
    for (member, distance, present) in hits {
        if examined >= cap || live_count >= limit {
            break;
        }
        if !seen.insert(member.clone()) {
            continue;
        }
        examined += 1;
        let distance_m = distance.parse::<f64>().ok().filter(|value| value.is_finite());
        let doctor_id = Uuid::parse_str(member).ok().filter(|id| !id.is_nil());
        if *present {
            if let (Some(doctor_id), Some(distance_m)) = (doctor_id, distance_m) {
                live.push(NearbyDoctor {
                    doctor_id,
                    distance_m,
                });
                live_count += 1;
                continue;
            }
        }
        stale.push(member.clone());
    }
    (live, stale, examined)
}

pub async fn sweep_once(conn: &mut ConnectionManager) -> Result<u64, AppError> {
    let mut cursor = 0u64;
    let mut removed = 0u64;
    for _ in 0..10_000 {
        let (next, flat): (String, Vec<String>) = redis::cmd("ZSCAN")
            .arg(DOCTOR_GEO_KEY)
            .arg(cursor)
            .arg("COUNT")
            .arg(SWEEP_PAGE)
            .query_async(conn)
            .await
            .map_err(redis_err)?;
        let next_cursor = next.parse::<u64>().map_err(|_| {
            tracing::error!("redis returned a non-numeric ZSCAN cursor");
            AppError::Internal
        })?;
        let members: Vec<String> = flat.into_iter().step_by(2).collect();
        if !members.is_empty() {
            let flags = presence_flags(conn, &members).await?;
            let stale: Vec<String> = members
                .into_iter()
                .zip(flags)
                .filter_map(|(member, present)| if present { None } else { Some(member) })
                .collect();
            removed += remove_members(conn, &stale).await?;
        }
        cursor = next_cursor;
        if cursor == 0 {
            return Ok(removed);
        }
    }
    tracing::error!("geo sweep exceeded the iteration cap");
    Err(AppError::Internal)
}

pub async fn run_sweeper(
    mut conn: ConnectionManager,
    interval: std::time::Duration,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut ticker = tokio::time::interval(interval);
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                match sweep_once(&mut conn).await {
                    Ok(0) => {}
                    Ok(removed) => {
                        tracing::info!(removed, "removed stale doctors from the geo pool");
                    }
                    Err(_) => tracing::warn!("stale geo sweep failed"),
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }
    }
}

async fn presence_flags(
    conn: &mut ConnectionManager,
    members: &[String],
) -> Result<Vec<bool>, AppError> {
    if members.is_empty() {
        return Ok(Vec::new());
    }
    let mut pipe = redis::pipe();
    for member in members {
        pipe.cmd("EXISTS").arg(presence_key_for_member(member));
    }
    let flags: Vec<i64> = pipe.query_async(conn).await.map_err(redis_err)?;
    Ok(flags.into_iter().map(|flag| flag > 0).collect())
}

async fn remove_members(conn: &mut ConnectionManager, members: &[String]) -> Result<u64, AppError> {
    if members.is_empty() {
        return Ok(0);
    }
    let removed: i64 = redis::cmd("ZREM")
        .arg(DOCTOR_GEO_KEY)
        .arg(members)
        .query_async(conn)
        .await
        .map_err(redis_err)?;
    u64::try_from(removed).map_err(|_| AppError::Internal)
}

#[derive(Debug, Clone, PartialEq)]
pub struct VisitDedupeState {
    pub lat: f64,
    pub lng: f64,
    pub emitted_at_ms: i64,
}

pub fn visit_latest_key(booking_id: &Uuid) -> String {
    format!("drhouse:booking:{booking_id}:visit:latest")
}

pub fn visit_dedupe_key(booking_id: &Uuid) -> String {
    format!("drhouse:booking:{booking_id}:visit:dedupe")
}

pub fn doctor_active_visit_key(doctor_id: &Uuid) -> String {
    format!("drhouse:doctor:{doctor_id}:visit:active_booking")
}

pub async fn get_visit_dedupe(
    conn: &mut ConnectionManager,
    booking_id: Uuid,
) -> Result<Option<VisitDedupeState>, AppError> {
    let rows: Vec<(String, String)> = redis::cmd("HGETALL")
        .arg(visit_dedupe_key(&booking_id))
        .query_async(conn)
        .await
        .map_err(redis_err)?;
    if rows.is_empty() {
        return Ok(None);
    }
    let mut lat: Option<f64> = None;
    let mut lng: Option<f64> = None;
    let mut emitted_at_ms: Option<i64> = None;
    for (field, value) in rows {
        match field.as_str() {
            "lat" => lat = value.parse().ok(),
            "lng" => lng = value.parse().ok(),
            "emitted_at_ms" => emitted_at_ms = value.parse().ok(),
            _ => {}
        }
    }
    match (lat, lng, emitted_at_ms) {
        (Some(lat), Some(lng), Some(emitted_at_ms)) if lat.is_finite() && lng.is_finite() => {
            Ok(Some(VisitDedupeState {
                lat,
                lng,
                emitted_at_ms,
            }))
        }
        _ => Ok(None),
    }
}

pub async fn put_visit_emit(
    conn: &mut ConnectionManager,
    booking_id: Uuid,
    doctor_id: Uuid,
    sample: &crate::validate::LocationSample,
    emitted_at_ms: i64,
    ttl_sec: u64,
) -> Result<(), AppError> {
    let latest_key = visit_latest_key(&booking_id);
    let dedupe_key = visit_dedupe_key(&booking_id);
    let active_key = doctor_active_visit_key(&doctor_id);
    let sampled_at = sample.captured_at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let mut pipe = redis::pipe();
    pipe.cmd("HSET")
        .arg(&latest_key)
        .arg("lat")
        .arg(sample.lat)
        .arg("lng")
        .arg(sample.lng)
        .arg("sampled_at")
        .arg(&sampled_at)
        .arg("doctor_id")
        .arg(doctor_id.to_string())
        .arg("accuracy_m")
        .arg(sample.accuracy_m);
    pipe.cmd("EXPIRE").arg(&latest_key).arg(ttl_sec);
    pipe.cmd("HSET")
        .arg(&dedupe_key)
        .arg("lat")
        .arg(sample.lat)
        .arg("lng")
        .arg(sample.lng)
        .arg("emitted_at_ms")
        .arg(emitted_at_ms);
    pipe.cmd("EXPIRE").arg(&dedupe_key).arg(ttl_sec);
    pipe.cmd("SET")
        .arg(&active_key)
        .arg(booking_id.to_string())
        .arg("EX")
        .arg(ttl_sec);
    let _: () = pipe.query_async(conn).await.map_err(redis_err)?;
    Ok(())
}

fn parse_json<T: for<'de> Deserialize<'de>>(raw: &str, label: &str) -> Option<T> {
    match serde_json::from_str(raw) {
        Ok(value) => Some(value),
        Err(err) => {
            tracing::warn!(error = %err, label, "ignored unreadable redis json");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_touch_rolls_back_only_the_payload_this_ingest_wrote() {
        assert!(claim_still_ours(None, "{\"lat\":1}"));
        assert!(claim_still_ours(Some("{\"lat\":1}"), "{\"lat\":1}"));
        assert!(!claim_still_ours(Some("{\"lat\":2}"), "{\"lat\":1}"));
    }

    #[test]
    fn the_doctor_pool_is_a_single_geo_key() {
        assert_eq!(DOCTOR_GEO_KEY, "drhouse:doctors:geo");
        assert!(!DOCTOR_GEO_KEY.contains('{'));
        assert_eq!(NEARBY_EXAMINE_CAP, 1000);
    }

    #[test]
    fn next_page_grows_past_kept_live_doctors_and_stops_at_the_cap() {
        assert_eq!(next_search_count(0, 0, 200, 1000), Some(200));
        assert_eq!(next_search_count(10, 200, 200, 1000), Some(210));
        assert_eq!(next_search_count(0, 950, 200, 1000), Some(50));
        assert_eq!(next_search_count(0, 1000, 200, 1000), None);
    }

    #[test]
    fn stale_members_do_not_fill_the_live_limit() {
        let mut seen = HashSet::new();
        let hits = vec![
            (doctor(1), "10".to_string(), false),
            (doctor(2), "20".to_string(), false),
            (doctor(3), "30".to_string(), true),
            (doctor(4), "40".to_string(), true),
        ];
        let (live, stale, examined) = absorb_nearby_hits(&hits, &mut seen, 0, 1, 0, 1000);
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].doctor_id, Uuid::from_u128(3));
        assert_eq!(stale, vec![doctor(1), doctor(2)]);
        assert_eq!(examined, 3);
        assert!(!seen.contains(&doctor(4)));
    }

    #[test]
    fn examine_cap_stops_before_a_later_live_doctor() {
        let mut seen = HashSet::new();
        let hits = vec![
            (doctor(1), "1".to_string(), false),
            (doctor(2), "2".to_string(), false),
            (doctor(3), "3".to_string(), true),
        ];
        let (live, stale, examined) = absorb_nearby_hits(&hits, &mut seen, 0, 50, 0, 2);
        assert!(live.is_empty());
        assert_eq!(stale.len(), 2);
        assert_eq!(examined, 2);
        assert!(!seen.contains(&doctor(3)));
    }

    #[test]
    fn a_missing_presence_key_or_bad_member_is_stale() {
        let mut seen = HashSet::new();
        let hits = vec![
            (doctor(1), "1".to_string(), true),
            ("not-a-uuid".to_string(), "2".to_string(), true),
            (doctor(2), "nope".to_string(), true),
            (Uuid::nil().to_string(), "4".to_string(), true),
        ];
        let (live, stale, examined) = absorb_nearby_hits(&hits, &mut seen, 0, 50, 0, 1000);
        assert_eq!(live.len(), 1);
        assert_eq!(stale.len(), 3);
        assert_eq!(examined, 4);
    }

    #[test]
    fn already_seen_members_are_not_examined_again() {
        let mut seen = HashSet::new();
        seen.insert(doctor(1));
        let hits = vec![(doctor(1), "1".to_string(), true)];
        let (live, stale, examined) = absorb_nearby_hits(&hits, &mut seen, 0, 50, 4, 1000);
        assert!(live.is_empty());
        assert!(stale.is_empty());
        assert_eq!(examined, 4);
    }

    fn doctor(n: u128) -> String {
        Uuid::from_u128(n).to_string()
    }
}
