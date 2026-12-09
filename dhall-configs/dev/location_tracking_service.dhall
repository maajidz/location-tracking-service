-- Non-secret tunables for the DrHouse location index.
-- Required secrets come from the environment and the process refuses to boot
-- when any of them is unset or blank:
--   REALTIME_SESSION_SECRET       Same HS256 key the API uses to mint location sessions.
--                                 Claims: sub=doctors.id, aud=location,
--                                 purpose=location_ingest, iat, exp.
--   INTERNAL_SERVICE_CREDENTIAL   Same bearer as the API. Nearby and snapshots.
--   DRHOUSE_API_URL               DrHouse API origin, no trailing path
-- Optional:
--   REDIS_URL       single-instance Redis URL (overrides redis_host/redis_port)
--   SERVICE_PORT    overrides port
--   DHALL_CONFIG    path to this file
--   RUST_LOG        overrides log_level
{
  -- 8081 is often taken by Expo Android tooling; doctor Metro uses 8082.
  port = 8083,
  redis_host = "localhost",
  redis_port = 6380,
  workers = 1,
  request_timeout_ms = 9000,
  max_body_bytes = 65536,
  presence_ttl_sec = 300,
  snapshot_interval_sec = 30,
  max_accuracy_m = 100.0,
  max_speed_mps = 55.0,
  jump_distance_floor_m = 500.0,
  max_batch_samples = 20,
  location_posts_per_minute = 60,
  max_sample_age_sec = 120,
  max_future_skew_sec = 30,
  nearby_default_limit = 50,
  nearby_max_limit = 50,
  nearby_fetch_cap = 200,
  nearby_max_radius_m = 20000.0,
  location_session_max_ttl_sec = 900,
  sweeper_interval_sec = 30,
  log_level = "INFO"
}
