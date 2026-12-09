// Copyright 2022-23, Juspay India Pvt Ltd
// Adapted for DrHouse. SPDX-License-Identifier: AGPL-3.0-or-later

mod body;
mod health;
mod location;
mod nearby;
pub mod timeout;

use actix_web::web::ServiceConfig;

pub fn configure(cfg: &mut ServiceConfig) {
    cfg.service(health::health)
        .service(health::healthcheck)
        .service(location::post_location)
        .service(location::post_internal_location)
        .service(nearby::nearby_doctors);
}
