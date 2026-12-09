// Copyright 2022-23, Juspay India Pvt Ltd
// Adapted for DrHouse. SPDX-License-Identifier: AGPL-3.0-or-later

#[actix_web::main]
async fn main() {
    if let Err(err) = location_tracking_service::boot().await {
        eprintln!("location service refused to start: {err}");
        std::process::exit(1);
    }
}
