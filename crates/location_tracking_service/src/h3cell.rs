// Copyright 2022-23, Juspay India Pvt Ltd
// Adapted for DrHouse. SPDX-License-Identifier: AGPL-3.0-or-later

//! Resolution-7 cell used only to decide when a coarse snapshot is due.
//! The DrHouse API computes the stored centroid and `h3_res7` itself.

use h3o::{LatLng, Resolution};

use crate::error::AppError;

pub fn h3_res7(lat: f64, lng: f64) -> Result<String, AppError> {
    let coord = LatLng::new(lat, lng).map_err(|_| {
        AppError::InvalidRequest("coordinates are out of range".into())
    })?;
    let index = coord.to_cell(Resolution::Seven);
    let cell = format!("{index:015x}");
    if cell.len() != 15 || !cell.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        tracing::error!(cell = %cell, "h3 res7 cell was not 15 hex digits");
        return Err(AppError::Internal);
    }
    Ok(cell)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn matches_h3_js_resolution_7() {
        assert_eq!(
            h3_res7(12.9716, 77.5946).expect("cell"),
            "8760145b4ffffff"
        );
        assert_eq!(h3_res7(12.9716, 77.64).expect("cell"), "8761892ecffffff");
    }
}
