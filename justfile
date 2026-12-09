default:
    @just --list

# Auto-format project tree
fmt:
    treefmt

# Run the DrHouse location index
run:
    cargo run -p location_tracking_service

# Watch for changes, recompile and run
watch:
    cargo watch -x "run -p location_tracking_service"

# Run the project service dependencies
services:
    lts-services

# Fix and lint the project
fix-warnings:
    cargo fix --allow-dirty --allow-staged
    cargo clippy --all-targets --all-features -- -D warnings