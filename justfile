default:
    @just --list

build:
    cargo fmt --all
    cargo test --all-features
    cargo clippy --all-targets --all-features
    cargo build --all-features

run-example name:
    cargo run --example {{name}}

generate-docs:
    cargo doc --no-deps --all-features

verify-publish: build
    cargo +1.95 build --all-features
    cargo package --list
    cargo publish --dry-run

clean:
    cargo clean
    rm -f Cargo.lock
