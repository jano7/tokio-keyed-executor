default:
    @just --list

build:
    cargo fmt --all
    export RUST_BACKTRACE=full && cargo test -- --nocapture
    cargo clippy --all-targets -- -D warnings
    cargo build

run-example:
    cargo run --example kafka

doc:
    cargo doc --no-deps

verify-publish: build
    cargo +1.88.0 build
    cargo package --list
    cargo publish --dry-run

clean:
    cargo clean
    rm -f Cargo.lock
