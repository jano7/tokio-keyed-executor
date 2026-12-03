default:
    @just --list

build:
    cargo fmt --all
    export RUST_BACKTRACE=full && cargo test -- --nocapture
    cargo clippy --all-targets -- -D warnings
    cargo build

compatibility-build:
    # cargo +1.88.0 test TODO the kafka test compilation fails
    cargo +1.88.0 build

doc:
    cargo doc --no-deps

clean:
    cargo clean
