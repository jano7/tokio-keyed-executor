default:
    @just --list

build:
    cargo fmt --all
    export RUST_BACKTRACE=full && cargo test
    export RUST_BACKTRACE=full && cargo test --all-features
    cargo clippy --all-targets --all-features
    cargo build

run-example:
    cargo run --features kafka --example simple_oms

doc:
    cargo doc --no-deps --all-features

verify-publish: build
    cargo +1.88.0 build
    cargo package --list
    cargo publish --dry-run

clean:
    cargo clean
    rm -f Cargo.lock
