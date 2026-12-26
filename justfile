default:
    @just --list

build:
    cargo fmt --all
    cargo test --all-features
    cargo clippy --all-targets --all-features
    cargo build --all-features

run-example:
    cargo run --features kafka --example simple_oms

generate-docs:
    cargo doc --no-deps --all-features

verify-publish: build
    cargo +1.95.0 build --all-features
    cargo package --list
    cargo publish --dry-run

clean:
    cargo clean
    rm -f Cargo.lock
