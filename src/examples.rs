//! Runnable examples of [`KeyedExecutor`](crate::KeyedExecutor) with NATS JetStream and Kafka.
//!
//! Run these commands from the crate root with a Docker-compatible daemon running.
//! Each example uses Testcontainers to start its own broker.
//!
//! # JetStream
//!
//! `cargo run --example jetstream` processes meter readings by NATS subject using
//! the [JetStream source](#jetstream-source).
//!
#![doc = concat!("```rust,ignore\n", include_str!("../examples/jetstream.rs"), "\n```")]
//!
//! ## JetStream source
//!
//! `examples/jetstream_source/mod.rs` implements [`Source`](crate::Source) with
//! an explicit acknowledgement for each successfully processed message.
//!
#![doc = concat!("```rust,ignore\n", include_str!("../examples/jetstream_source/mod.rs"), "\n```")]
//!
//! # Kafka
//!
//! `cargo run --example kafka` processes meter readings by record key using
//! the [Kafka source](#kafka-source).
//!
#![doc = concat!("```rust,ignore\n", include_str!("../examples/kafka.rs"), "\n```")]
//!
//! ## Kafka source
//!
//! `examples/kafka_source/mod.rs` implements [`Source`](crate::Source) with manual
//! offset commits. It waits for all records from a poll to succeed before committing.
//!
#![doc = concat!("```rust,ignore\n", include_str!("../examples/kafka_source/mod.rs"), "\n```")]
//!
//! # Simple OMS
//!
//! `cargo run --example simple_oms` uses the [Kafka source](#kafka-source) to process
//! events sequentially for each order ID. Press Ctrl+C to drain the executor and close the consumer.
//!
#![doc = concat!("```rust,ignore\n", include_str!("../examples/simple_oms.rs"), "\n```")]
