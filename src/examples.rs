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
//! ```rust,no_run
//! # #[path = "../examples/jetstream_source/mod.rs"]
#![doc = include_str!("../examples/jetstream.rs")]
//! ```
//!
//! ## JetStream source
//!
//! `examples/jetstream_source/mod.rs` implements [`Source`](crate::Source) with
//! an explicit acknowledgement for each successfully processed message.
//!
//! ```rust,no_run
#![doc = include_str!("../examples/jetstream_source/mod.rs")]
//! ```
//!
//! # Kafka
//!
//! `cargo run --example kafka` processes meter readings by record key using
//! the [Kafka source](#kafka-source).
//!
//! ```rust,no_run
//! # #[path = "../examples/kafka_source/mod.rs"]
#![doc = include_str!("../examples/kafka.rs")]
//! ```
//!
//! ## Kafka source
//!
//! `examples/kafka_source/mod.rs` implements [`Source`](crate::Source) with manual
//! offset commits. It waits for all records from a poll to succeed before committing.
//!
//! ```rust,no_run
#![doc = include_str!("../examples/kafka_source/mod.rs")]
//! ```
//!
//! # Simple OMS
//!
//! `cargo run --example simple_oms` uses the [Kafka source](#kafka-source) to process
//! events sequentially for each order ID. Press Ctrl+C to drain the executor and close the consumer.
//!
//! ```rust,no_run
//! # #[path = "../examples/kafka_source/mod.rs"]
#![doc = include_str!("../examples/simple_oms.rs")]
//! ```
