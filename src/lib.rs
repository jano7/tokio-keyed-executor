// Point the README's license link at the full text included below in rustdoc.
#![doc = "[license-file]: #mit-license\n"]
#![doc = include_str!("../README.md")]
//! Run asynchronous tasks in order for each key.
//!
//! Tasks with the same key run one at a time, in input order.
//! Tasks with different keys can run concurrently.
//! When a task returns an error, the executor emits that error and skips
//! all subsequent inputs for the same key, including any already queued.
//!
//! Use [`keyed_executor()`] to process keyed input.
#![cfg_attr(feature = "stream", doc = "Use [`KeyedStreamExt`] to process a stream.")]
//!
//! # Shutdown
//!
//! Closing the output signals the executor to shut down. When
//! [`OutputWriter::closed`] completes, the executor stops reading and drops
//! the input source, even if all execution slots are in use. Dropping the
//! mapped output stream also sends this signal.
//!
//! To drain the executor, end the input and keep consuming results.
//! When the executor reads the end of input, it drops the source. While the
//! output remains open, workers finish the remaining tasks for healthy keys
//! and write their results.
//!
//! The `worker_shutdown_timeout` applies when the executor waits for workers
//! to stop. If the input ends and the output stays open, this timeout starts
//! only after the workers have written all results. If the timeout expires,
//! the executor aborts any workers that are still running.
#![doc = concat!("\n## ", include_str!("../LICENSE"))]

mod cancel_handle;
mod io;
mod keyed_executor;
pub mod keyed_executor2;
mod source;
#[cfg(feature = "stream")]
mod stream;

pub use io::*;
pub use keyed_executor::*;
pub use source::*;
#[cfg(feature = "stream")]
pub use stream::KeyedStreamExt;
