#![doc = include_str!("../README.md")]
//! Run asynchronous tasks in order for each key.
//!
//! Tasks with the same key run one at a time, in input order.
//! Tasks with different keys can run concurrently.
//!
//! Use [`keyed_executor()`] to process keyed input or [`KeyedStreamExt`]
//! to process a stream.

mod io;
mod keyed_executor;
mod stream;

pub use io::*;
pub use keyed_executor::*;
pub use stream::KeyedStreamExt;
