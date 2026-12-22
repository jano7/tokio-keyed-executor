// Point the README's license link at the full text included below in rustdoc.
#![doc = "[license-file]: #mit-license\n"]
#![doc = include_str!("../README.md")]
//!
//! See [`KeyedExecutor`] for processing a [`Source`].
#![cfg_attr(feature = "stream", doc = "See [`KeyedStreamExt`] for mapping a stream.")]
#![doc = concat!("\n## ", include_str!("../LICENSE"))]

mod cancel_handle;
mod keyed_executor;
mod source;
#[cfg(feature = "stream")]
mod stream;

pub use keyed_executor::*;
pub use source::*;
#[cfg(feature = "stream")]
pub use stream::KeyedStreamExt;
