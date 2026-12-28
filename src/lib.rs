// Resolve the README's file links within the generated documentation.
//! [jetstream-example]: crate::examples#jetstream
//! [jetstream-source]: crate::examples#jetstream-source
//! [kafka-example]: crate::examples#kafka
//! [kafka-source]: crate::examples#kafka-source
//! [simple-oms-example]: crate::examples#simple-oms
//! [license-file]: #mit-license
//!
#![doc = include_str!("../README.md")]
//!
//! See [`KeyedExecutor`] for processing a [`Source`].
#![cfg_attr(feature = "stream", doc = "See [`KeyedStreamExt`] for mapping a stream.")]
#![doc = concat!("\n## ", include_str!("../LICENSE"))]

#[cfg(doc)]
pub mod examples;
mod keyed_executor;
mod source;
#[cfg(feature = "stream")]
mod stream;

pub use keyed_executor::*;
pub use source::*;
#[cfg(feature = "stream")]
pub use stream::KeyedStreamExt;
