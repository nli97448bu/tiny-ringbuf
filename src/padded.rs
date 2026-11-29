//! Cache-line padded atomics.
//!
//! `head` and `tail` are written by different threads. Without padding they
//! share a cache line and every store invalidates the whole line for the other
//! side, which shows up as a large throughput drop under `perf c2c`.

use std::sync::atomic::AtomicUsize;

#[repr(align(64))]
pub(crate) struct Padded(pub(crate) AtomicUsize);

impl Padded {
    #[inline]
    pub(crate) fn new(value: usize) -> Self {
        Self(AtomicUsize::new(value))
    }
}
