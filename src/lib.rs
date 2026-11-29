//! A lock-free single-producer single-consumer ring buffer with a fixed capacity.
//!
//! # What it is
//!
//! One writer thread, one reader thread, a slot array allocated up front, and two
//! atomic counters. No locks, no allocation after `Ring::new`, no CAS on the fast
//! path.
//!
//! # Invariants
//!
//! * `head` and `tail` only move forward, wrapping at `usize::MAX`; distance is
//!   computed with `wrapping_sub`, so the pair is valid for 2^64 messages.
//! * `tail - head <= capacity`, and `capacity` is a power of two, so
//!   `index & mask` stays in bounds without a branch.
//! * Only the producer stores to `tail`, only the consumer stores to `head`.
//! * A slot between `head` and `tail` is initialized; every other slot is not.
//! * `Drop` drops exactly the initialized elements.
//!
//! # Failure modes
//!
//! * A full ring does not block and does not grow: [`Producer::push`] returns the
//!   value back. Backpressure is the caller's policy.
//! * Batch calls copy only what fits and return the count. A short count is the
//!   same backpressure signal in bulk form, not an error.
//! * Two producers or two consumers on the same `Ring` are not detected at
//!   runtime; they corrupt the counters. Use [`Ring::split`] to get that right
//!   by construction.
//! * `T` is dropped on the thread that pops it (or on the dropping thread for
//!   leftovers), so a `T` that must be freed on its owning thread needs care.
//!
//! # Example
//!
//! ```
//! use tiny_ringbuf::Ring;
//!
//! let mut ring = Ring::new(16);
//! let (producer, consumer) = ring.split();
//! assert!(producer.push(7u32).is_ok());
//! assert_eq!(consumer.pop(), Some(7));
//! assert_eq!(consumer.pop(), None);
//! ```

mod padded;
mod ring;

pub use ring::{Consumer, Producer, Ring};
