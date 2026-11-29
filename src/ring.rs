//! The buffer itself.
//!
//! Two monotonically increasing counters, `head` and `tail`, index a power-of-two
//! slot array. `tail - head` is the fill level; both counters wrap the mask, never
//! the `usize`. Only the producer stores to `tail`, only the consumer stores to
//! `head`, so no compare-and-swap is needed on the fast path.
//!
//! Memory ordering:
//!
//! * producer: `head` load with `Acquire`, slot write, `tail` store with `Release`;
//! * consumer: `tail` load with `Acquire`, slot read, `head` store with `Release`.
//!
//! The release/acquire pairs make the slot write visible before the index that
//! publishes it, and the slot read finish before the index that frees it.

use std::cell::UnsafeCell;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::ptr;
use std::sync::atomic::Ordering;

use crate::padded::Padded;

/// A fixed-capacity SPSC queue.
///
/// Construct it once, [`split`](Ring::split) it, and move each half to the thread
/// that owns it. A `Ring` used through `push`/`pop` without splitting is only valid
/// on one thread at a time.
pub struct Ring<T> {
    slots: Box<[UnsafeCell<MaybeUninit<T>>]>,
    mask: usize,
    head: Padded,
    tail: Padded,
}

// SAFETY: after `split` each half touches only its own counter and the slots it
// owns. Without a split, `&Ring` access is sequenced by the caller.
unsafe impl<T: Send> Sync for Ring<T> {}

impl<T> Ring<T> {
    /// Creates a ring holding at most `capacity` elements.
    ///
    /// # Panics
    ///
    /// Panics unless `capacity` is a non-zero power of two. Rounding up silently
    /// would make `len()` disagree with what the caller asked for.
    pub fn new(capacity: usize) -> Self {
        assert!(
            capacity.is_power_of_two(),
            "capacity must be a non-zero power of two, got {capacity}"
        );
        let slots = (0..capacity)
            .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            slots,
            mask: capacity - 1,
            head: Padded::new(0),
            tail: Padded::new(0),
        }
    }

    /// Number of slots, always a power of two.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    /// Number of elements currently queued.
    #[inline]
    pub fn len(&self) -> usize {
        let tail = self.tail.0.load(Ordering::Relaxed);
        let head = self.head.0.load(Ordering::Relaxed);
        tail.wrapping_sub(head)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn is_full(&self) -> bool {
        self.len() == self.capacity()
    }

    /// Pushes without splitting. Returns the value back when the ring is full.
    #[inline]
    pub fn push(&mut self, value: T) -> Result<(), T> {
        let tail = self.tail.0.load(Ordering::Relaxed);
        let head = self.head.0.load(Ordering::Acquire);
        if tail.wrapping_sub(head) == self.slots.len() {
            return Err(value);
        }
        // SAFETY: `tail & mask` is in bounds and, since the ring is not full and
        // only this thread writes `tail`, the slot is initialized (head passed it
        // or it was never written).
        unsafe { ptr::write(self.slot(tail), value) };
        self.tail.0.store(tail.wrapping_add(1), Ordering::Release);
        Ok(())
    }

    /// Pops without splitting. `None` when empty.
    #[inline]
    pub fn pop(&mut self) -> Option<T> {
        let head = self.head.0.load(Ordering::Relaxed);
        let tail = self.tail.0.load(Ordering::Acquire);
        if head == tail {
            return None;
        }
        // SAFETY: the producer published this slot with a release store, and
        // only this thread advances `head`, so the value is initialized and
        // nobody else reads it.
        let value = unsafe { ptr::read(self.slot(head)) };
        self.head.0.store(head.wrapping_add(1), Ordering::Release);
        Some(value)
    }

    /// Splits into the two halves, each tagged with the only operation it may do.
    ///
    /// The borrow is `&mut self`, which is what makes "one push end, one pop end"
    /// checkable at compile time in scoped code.
    pub fn split(&mut self) -> (Producer<'_, T>, Consumer<'_, T>) {
        let ring: *const Self = self;
        let mask = self.mask;
        (
            Producer {
                ring,
                mask,
                marker: PhantomData,
            },
            Consumer {
                ring,
                mask,
                marker: PhantomData,
            },
        )
    }

    #[inline]
    fn slot(&self, index: usize) -> *mut T {
        // SAFETY: caller guarantees `index & mask` is a live, in-bounds slot.
        unsafe { (*(self.slots.get_unchecked(index & self.mask))).get() as *mut T }
    }
}

impl<T> Drop for Ring<T> {
    fn drop(&mut self) {
        let head = *self.head.0.get_mut();
        let tail = *self.tail.0.get_mut();
        for index in head..tail {
            // SAFETY: every index in `head..tail` was written by the producer and
            // not yet popped.
            unsafe { ptr::drop_in_place(self.slot(index)) };
        }
    }
}

/// The write half.
pub struct Producer<'a, T> {
    ring: *const Ring<T>,
    mask: usize,
    #[allow(dead_code)]
    marker: PhantomData<&'a Ring<T>>,
}

// SAFETY: the half owns one end of the queue; moving it to another thread is
// exactly the intended usage of `split`, and `Ring<T>: Sync` for `T: Send`.
unsafe impl<T: Send> Send for Producer<'_, T> {}

impl<T> Producer<'_, T> {
    /// Pushes one value. Returns it back when the ring is full.
    #[inline]
    pub fn push(&self, value: T) -> Result<(), T> {
        // SAFETY: the `Ring` outlives this half, see `split`.
        let ring = unsafe { &*self.ring };
        let tail = ring.tail.0.load(Ordering::Relaxed);
        let head = ring.head.0.load(Ordering::Acquire);
        if tail.wrapping_sub(head) == self.mask + 1 {
            return Err(value);
        }
        // SAFETY: see `Ring::push`; same reasoning through the shared reference.
        unsafe { ptr::write((*(ring.slots.get_unchecked(tail & self.mask))).get() as *mut T, value) };
        ring.tail.0.store(tail.wrapping_add(1), Ordering::Release);
        Ok(())
    }

    /// Number of free slots.
    #[inline]
    pub fn free(&self) -> usize {
        let ring = unsafe { &*self.ring };
        let tail = ring.tail.0.load(Ordering::Relaxed);
        let head = ring.head.0.load(Ordering::Acquire);
        (self.mask + 1) - tail.wrapping_sub(head)
    }

    /// Copies as many values as fit and returns how many were taken.
    ///
    /// A partial copy is expected, not an error: the capacity is fixed and the
    /// caller keeps the tail of `values` for the next call. `T: Copy` is required
    /// because the source slice stays owned by the caller.
    pub fn push_slice(&self, values: &[T]) -> usize
    where
        T: Copy,
    {
        // SAFETY: the `Ring` outlives this half, see `split`.
        let ring = unsafe { &*self.ring };
        let tail = ring.tail.0.load(Ordering::Relaxed);
        let head = ring.head.0.load(Ordering::Acquire);
        let free = (self.mask + 1) - tail.wrapping_sub(head);
        let count = values.len().min(free);
        if count == 0 {
            return 0;
        }
        let first = count.min((self.mask + 1) - (tail & self.mask));
        // SAFETY: `count <= free` slots starting at `tail` are unwritten and owned
        // by this half; `first` stops at the array end so both copies stay in
        // bounds. The source is a distinct live slice.
        unsafe {
            let dst = (*(ring.slots.get_unchecked(tail & self.mask))).get() as *mut T;
            ptr::copy_nonoverlapping(values.as_ptr(), dst, first);
            let rest = count - first;
            if rest > 0 {
                let dst = (*(ring.slots.get_unchecked(0))).get() as *mut T;
                ptr::copy_nonoverlapping(values.as_ptr().add(first), dst, rest);
            }
        }
        ring.tail.0.store(tail.wrapping_add(count), Ordering::Release);
        count
    }
}

/// The read half.
pub struct Consumer<'a, T> {
    ring: *const Ring<T>,
    mask: usize,
    #[allow(dead_code)]
    marker: PhantomData<&'a Ring<T>>,
}

// SAFETY: as for `Producer`.
unsafe impl<T: Send> Send for Consumer<'_, T> {}

impl<T> Consumer<'_, T> {
    /// Pops one value. `None` when the ring is empty.
    #[inline]
    pub fn pop(&self) -> Option<T> {
        // SAFETY: the `Ring` outlives this half, see `split`.
        let ring = unsafe { &*self.ring };
        let head = ring.head.0.load(Ordering::Relaxed);
        let tail = ring.tail.0.load(Ordering::Acquire);
        if head == tail {
            return None;
        }
        // SAFETY: see `Ring::pop`.
        let value = unsafe { ptr::read((*(ring.slots.get_unchecked(head & self.mask))).get() as *mut T) };
        ring.head.0.store(head.wrapping_add(1), Ordering::Release);
        Some(value)
    }

    /// Number of queued elements.
    #[inline]
    pub fn available(&self) -> usize {
        let ring = unsafe { &*self.ring };
        let head = ring.head.0.load(Ordering::Relaxed);
        let tail = ring.tail.0.load(Ordering::Acquire);
        tail.wrapping_sub(head)
    }

    /// Copies out as many values as fit and returns how many were copied.
    ///
    /// Stops at `out.len()` or the fill level, whichever is smaller. `T: Copy`
    /// because the queued slots are bit-copied and then handed back as free.
    pub fn pop_slice(&self, out: &mut [T]) -> usize
    where
        T: Copy,
    {
        // SAFETY: the `Ring` outlives this half, see `split`.
        let ring = unsafe { &*self.ring };
        let head = ring.head.0.load(Ordering::Relaxed);
        let tail = ring.tail.0.load(Ordering::Acquire);
        let count = out.len().min(tail.wrapping_sub(head));
        if count == 0 {
            return 0;
        }
        let first = count.min((self.mask + 1) - (head & self.mask));
        // SAFETY: `count` slots from `head` were published by the producer and
        // are owned by this half; `first` stops at the array end. `out` cannot
        // alias the slots.
        unsafe {
            let src = (*(ring.slots.get_unchecked(head & self.mask))).get() as *const T;
            ptr::copy_nonoverlapping(src, out.as_mut_ptr(), first);
            let rest = count - first;
            if rest > 0 {
                let src = (*(ring.slots.get_unchecked(0))).get() as *const T;
                ptr::copy_nonoverlapping(src, out.as_mut_ptr().add(first), rest);
            }
        }
        ring.head.0.store(head.wrapping_add(count), Ordering::Release);
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::rc::Rc;

    #[test]
    fn push_pop_roundtrip() {
        let mut ring = Ring::new(4);
        ring.push(1).unwrap();
        ring.push(2).unwrap();
        assert_eq!(ring.len(), 2);
        assert_eq!(ring.pop(), Some(1));
        assert_eq!(ring.pop(), Some(2));
        assert_eq!(ring.pop(), None);
        assert!(ring.is_empty());
    }

    #[test]
    fn rejected_push_returns_value() {
        let mut ring = Ring::new(2);
        ring.push(1).unwrap();
        ring.push(2).unwrap();
        assert!(ring.is_full());
        assert_eq!(ring.push(3), Err(3));
        assert_eq!(ring.len(), 2);
    }

    #[test]
    fn wrap_around_keeps_order() {
        let mut ring = Ring::new(4);
        for round in 0..64u32 {
            for i in 0..4 {
                ring.push(round * 4 + i).unwrap();
            }
            for i in 0..4 {
                assert_eq!(ring.pop(), Some(round * 4 + i));
            }
        }
    }

    #[test]
    #[should_panic(expected = "power of two")]
    fn rejects_non_power_of_two() {
        let _: Ring<u8> = Ring::new(3);
    }

    #[test]
    fn drop_drains_live_elements() {
        let drops = Rc::new(Cell::new(0));
        #[derive(Debug)]
        struct Spy(Rc<Cell<u32>>);
        impl Drop for Spy {
            fn drop(&mut self) {
                self.0.set(self.0.get() + 1);
            }
        }

        let mut ring = Ring::new(4);
        for _ in 0..3 {
            ring.push(Spy(drops.clone())).unwrap();
        }
        assert_eq!(ring.pop().map(|s| s.0.get()), Some(0));
        drop(ring);
        // Two still queued at drop time plus the one popped and dropped.
        assert_eq!(drops.get(), 3);
    }

    #[test]
    fn scoped_split_transfers_everything() {
        let mut ring = Ring::new(64);
        std::thread::scope(|scope| {
            let (producer, consumer) = ring.split();
            scope.spawn(move || {
                let mut next = 0u64;
                while next < 10_000 {
                    if producer.push(next).is_ok() {
                        next += 1;
                    } else {
                        std::hint::spin_loop();
                    }
                }
            });
            scope.spawn(move || {
                let mut expected = 0u64;
                while expected < 10_000 {
                    match consumer.pop() {
                        Some(value) => {
                            assert_eq!(value, expected);
                            expected += 1;
                        }
                        None => std::hint::spin_loop(),
                    }
                }
            });
        });
        assert!(ring.is_empty());
    }
}
