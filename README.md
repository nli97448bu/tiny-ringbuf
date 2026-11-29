# tiny-ringbuf

A lock-free single-producer single-consumer (SPSC) ring buffer with a fixed,
compile-time-allocated capacity.

## Why

Handing values between two threads is usually a channel, and a general channel
carries locks, allocation, or both. If the topology is really one writer and one
reader and the capacity is known up front, the queue needs only two counters:
the producer stores `tail`, the consumer stores `head`, and neither ever blocks
the other. That is the whole point of this crate. It is small on purpose, and it
does not try to be MPMC.

Use it for log shipping, telemetry batches, IO submission queues, or anything
where the ring size is a deliberate decision rather than a guess.

## Invariants

* `capacity` is a non-zero power of two; `Ring::new` panics otherwise.
* `tail - head <= capacity`; both counters only move forward and are compared
  with wrapping arithmetic.
* Only the producer writes `tail`, only the consumer writes `head`.
  `Ring::split` hands out two halves that enforce "one push end, one pop end".
* Slots in `head..tail` are initialized, the rest are not. `Drop` drains exactly
  the initialized ones.
* No allocation after construction.

## Failure modes

* **Full ring.** `push` returns the value in `Err`. The buffer does not grow and
  does not block; backpressure policy belongs to the caller.
* **Two producers or two consumers.** Not detected at runtime: the counters are
  corrupted silently. Always go through `split`.
* **Wrong-side drops.** A popped `T` is dropped on the consumer thread, and
  leftovers are dropped on whichever thread drops the `Ring`. Types pinned to an
  owning thread need an explicit drain.
* **Counter wraparound** after 2^64 messages is not a practical concern, but it
  is why the indices are `usize` and wrap instead of resetting.
* **`T` size** is `capacity * size_of::<T>()`; there is no upper bound check.

## Install

```toml
[dependencies]
tiny-ringbuf = { git = "https://github.com/nli97448bu/tiny-ringbuf" }
```

## Usage

```rust
use tiny_ringbuf::Ring;

let mut ring = Ring::new(1024);
let (producer, consumer) = ring.split();

std::thread::scope(|scope| {
    scope.spawn(move || {
        for seq in 0..100u32 {
            while producer.push(seq).is_err() {
                std::hint::spin_loop();
            }
        }
    });
    scope.spawn(move || {
        for _ in 0..100 {
            while let None = consumer.pop() {
                std::hint::spin_loop();
            }
        }
    });
});
```

Single-threaded use is also available through `Ring::push` and `Ring::pop` while
no halves are alive.

Bulk transfers amortize the two atomic stores per batch:

```rust
let sent = producer.push_slice(&batch); // may be less than batch.len()
let taken = consumer.pop_slice(&mut buf); // may be less than buf.len()
```

Both return the number of elements moved. A short count means the other side is
behind, which is normal flow control; resubmit the remainder.

## Layout

```
src/lib.rs            crate docs, invariants, failure modes, re-exports
src/ring.rs           Ring, split, Producer, Consumer, drop logic, tests
src/padded.rs         cache-line padded atomic wrapper
tests/batch.rs        batch API, wrap-around and clamping cases
examples/throughput.rs throughput probe
```

## Benchmarks

`examples/throughput.rs` pushes 5,000,000 `u64` through 1,024 slots with one
producer thread and one consumer thread, checking each value in order:

```
cargo run --release --example throughput
5000000 messages through 1024 slots in 27.527 ms: 181.6 M msg/s
```

Measured on a single-vCPU Linux host (x86_64, rustc 1.75, release profile), so
the figure includes context-switch noise and is a floor rather than a ceiling.
The idle path spins and yields every 64 polls so the probe also finishes on
oversubscribed hosts.

Other useful measurements:

* `perf c2c` — `head` and `tail` are in separate cache lines; check that no line
  bounces between cores.
* vary `CAPACITY` in the example from 64 to 8192 to see where full-ring
  backpressure starts to dominate.

## License

MIT, see [LICENSE](LICENSE).
