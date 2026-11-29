//! Crude throughput probe: one producer, one consumer, fixed message count.
//!
//! Run with `cargo run --release --example throughput`. Numbers are only
//! meaningful on the machine that produced them.

use std::hint::spin_loop;
use std::time::Instant;

use tiny_ringbuf::Ring;

const MESSAGES: u64 = 5_000_000;
const CAPACITY: usize = 1024;

fn main() {
    let mut ring = Ring::new(CAPACITY);
    let started = Instant::now();

    std::thread::scope(|scope| {
        let (producer, consumer) = ring.split();

        scope.spawn(move || {
            let mut next = 0u64;
            let mut idle = 0u32;
            while next < MESSAGES {
                match producer.push(next) {
                    Ok(()) => {
                        next += 1;
                        idle = 0;
                    }
                    Err(_) => {
                        // Yield once in a while so the probe also works on hosts
                        // with fewer cores than threads.
                        idle += 1;
                        if idle % 64 == 0 {
                            std::thread::yield_now();
                        } else {
                            spin_loop();
                        }
                    }
                }
            }
        });

        scope.spawn(move || {
            let mut expected = 0u64;
            let mut idle = 0u32;
            while expected < MESSAGES {
                match consumer.pop() {
                    Some(value) => {
                        assert_eq!(value, expected);
                        expected += 1;
                        idle = 0;
                    }
                    None => {
                        idle += 1;
                        if idle % 64 == 0 {
                            std::thread::yield_now();
                        } else {
                            spin_loop();
                        }
                    }
                }
            }
        });
    });

    let elapsed = started.elapsed();
    let per_second = MESSAGES as f64 / elapsed.as_secs_f64();
    println!(
        "{MESSAGES} messages through {} slots in {:.3} ms: {:.1} M msg/s",
        CAPACITY,
        elapsed.as_secs_f64() * 1e3,
        per_second / 1e6
    );
}
