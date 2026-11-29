//! Batch transfer API, including the wrap-around and clamping edges.

use std::hint::spin_loop;

use tiny_ringbuf::Ring;

#[test]
fn push_slice_clamps_at_capacity() {
    let mut ring = Ring::new(4);
    let (producer, consumer) = ring.split();
    let values = [1u32, 2, 3, 4, 5, 6];

    assert_eq!(producer.free(), 4);
    assert_eq!(producer.push_slice(&values), 4);
    assert_eq!(producer.free(), 0);
    assert_eq!(producer.push_slice(&values[4..]), 0);

    let mut out = [0u32; 6];
    assert_eq!(consumer.pop_slice(&mut out), 4);
    assert_eq!(&out[..4], &[1, 2, 3, 4]);
    assert_eq!(consumer.available(), 0);
}

#[test]
fn pop_slice_clamps_at_fill_level() {
    let mut ring = Ring::new(8);
    let (producer, consumer) = ring.split();
    producer.push_slice(&[9u32, 8, 7]);

    let mut out = [0u32; 8];
    assert_eq!(consumer.pop_slice(&mut out), 3);
    assert_eq!(&out[..3], &[9, 8, 7]);
    assert_eq!(consumer.pop_slice(&mut out), 0);
}

#[test]
fn batch_crosses_the_array_boundary_in_order() {
    let mut ring = Ring::new(4);
    let (producer, consumer) = ring.split();

    // Move head to the last slot so the next batch wraps immediately.
    producer.push_slice(&[1u32, 2, 3]);
    let mut warmup = [0u32; 3];
    assert_eq!(consumer.pop_slice(&mut warmup), 3);
    assert_eq!(warmup, [1, 2, 3]);

    let values = [10u32, 11, 12, 13];
    assert_eq!(producer.push_slice(&values), 4);

    let mut out = [0u32; 4];
    assert_eq!(consumer.pop_slice(&mut out), 4);
    assert_eq!(out, values);
}

#[test]
fn empty_slice_is_a_no_op() {
    let mut ring = Ring::new(2);
    let (producer, consumer) = ring.split();
    let empty: [u32; 0] = [];
    let mut out: [u32; 0] = [];

    assert_eq!(producer.push_slice(&empty), 0);
    assert_eq!(consumer.pop_slice(&mut out), 0);
    assert!(ring.is_empty());
}

#[test]
fn batches_survive_a_thread_handover() {
    const CHUNK: usize = 16;
    const BATCHES: u64 = 2_000;

    let mut ring = Ring::new(64);
    std::thread::scope(|scope| {
        let (producer, consumer) = ring.split();

        scope.spawn(move || {
            let mut next = 0u64;
            for _ in 0..BATCHES {
                let chunk: [u64; CHUNK] = std::array::from_fn(|i| next + i as u64);
                let mut sent = 0;
                while sent < CHUNK {
                    sent += producer.push_slice(&chunk[sent..]);
                    if sent < CHUNK {
                        spin_loop();
                    }
                }
                next += CHUNK as u64;
            }
        });

        scope.spawn(move || {
            let mut received = 0u64;
            let mut buf = [0u64; CHUNK];
            while received < BATCHES * CHUNK as u64 {
                let taken = consumer.pop_slice(&mut buf);
                for &value in &buf[..taken] {
                    assert_eq!(value, received);
                    received += 1;
                }
                if taken == 0 {
                    spin_loop();
                }
            }
        });
    });
}
