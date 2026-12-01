// Copyright 2025 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Cost of `Block::decode_owned` against `Block::decode` for an uncompressed block (validation
//! branch only): a block that is a slice of a larger shared read buffer (copied by
//! `decode_owned`), and a block that owns an exact buffer (kept by both).

use std::hint::black_box;

use bytes::{BufMut, Bytes, BytesMut};
use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use risingwave_hummock_sdk::key::FullKey;
use risingwave_storage::hummock::{Block, BlockBuilder, BlockBuilderOptions, CompressionAlgorithm};

/// An HTTP read buffer of hyper can grow up to about 400 KiB.
const READ_BUFFER_SIZE: usize = 408 * 1024;

fn encode_block(target: usize) -> (Vec<u8>, usize) {
    let mut builder = BlockBuilder::new(BlockBuilderOptions {
        capacity: target,
        compression_algorithm: CompressionAlgorithm::None,
        ..Default::default()
    });
    let mut i = 0u64;
    while builder.approximate_len() < target {
        let key = format!("key-{i:012}");
        builder.add_for_test(
            FullKey::for_test(Default::default(), key.as_bytes(), 1),
            &[b'v'; 64],
        );
        i += 1;
    }
    let capacity = builder.uncompressed_block_size();
    (builder.build().to_vec(), capacity)
}

fn bench_block_decode_owned(c: &mut Criterion) {
    for target in [4 << 10, 64 << 10] {
        let (encoded, capacity) = encode_block(target);
        let kib = target >> 10;
        eprintln!("block_{kib}k: encoded {} bytes", encoded.len());

        // A read buffer shared with another handle, the block at its start.
        let mut read_buf = BytesMut::with_capacity(READ_BUFFER_SIZE);
        read_buf.put_slice(&encoded);
        read_buf.put_bytes(0, READ_BUFFER_SIZE - encoded.len());
        let read_buf = read_buf.freeze();
        let slice = read_buf.slice(0..encoded.len());

        let mut group = c.benchmark_group(format!("block_{kib}k"));
        group.bench_function("shared_buffer/decode", |b| {
            b.iter(|| Block::decode(black_box(slice.clone()), capacity).unwrap())
        });
        group.bench_function("shared_buffer/decode_owned", |b| {
            b.iter(|| Block::decode_owned(black_box(slice.clone()), capacity).unwrap())
        });
        group.bench_function("exact_buffer/decode", |b| {
            b.iter_batched(
                || Bytes::from(encoded.clone()),
                |buf| Block::decode(black_box(buf), capacity).unwrap(),
                BatchSize::SmallInput,
            )
        });
        group.bench_function("exact_buffer/decode_owned", |b| {
            b.iter_batched(
                || Bytes::from(encoded.clone()),
                |buf| Block::decode_owned(black_box(buf), capacity).unwrap(),
                BatchSize::SmallInput,
            )
        });
        group.finish();
        drop(read_buf);
    }
}

criterion_group!(benches, bench_block_decode_owned);
criterion_main!(benches);
