# Block cache read buffers

| | |
|---|---|
| Kind | engine |
| Branch | `fork/block-cache-exact-buffers` |
| Status | candidate |
| Configuration | none |

## Summary

A block kept in the block cache no longer keeps alive the read buffer it came from. The cache
charged only the bytes of the block while the process held the whole buffer of the read, so the
block cache took about twice its capacity with an S3-like object store over HTTP, and far more with
the local file system engine.

## Motivation

A block read from the object store arrives as a slice of the buffer of the read: the HTTP read
buffer of the client (hyper, up to about 400 KiB; OpenDAL returns a single frame as is), or the
2 MiB buffer that the file system reader of OpenDAL 0.55 reserves for every read. An uncompressed
block (the default of the lower levels) was decoded as a slice of that buffer
(`Block::decode`), so the whole buffer stayed alive as long as the block was cached. The weigher
of the cache (`Block::estimated_memory_weight`) counts the block's own bytes, hence a cache that
holds more memory than its capacity and a node whose memory is held outside what the memory
manager can evict (see [memory manager exhausted warning](memory-manager-exhausted-warning.md)).
In a memory analysis of a standalone node: about 640 MiB of HTTP read buffers with an Azure Blob
Storage emulator, about 10 GiB of file read buffers with the local file system; about 20 and
65 MiB with a prototype that copied every block.

The prefetch path (`SstableStore::prefetch_blocks`, used by large scans) already copied every
block out of its read; the single-block path (`get_block_response`: point gets, lookups, iterators
of the streaming state tables) did not.

## What it does

`src/storage/src/hummock/sstable/block.rs`, `sstable_store.rs`, `sstable/writer.rs`:

- `Block::decode_owned` decodes a block that outlives its read. It keeps the input buffer only if
  it is the only handle to an allocation that ends where the block ends (`Bytes::try_into_mut`
  succeeds and the capacity equals the length), and copies the block out otherwise;
- `Bytes` does not expose the size of the allocation behind a slice, so "much larger than the
  block" cannot be measured: a buffer still shared with another handle, or followed by spare
  capacity, is copied whatever its size. The copy is one `memcpy` of the block right after an
  object store read that costs orders of magnitude more, see the measurements;
- a buffer assembled for the read alone (several network frames concatenated by OpenDAL or the
  S3 client, a block built in memory by an SST writer) passes the check and is not copied;
  compressed blocks are decompressed into a buffer of their exact size and never copied;
- used by `get_block_response` when the block goes into the cache (fill policy), and by the SST
  writers for the raw blocks they put into the cache. SST metadata is decoded into owned
  structures and was not affected; the blocks written to the disk cache by the refiller do not
  stay in memory.

The bytes charged by the cache are then the bytes the block keeps alive, up to the 9-byte trailer
of a block kept in place.

## Measurements

Validation run 46648543420 (`proto/memory-small-fixes-ci`, release binary of run 46638938463:
`rc12-assembly` with both memory branches, standalone node, block cache of 256 MiB, a table of 3 million rows, phases
A B A B A B on the same data; A decodes cached blocks as slices as before, through a switch of the
validation branch only). After a lookup join of 300 000 rows and 20 000 point queries, the cache
charged about 340 MiB in every phase:

| Store | jemalloc allocated, A (before) | B (this change) |
|---|---|---|
| Azure Blob Storage emulator | about 725 MiB | about 380 MiB |
| MinIO | about 440 MiB | about 385 MiB |

Read cost: the lookup join (about 6 s), the point queries (about 23 to 27 s) and the full scans
(about 2 s) take the same time in A and B within 1 to 2 %, the spread between runs. Micro-benchmark
(run 46638938463, job `bench`): decoding a 64 KiB block takes about 4.4 µs as a slice and 5.5 µs
with the copy; a block that owns an exact buffer is not copied (4.9 µs either way).

## Correctness / safety argument

The content of a block is unchanged; only the buffer that holds it changes. A copy is an exact
`Vec`. A buffer kept in place is uniquely owned, so no other handle can observe or extend it.

## Tests

`block.rs`: an exact buffer is kept (same pointer); a block in a 2 MiB buffer is copied while the
slice decode keeps the 2 MiB alive; a block shared with another handle (first or last in its
buffer) is copied; compressed blocks; `exact_buffer` cases (spare capacity, shared, static). Each
test checks that the bytes the block keeps alive are at most the charged bytes plus the 9-byte
trailer. Storage library and integration tests pass (run 46638938463).

## Limits and risks

- The part of an allocation before the block is not visible either: a uniquely owned buffer whose
  end is the end of the block but whose front was sliced off and dropped by the producer would be
  kept with that front. None of our readers does so except by coincidence (a response that ends
  exactly at the end of the HTTP read buffer).
- A uniquely owned exact buffer from a pooled reader that still holds an empty handle on the same
  allocation (OpenDAL 0.59 file reader) is copied although it would not need to be.

## Upstream relation

Upstream `main` (checked at `f90b6eae91`) still decodes the single-block path as a slice, so the
HTTP case remains there. Its file system case is gone with OpenDAL 0.58 and later (#26780,
#27393): the reader reads into a buffer of the requested size. Taking that upgrade instead would
mean bumping OpenDAL from 0.55 to 0.59 with the API changes of #26780 (18 files of the object
store) and the rewrite of the concurrency limit of #27393, and would not fix the HTTP case. The
change could be proposed upstream; not proposed yet.
