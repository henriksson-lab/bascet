# getraw FASTQ Reader Data Structures

The `getraw` FASTQ reader is built from these layers.

## Input Decoder

`BBGZDecoder` reads block-zipped FASTQ.

Its internal shape is:

- One OS reader thread reads compressed BGZF/BBGZ blocks from disk.
- It parses each block header, finds `BC/BSIZE`, reads the full compressed block, and assigns a sequence number.
- Compressed blocks go into a bounded job queue.
- Decompression jobs run on the shared Rayon pool.
- Decompressed blocks are returned through an ordered result channel, so output bytes stay in file order.

So the decoder is parallel for decompression, but its public API is still:

```rust
decode_into(&mut [u8]) -> Decoded(n) | Eof | Error
```

## Stream

`Stream` wraps the decoder and parser.

Main fields:

- `inner_decoder_allocator: Arc<ArenaPool<u8>>`
  Owns reusable byte arenas for decoded data.

- `inner_decoder_buffer_rx: rtrb::Consumer<ArenaSlice<u8>>`
  Ring buffer receiving decoded byte chunks from the decoder worker.

- `inner_decoder_thread`
  An OS thread that repeatedly:
  - allocates an `ArenaSlice<u8>`
  - calls `decoder.decode_into(...)`
  - truncates the arena slice to actual decoded length
  - pushes it into the ring buffer

- `inner_parser: parse::Fastq`
  Holds parser state, mainly a cursor into the current decoded block.

- `inner_state: StreamState`
  Tracks whether the next record starts cleanly in the current block or spans two decoded blocks.

## ArenaPool / ArenaSlice

Decoded bytes are not copied into each record.

- `ArenaPool<u8>` is a fixed-size pool of reusable memory arenas.
- `ArenaSlice<u8>` is a slice allocated from that pool.
- `fastq::Record` stores borrowed slices into the arena data:
  - `Id`
  - `R0`
  - `Q0`
- Each record carries `ArenaView<u8>` backing references so the decoded bytes stay alive while records are downstream.

That is why read memory can remain bounded: records point into shared decoded arenas, and arenas are reusable once records drop.

## FASTQ Parser

`parse::Fastq` implements:

```rust
Parse<ArenaSlice<u8>, Item = fastq::Record>
```

For aligned records, it:

- starts at its cursor in the current decoded block
- finds 4 newline positions using `memchr`
- creates a `fastq::Record` with slices into that decoded block
- advances the cursor past the record

If it reaches the end of a decoded block before finding a full record, it returns `Partial`.

For spanning records, `Stream` passes both:

- the tail decoded block
- the next decoded block

Then `parse_spanning` copies the split record into a new arena allocation, creates one record backed by that combined slice, and resumes normal parsing.

## Query

`Stream::query::<fastq::Record>()` returns a `Query`.

Previously `getraw` did:

```rust
while let Ok(Some(record)) = q.next() { ... }
```

Now it does:

```rust
let records = q.next_batch(batch_capacity)?;
```

But currently `next_batch()` is still just a loop over `next_with()`. It changes the public shape to batch-oriented, but it does not yet add a specialized multi-record FASTQ parser.

## getraw Reader Queues

Each mate has:

- one reader coordinator thread
- one `Stream`
- one output channel of `BudgetedFastqRecordBatch`

For paired reads:

```text
R1 Stream -> Vec<Budgeted<fastq::Record>> -> r1_tx
R2 Stream -> Vec<Budgeted<fastq::Record>> -> r2_tx
```

Then the router consumes one batch from each side and forms:

```rust
BudgetedReadPairBatch {
    r1: Vec<Budgeted<fastq::Record>>,
    r2: Vec<Budgeted<fastq::Record>>,
}
```

The important point: decompression is parallel, but each mate still has one `Stream` parser consuming decoded blocks in order.
