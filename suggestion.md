# Rayon-Centered Autobalancing for `debarcode`

## Problem

`debarcode` currently requires thread counts to be divided manually across pipeline stages:

- read
- debarcode
- sort
- write
- compress

This is brittle. The bottleneck changes with input compression, chemistry, barcode distribution, output compression level, storage, memory budget, and dataset size. Recent profiling showed BBGZ compression dominating one workload, but that will not always be true.

The better design is to stop assigning thread counts to individual stages and let Rayon balance CPU work.

## Goal

Make the normal user-facing controls:

```text
--threads N
--memory SIZE
```

Rayon should handle CPU scheduling. Bounded queues and memory permits should handle backpressure and memory limits.

Existing per-stage thread flags may remain temporarily as hidden/debug options, but they should not be part of the default execution model.

## Core Design

Use one Rayon pool for the whole command:

```rust
let pool = rayon::ThreadPoolBuilder::new()
    .num_threads(total_threads)
    .build()?;
```

The pipeline remains logically staged:

```text
input coordinator(s)
  -> bounded channel of compressed input blocks
read/decompress/parse tasks
  -> bounded channel of read batches
debarcode tasks
  -> bounded channel of decoded batches
sort tasks
  -> bounded channel of sorted chunks
compression tasks
  -> bounded channel of compressed blocks
writer task
```

But the CPU-heavy work is submitted as Rayon jobs rather than assigned to stage-specific thread pools.

Rayon then naturally gives more CPU time to whichever stage has ready work.

## Backpressure Instead of Thread Counts

The main controls should be bounded queue sizes:

```text
read_batches_in_flight
decoded_batches_in_flight
sort_chunks_in_flight
compressed_blocks_in_flight
```

These limits should be derived from `--memory`.

If compression falls behind, its queue fills. Upstream senders block. Rayon workers then stop producing more upstream work and help drain other ready jobs. This gives balancing without manually assigning `read=1`, `sort=1`, `compress=3`, etc.

## What Should Use Rayon

CPU-heavy units should be Rayon tasks:

- decompress a BGZF/BBGZ block
- parse FASTQ records from decompressed buffers
- build read batches
- debarcode a batch
- sort a chunk
- compress a BBGZ block or block group
- possibly compute histograms or other per-batch reductions

Reading should be treated as a first-class CPU stage at normal production thread counts. The blocking file-read coordinator should stay small, but decompression, FASTQ parsing, and batching should be Rayon work where the input format supports block-level parallelism. This matters less at `--threads=6`, but it will matter at `--threads=20..40`.

Example shape:

```rust
pool.scope(|scope| {
    scope.spawn(|scope| read_loop(scope, read_tx));
    scope.spawn(|scope| debarcode_dispatch_loop(scope, read_rx, decoded_tx));
    scope.spawn(|scope| sort_dispatch_loop(scope, decoded_rx, sorted_tx));
    scope.spawn(|scope| compression_dispatch_loop(scope, sorted_rx, compressed_tx));
    scope.spawn(|_| write_loop(compressed_rx, output));
});
```

Dispatch loops receive streaming input and submit bounded CPU tasks:

```rust
fn debarcode_dispatch_loop<'scope>(
    scope: &rayon::Scope<'scope>,
    read_rx: Receiver<ReadBatch>,
    decoded_tx: Sender<DecodedBatch>,
) {
    while let Ok(batch) = read_rx.recv() {
        let decoded_tx = decoded_tx.clone();
        scope.spawn(move |_| {
            let decoded = debarcode_batch(batch);
            decoded_tx.send(decoded).unwrap();
        });
    }
}
```

## Avoid Blocking the Rayon Pool

Avoid spawning many Rayon workers that sit forever in blocking `recv()` loops.

Poor shape:

```rust
for _ in 0..n {
    pool.spawn(|| loop {
        let item = rx.recv().unwrap();
        process(item);
    });
}
```

Better shape:

```rust
while let Ok(batch) = rx.recv() {
    scope.spawn(move |_| process(batch));
}
```

It is acceptable to have a small number of coordinator tasks that block on channels, but CPU-heavy work should be short enough for Rayon to steal effectively.

If coordinator blocking becomes a problem, use ordinary OS threads for coordinators and reserve Rayon for CPU work.

## Sorting

Sorting is naturally Rayon-friendly.

For internal sort work:

```rust
records.par_sort_unstable_by(compare_records);
```

For chunk-level sorting:

```rust
scope.spawn(move |_| {
    chunk.sort_unstable_by(compare_records);
    sorted_tx.send(chunk).unwrap();
});
```

The final merge/write path should remain ordered and either sequential or deliberately bounded.

## BBGZ Compression

Compression is likely the most important place to move to Rayon.

Instead of a writer owning a fixed number of compression threads, compression should be expressed as block tasks:

```text
writer prepares raw block
Rayon compresses block
writer emits compressed blocks in order
```

Use sequence numbers to preserve output order:

```rust
struct RawBlock {
    seq: u64,
    data: Vec<u8>,
}

struct CompressedBlock {
    seq: u64,
    data: Vec<u8>,
}
```

The final writer keeps a small reorder buffer:

```text
next_seq_to_write
pending: BTreeMap<u64, CompressedBlock>
```

When a compressed block arrives:

1. insert it into `pending`
2. write all consecutive blocks starting at `next_seq_to_write`
3. stop when the next block has not arrived yet

The reorder buffer must be bounded by memory permits.

The existing zlib stream lifecycle is important. A naive attempt to initialize a fresh zlib stream inside each Rayon task failed on the benchmark workload with `deflate failed: -2`. The safe migration should either:

- keep one compressor state per long-lived worker and only move scheduling around it
- replace the compression backend with a task-safe block compressor
- prove that the current zlib-ng stream initialization/reset path is valid inside Rayon tasks before enabling it

Do not land Rayon-backed BBGZ compression until the benchmark command completes and produces readable output.

## Memory Coupling

Autobalancing must respect `--memory`.

Each in-flight unit should have an approximate memory cost:

```text
read batch
decoded batch
sort chunk
raw compression block
compressed block
histogram state
```

Before creating or sending an in-flight unit, acquire memory capacity from a shared limiter. Release it when the unit is consumed.

This should replace most stage-specific thread budgeting as the mechanism that prevents runaway buffering.

Memory accounting should be conservative and based on allocation sites, not by walking records after the fact.

Principles:

- charge memory when reserving capacity
- release memory when the owned buffer leaves the pipeline
- prefer over-reserving to under-reserving
- attach memory permits to owned buffers with RAII

For example:

```rust
struct Budgeted<T> {
    value: T,
    permit: MemoryPermit,
}
```

Allocation-oriented estimates:

```text
read arena         sizeof-stream-arena
stream buffers     configured stream buffer capacity
sort chunk         planned sort chunk capacity
raw compression    raw block capacity
compressed block   compressed block capacity
codec workspace    conservative fixed per-task/per-worker estimate
```

This matches the existing allocation patterns better than estimating memory from individual FASTQ records. If a batch arena is allocated at 512 MiB, charge 512 MiB. If a compression arena is allocated from `sizeof-compress-buffer`, charge that configured capacity.

## CLI Shape

Normal mode:

```text
debarcode --threads 6 --memory 10GB ...
```

Optional debug/manual compatibility:

```text
debarcode --thread-mode manual \
  --countof-threads-read 1 \
  --countof-threads-debarcode 1 \
  --countof-threads-sort 1 \
  --countof-threads-write 1 \
  --countof-threads-compress 3 \
  ...
```

The default should be automatic Rayon scheduling.

## Migration Plan

1. Add conservative memory permits at the existing allocation sites.
2. Replace unbounded channels with bounded channels sized from memory permits.
3. Introduce a shared Rayon pool for CPU work.
4. Move read-side block decompression/parsing onto Rayon where the input format supports block-level parallelism.
5. Move debarcode batch processing onto Rayon tasks.
6. Move sort chunks onto Rayon tasks.
7. Refactor BBGZ compression after the zlib stream lifecycle is proven safe under the new scheduler.
8. Remove default per-stage thread budgeting from normal execution.
9. Keep per-stage thread options temporarily as hidden/debug compatibility controls.

## Recommended First Step

Start with conservative memory permits and bounded queues.

That gives Rayon useful backpressure later and is lower risk than immediately moving zlib compression. The implementation should charge memory at allocation sites:

```text
stream arena allocation
sort chunk allocation
compression raw block allocation
compression output block allocation
```

Once memory-bounded queues are in place, migrate read-side decompression/parsing and debarcoding to Rayon. BBGZ compression can follow once its stream state is safely isolated per task or per worker.
