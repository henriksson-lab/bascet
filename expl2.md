Reader and debarcode batch design
=================================

The pipeline should use two different batch concepts:

1. `ReadBatch`: ownership, memory, and decoded-chunk lifetime unit.
2. `WorkBatch`: CPU scheduling unit.

The disk chunk, reader batch, and Rayon task should not all be the same thing.

Data model
----------

Keep reader output as large batches that preserve arena-backed records:

```rust
struct ReadBatch {
    records: Vec<Budgeted<fastq::Record>>,
}
```

R1 and R2 each produce a `ReadBatch` from however many decoded chunks are needed
to reach approximately 50k reads. Records still borrow from arenas; permits keep
the decoded chunks alive.

The router pairs large batches:

```rust
struct PairedReadBatch {
    r1: ReadBatch,
    r2: ReadBatch,
}
```

That paired batch should not become one debarcode job. Instead, create views into
the paired batch:

```rust
struct PairedReadWork {
    batch: Arc<PairedReadBatch>,
    range: Range<usize>,
}
```

The router or debarcode dispatcher receives one 50k paired batch and emits, for
example, ten `PairedReadWork { range: 0..5000, ... }` jobs. Each Rayon job
iterates only its range.

This gives:

* no individual reads across channels,
* no copying read data,
* arena lifetimes attached to the parent batch,
* enough Rayon tasks to balance CPU,
* no dependence on R1/R2 having the same decoded chunk boundaries or record
  counts per chunk.

Ownership
---------

The paired parent batch should be behind an `Arc`, and work items should hold
clones:

```rust
let paired = Arc::new(PairedReadBatch { r1, r2 });

for range in chunk_ranges(0..paired.len(), 5_000) {
    submit(PairedReadWork {
        batch: Arc::clone(&paired),
        range,
    });
}
```

All underlying read permits live until the last work item finishes. This is
conservative and simple. It may retain the full 50k batch while only the last
slice is running, but byte permits keep it bounded.

Avoid
-----

Do not split the actual `Vec<Budgeted<Record>>` into smaller owned vectors unless
needed. Splitting moves ownership around and makes permit accounting noisier.
Prefer range views over one shared parent.

Do not pass individual records through channels. That increases channel overhead,
clone/refcount traffic, and makes backpressure harder to reason about.

Where to split
--------------

Split at the debarcode dispatcher, not in the readers.

Readers should care about:

* decoding,
* parsing,
* arena and permit accounting,
* sending reasonably large batches.

Debarcode dispatch should care about:

* converting paired batches into CPU work units,
* keeping Rayon fed,
* preserving order if needed.

Sizing
------

Use two separate constants initially:

```rust
const READ_BATCH_RECORDS: usize = 50_000;
const DEBARCODE_WORK_RECORDS: usize = 5_000;
```

With 30 threads, 50k read batches become 10 debarcode tasks. If the read-pair
queue has a few paired batches, Rayon has enough work without making reader or
channel overhead large.

A reasonable first range for `DEBARCODE_WORK_RECORDS` is 2k to 10k. Start with
5k.

Memory semantics
----------------

The memory permit should stay on the `ReadBatch` records, not on each work
range. A `PairedReadWork` holds `Arc<PairedReadBatch>`, so the parent keeps all
records and permits alive. When all work ranges finish, the parent drops and
releases the decoded chunk memory.

That matches the real lifetime: record slices are valid as long as the parent
batch exists.

Core principle
--------------

Read batches should be sized for I/O, decode, and parser efficiency. Work batches
should be sized for Rayon scheduling and load balancing. They are different
units, and separating them with `Arc + range` gives both without copying reads.
