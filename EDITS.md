# Investigation: bascet align RSS bloat

## Status: open. The proposed BBGZ buffer pool fix did not work.

## What we know

`bascet align` peaks at ~68 GiB RSS while the equivalent `bascet exttool bwa-mem2`
(which calls the same translated `mem_process_seqs`) plateaus at ~17 GiB on the
same workload. We ruled out:

- the writer (stubbing the SAM/RecordBuf output path left RSS unchanged at ~68 GiB)
- the alignment library API (FASTQ-input bypass through the same downstream
  pipeline plateaued at 11.8 GiB — even lower than exttool)
- the BBGZ thread count (forcing `countof_threads=1` still gave ~68 GiB)
- the global allocator (mimalloc gave 68 GiB; glibc gave 68 GiB; jemalloc gave 72 GiB)
- the input batch lifetime (early `drop(batch)` did not help)
- thread count for the align step (4, 8, 40 threads all give ~65–68 GiB)

`pmap` of the running process consistently shows **~928 anonymous 64-MiB
mappings = ~57 GiB** of glibc per-thread arena chunks (91% of total RSS) when
reading TIRP, but **0 such mappings** when reading FASTQ via the same
downstream pipeline.

## What didn't fix it

I implemented a per-thread buffer pool for `BBGZDecoder`'s compressed and
decoded `Vec<u8>`s — return channels so workers reuse buffers instead of
freshly allocating per BGZF block. Counters confirm the pool is wired in
correctly:

```
compressed_pool_hits=964394   compressed_pool_misses=4         (perfect reuse)
decoded_pool_hits=230         decoded_pool_misses=964167       (94% miss rate)
```

The compressed side reuses ~100% because the reader is gated by `job_tx`
(bounded). The decoded side fails because the consumer is too slow to recycle
buffers back into the pool fast enough; workers race ahead and allocate fresh.
Bounding the result-channel slowpath and shrinking the fastpath constant did
not change peak RSS either — the resulting pmap still showed ~930 64-MiB
arenas.

The patch has been reverted.

## What this implies

The 64-MiB arenas are not driven solely by `BBGZDecoder` allocations. Other
high-rate ~64-KiB `Vec<u8>` allocation sites in the TIRP-reading pipeline
contribute. Plausible suspects, not yet isolated:

- **`noodles_bgzf::MultithreadedWriter`** (BAM output side) allocates a fresh
  `Vec<u8>` per compressed block in
  `crates/.../noodles-bgzf-0.46.0/src/io/multithreaded_writer.rs:234`
  (`fn compress`). 8 writer worker threads × ~30 K blocks/sec = 240 K alloc/sec.
- **`bwa-mem2-pure-rs`** internal per-batch allocations (`bseq1_t.name`,
  `bseq1_t.seq`, `bseq1_t.qual`, `bseq1_t.seq_nt4`, SAM `Box<str>`) churn at
  every batch — ~7 allocations × 1.2 M reads = 8.4 M allocations per batch.
- **`noodles RecordBuf`** parsing in `align_and_parse_bwa_mem2_batch` allocates
  owned `BString` / `Vec<u8>` per record × 1.2 M records.

Why the FASTQ-bypass doesn't bloat: the FASTQ-input branch uses
`seq_io::FastqReader` which reads through one shared buffer that gets refilled
in place. No 64-KiB Vec churn from the reader side. The downstream pipeline
(BWA + RecordBuf + writer) is the same as the TIRP path, and yet there are
zero 64-MiB arenas — which means **reader-side churn is the necessary
trigger** even if it's not the only contributor. With reader churn, glibc
spawns per-thread arenas; once spawned, they don't shrink, and other allocators
fill them.

## Reference data

| Configuration                                  | Peak RSS @ 40 threads | bytes/base |
|------------------------------------------------|-----------------------|------------|
| Stock `bwa-mem2.avx512bw`                      | 12.3 GiB              | —          |
| `bascet exttool bwa-mem2` (162s, 40 M pairs)   | 17 GiB (plateau)      | —          |
| `bascet align` (current, mainline)             | 68 GiB                | ~515       |
| `bascet align`, FASTQ-bypass (no TIRP path)    | 11.8 GiB              | ~52        |
| `bascet align`, MALLOC_ARENA_MAX=1             | 57 GiB                | —          |
| `bascet align`, jemalloc preload               | 72 GiB                | —          |
| `bascet align`, BBGZ countof_threads=1         | 68 GiB                | —          |
| `bascet align`, BBGZ buffer pool (this attempt)| 68 GiB                | ~515       |

`pmap` of the running 68-GiB process: 928 anonymous 64-MiB mappings = 57 GiB
of glibc per-thread arena chunks.

## Possible next steps

1. **Patch all the per-block `Vec<u8>` allocation sites at once**, not just
   BBGZDecoder: the same return-channel pattern in
   `noodles_bgzf::MultithreadedWriter` (would need a vendored fork or upstream
   PR), in our `BwaReadBatch` arena, and in the RecordBuf parsing path. Risk:
   touching upstream noodles code.
2. **Pre-warm a single glibc arena** by setting `MALLOC_ARENA_MAX=1` *and*
   `MALLOC_TRIM_THRESHOLD_=131072` (forces aggressive page return). The
   single-arena run we did was at 57 GiB, but that didn't have the trim
   threshold tuned. Worth a follow-up measurement.
3. **Use exttool internally**: TIRP-to-FASTQ converter pipe → `bwa-mem2`
   subprocess → SAM stdout → parse. Gives 17 GiB peak guaranteed, costs a
   subprocess + IPC overhead.
4. **Profile with heaptrack** to nail down the exact dominant allocation
   site(s) instead of inferring from `pmap` arena chunks. This requires
   building with debug symbols and running heaptrack on a single batch.

## Files touched

- `crates/bascet-io/src/codec/bbgz/decode.rs` — buffer pool was applied then
  fully reverted to original state.
- `crates/bascet-core/src/utils/channel/ordered.rs` — slowpath bound was
  applied then reverted.

Both files are now identical to before this investigation started.
