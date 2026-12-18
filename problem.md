# BWA-MEM2 alignment driver redesigns

## Sync TIRP reader (Attempt 3, 2026-05-03) — WIN

Goal: prove the bloat is from the **concurrent** reader thread (Stream +
decode_worker) by replacing it with a synchronous reader on the main thread.
Bgzf decompression done by `noodles::bgzf::io::Reader` (single-threaded);
TIRP records parsed by manual tab-splitting on the main thread between
`process_batch` calls. No background reader thread, no `Stream`, no
`ArenaPool`, no `BBGZDecoder` workers.

### Result

| Configuration | Peak RSS | 64-MB arenas | Throughput |
|---|---|---|---|
| `bascet align` (mainline)             | 68 GiB | ~928 | 9 M reads / 60 s  |
| **`bascet align` + sync TIRP reader** | **14 GiB** | **0** | **56 M reads / 150 s** |
| Stock `bwa-mem2.avx512bw` (reference) | 12 GiB | 0 | — |
| `bascet exttool bwa-mem2` (reference) | 17 GiB | 0 | — |

**~5× memory reduction, ~3× throughput improvement, lower than even exttool.**

### Diagnosis confirmed

The bloat in mainline was the concurrent `Stream` + `decode_worker`
background thread allocating `Vec<u8>`s simultaneously with the alignment
threads. glibc spawned per-thread arenas to avoid lock contention; each
arena rounded up to 64 MiB and never returned to the OS. Removing the
concurrency removes the trigger.

### Status

Implemented in `align_bwa_stock_driver.rs`. Activated by
`BASCET_BWAMEM2_STOCK_SAM=/path/to/output.sam`. Output is plain SAM text;
cell-barcode info preserved in read names (`cell_id:umi:num`); user can
post-process to BAM externally.

### Remaining work

1. **BAM output with cell tags** — currently writes plain SAM with embedded
   read-name tags. To match the existing align command's BAM output with
   `CB:Z` / `UB:Z` tags, add a writer thread that parses SAM → tagged
   `RecordBuf` → BAM via noodles. Need to verify the writer thread doesn't
   re-introduce concurrent allocation (likely fine if it's a single thread
   running mostly when alignment isn't allocating heavily).
2. **Make this the default codepath** once #1 is in. The current mainline
   path (Stream + BBGZDecoder + BAM pipeline) can be dropped or kept as a
   fallback.
3. **Cell tag injection from `cell_id:umi:num` read names** in the SAM/BAM
   writer.

## Stock-driver port with TIRP reader (Attempt 2, 2026-05-03)

Goal: replicate stock `bwa-mem2`'s `process()` driver (single-threaded outer
loop, per-batch worker_t reuse, SAM text output to file) but with a TIRP
reader instead of kseq-FASTQ. Hypothesis: matches `bascet exttool bwa-mem2`'s
~17 GiB peak RSS.

Implementation: `crates/bascet-cli/src/command/align_bwa_stock_driver.rs`,
gated by `BASCET_BWAMEM2_STOCK_SAM=/path/to/output.sam`. When set, bypasses
the BAM pipeline entirely and writes plain SAM text. Cell-barcode info is
preserved in read names (`cell_id:umi:num`); user can post-process to BAM
externally.

### Result: also did not help memory.

| Configuration | Peak RSS | Notes |
|---|---|---|
| `bascet exttool bwa-mem2` (FASTQ via kseq) | 17 GiB | reference |
| `bascet align` (default, TIRP via BBGZ + BAM out) | 68 GiB | mainline |
| `bascet align` + `BASCET_BWAMEM2_STOCK_SAM=...` (TIRP via BBGZ, SAM out) | **70 GiB** | new |
| `bascet align` + `BASCET_BWAMEM2_STOCK_SAM=...` + BBGZ countof_threads=1 | **70 GiB** | reader threads minimized |

Even with single-threaded BBGZ + single-threaded outer loop + SAM-text output
(no BAM, no `output_pool`, no `bgzf::MultithreadedWriter`), peak RSS stays at
~70 GiB.

### Diagnosis: the TIRP reader infrastructure itself is the culprit

`pmap` of the stock-driver run at t=25s, **before any alignment batch
completed** (still reading the first batch):

- 216 anonymous **64 MiB** mappings = 13.5 GiB of glibc per-thread arena
  chunks.
- ~5 GiB index + ~2 GiB `ref_string` + ~256 MiB Stream `ArenaPool` mmap.
- 4 reader-side threads (main, `BBGZRead@0`, `BBGZDecode@0`, Stream's
  `decode_worker`) — they collectively spawn the 216 arenas via aggressive
  per-block `Vec<u8>` churn.

Compare to `bascet exttool bwa-mem2` at t=30s (same alignment workload, same
allocator):

- **0** 64 MiB arenas. Total RSS 14 GiB.
- 81 threads (more than ours), but kseq's single-buffer reader plus stock's
  C-style allocation patterns trigger zero glibc per-thread arena spawning.

So replacing the **driver** with stock's pattern doesn't help — the **reader
pipeline** (`BBGZDecoder` + `Stream` + `ArenaPool` + `Tirp` parser) is what
creates the 64-MiB-arena allocation pattern. Any pipeline using
`BBGZDecoder` + `Stream` will exhibit this, regardless of downstream
threading model.

### What would actually fix it

A custom synchronous TIRP reader that mirrors kseq's "one buffer, refilled
in place" pattern: open the file directly, decompress BGZF blocks
synchronously into a single reusable buffer, parse TIRP records into
`bseq1_t` directly. No Stream pipeline, no `ArenaPool` mmap, no per-block
Vec churn. Estimated memory: ~15–18 GiB peak (matching exttool +
`build_ref_string`).

Cost: ~200 lines of new reader code, possibly losing some throughput from
unparalleled BGZF decode (acceptable on small inputs, may matter on huge
ones).

## Per-chunk pipelining of bwa-mem2-rs from bascet's `align_bwa.rs`

## Status (2026-05-03): Implemented and measured. Did not deliver expected memory/throughput improvement. Kept in tree behind `BASCET_BWAMEM2_PIPELINED=1` env var for future revisit.

## Empirical result

| Backend | Peak RSS (40 threads) | Throughput |
|---|---|---|
| Original `mem_process_seqs` (default) | 68.7 GiB | ~9 M reads / 60 s |
| Pipelined per-chunk (`BASCET_BWAMEM2_PIPELINED=1`) | 69.9 GiB | ~9 M reads / 60 s |

Same memory, same throughput. The hypothesis that **per-task `mem_cache` would
reduce per-thread workspace bloat** was wrong. Per-task `mem_cache::default()`
shifts the allocation pattern from "one large workspace per worker thread,
reused" to "many small workspaces per chunk, allocated and dropped". glibc's
per-thread arenas retain freed buffers in either case, so the net memory is
the same.

## What we kept

- `align_bwa_pipelined.rs` — full Option A implementation (per-chunk
  `kernel1+kernel2` → global `mem_pestat` → per-chunk PE SAM).
- `BwaMem2Backend` enum in `align_bwa.rs` switches between the original
  `MemAligner` and the new `PipelinedAlignerState` based on
  `BASCET_BWAMEM2_PIPELINED=1`.
- `ensure_mem_cache_slots` private helper (mirror of upstream's private
  `ensure_mem_cache_thread_slots`) — required because some PE-SAM kernels
  index per-tid slots without auto-grow and panic if they're missing.

## What it would take to actually move the needle

The bloat is structural: 60+ rayon worker threads each touch glibc heap from
a heavy alloc/free workload, and glibc spawns ~14 × 64 MB arenas per thread.
Restructuring `mem_process_seqs` shifts allocations between actors but
doesn't change the total number of threads doing per-block churn. To reduce
arena count you'd need to either:

- consolidate allocation onto fewer threads (which costs throughput), or
- patch every per-block `Vec<u8>` allocation site across the pipeline
  (BBGZDecoder, noodles bgzf::MultithreadedWriter::compress, bwa-mem2 mmc,
  RecordBuf parsing) to reuse buffers — touches three crates.

## Goal

Replace `mem_api::align_pairs_into_indexed`'s call to `mem_process_seqs`
(which runs three rayon scopes with global barriers between `worker_bwt`,
`worker_aln`, `worker_sam`) with our own driver that fans out N **per-chunk
tasks**, each doing `bwt → aln → sam` end-to-end. A reordering buffer in
front of the writer reassembles output in input order.

Motivations:
- Eliminate the 3× rayon `scope.spawn(N tasks)` barrier cost per batch
  (~5–10 ms each on small batches).
- Give each task its **own** small `mem_cache` instead of sharing a big
  `worker_t.mmc` indexed by `tid`. Total `mmc` footprint becomes
  `N_chunks × per_chunk_mmc` instead of `N_threads × max-ever-per-thread_mmc`.
- Make small batches viable for memory-tight runs without losing CPU.

No fork of `bwa-mem2-pure-rs` needed — every kernel function we need is
already `pub` under `bwa_mem2_rs::generated::*`.

## Confirmed signatures (we can call from our crate as-is)

| Function | Per-task `&mut mmc` works? | Notes |
|---|---|---|
| `mem_kernel1_core` (BWT/seed) | ✅ | tid-indexed slots are `resize_with`-grown on demand |
| `mem_kernel2_core` (chain extension) | ✅ | needs `ref_string: &[u8]` — share via `Arc<[u8]>` |
| `mem_sam_pe_batch_pre` | ✅ | tid-indexed accumulators |
| `mem_sam_pe_batch` | ✅ | uses `thread_local! WORKER_SAM_ALN_SCRATCH` (auto-per-rayon-worker, fine) |
| `mem_sam_pe_batch_post` | ✅ | tid-indexed accumulators |
| **`mem_pestat`** | ⚠️ | **needs all `regs` globally** to estimate PE insert-size distribution |

The trick: every kernel function takes `mmc: &mut mem_cache` plus
`tid: i32`. Internally it does
`mmc.<vec_field>.resize_with(tid_usize + 1, …)` — i.e. it auto-grows the
per-tid slot on demand. So if each task creates its **own**
`mem_cache::default()` and passes `tid=0`, only slot 0 is ever touched and
the cache holds exactly one chunk's working set. Total memory across N
chunks running on K threads is `N × per_chunk_mmc` (chunks are
independent), bounded by however many are concurrently in flight.

## The one obstacle: `mem_pestat`

`mem_pestat(opt, l_pac, n, &regs, &mut pes)` walks the entire `regs[]` once
to fit a paired-end insert-size distribution. The PE SAM functions
(`mem_sam_pe_batch_pre/_batch/_batch_post`) all consume that `pes`. Three
workable options:

**Option A: 2-pass with a single global join.** Each task does
`kernel1 + kernel2` and stops. Once all done, run `mem_pestat` serially on
the full `regs[]`. Then all tasks do `pe_batch_pre + sort_classify +
pe_batch + pe_batch_post`. Result: **1 global barrier instead of 3**, no
other algorithm change. Recommended starting point.

**Option B: Sample-based pestat.** Run a leading chunk's worth of
`kernel1+kernel2` synchronously, compute `pes` from those regs, cache it.
All subsequent chunks (and possibly all subsequent batches) use the cached
`pes`. The original C bwa-mem2 already supports passing pre-computed `pes0`
via `mem_process_seqs`'s argument — so caching pes across batches is
upstream-supported. Result: **zero global barriers** at the cost of
slightly less accurate insert-size stats for the first batch.

**Option C: Skip pestat and pass `None` (uses default).** Worst alignment
quality of the three; not recommended for production.

## Pseudocode (Option A)

```rust
use bwa_mem2_rs::generated::{
    bwa_h::bseq1_t,
    bwamem_cpp::{mem_kernel1_core, mem_kernel2_core, with_current_rayon_pool},
    bwamem_h::{mem_alnreg_v, mem_cache, mem_chain_v},
    bwamem_pair_cpp::{mem_pestat, mem_sam_pe_batch_pre, /* mem_sam_pe_batch, */ mem_sam_pe_batch_post},
};

fn align_pairs_pipelined(
    opt: &mem_opt_t,
    fmi: &FMI_search,
    ref_string: &Arc<[u8]>,
    pairs: &[MemReadPair],
    chunk_size: usize,            // e.g. 1024 pairs ≈ 2K reads
    sink: impl Fn(usize, &str),   // (pair_index, sam_line)
) -> Result<()> {
    let mut seqs = build_seqs(pairs);
    let mut chains = vec![mem_chain_v::default(); seqs.len()];
    let mut regs   = vec![mem_alnreg_v::default(); seqs.len()];

    let n_pairs = pairs.len();
    let n_reads = seqs.len();          // = 2 × n_pairs for PE
    let chunk_reads = chunk_size * 2;
    let n_chunks = n_reads.div_ceil(chunk_reads);

    // ─── Phase 1: per-chunk BWT + ALN ───
    rayon_pool.scope(|s| {
        for chunk_idx in 0..n_chunks {
            let lo = chunk_idx * chunk_reads;
            let hi = (lo + chunk_reads).min(n_reads);
            // SAFETY: chunks are disjoint slices.
            let seqs_slice    = unsafe { slice_mut_disjoint(&mut seqs,    lo, hi) };
            let chains_slice  = unsafe { slice_mut_disjoint(&mut chains,  lo, hi) };
            let regs_slice    = unsafe { slice_mut_disjoint(&mut regs,    lo, hi) };
            let ref_string    = Arc::clone(ref_string);
            s.spawn(move |_| {
                let mut mmc = mem_cache::default();          // per-task scratch
                let nseq = (hi - lo) as i32;
                mem_kernel1_core(fmi, opt, seqs_slice, nseq,
                                 chains_slice, &mut [], 0, &mut mmc, 0);
                mem_kernel2_core(fmi, opt, seqs_slice, regs_slice, nseq,
                                 chains_slice, &mut mmc, &ref_string, 0);
            });
        }
    });

    // ─── Global join: compute PE insert-size stats ───
    let mut pes = [mem_pestat_t::default(); 4];
    mem_pestat(opt, fmi.base.idx.bns.as_ref().unwrap().l_pac,
               n_reads as i32, &regs, &mut pes);

    // ─── Phase 2: per-chunk SAM (PE) ───
    let (sam_tx, sam_rx) = ordered_dense::<Vec<(usize, String)>, 64>();
    rayon_pool.scope(|s| {
        for chunk_idx in 0..n_chunks {
            // similar slicing...
            let sam_tx = sam_tx.clone();
            s.spawn(move |_| {
                let mut mmc = mem_cache::default();
                // run pe_batch_pre + sort_classify + pe_batch + pe_batch_post per pair
                // collect strings into a Vec<(pair_index, String)>
                sam_tx.send(chunk_idx, lines);
            });
        }
    });

    drop(sam_tx);
    while let Ok(chunk) = sam_rx.recv() {
        for (pair_idx, line) in chunk {
            sink(pair_idx, &line);
        }
    }
    Ok(())
}
```

## Things still to nail down

1. **`ref_string`** — currently in `worker_t`, computed lazily as
   `pac_to_reference_layout(bns.l_pac, &fmi.base.idx.pac)` (forward +
   reverse-complement of full reference, ~2× pac size). For the user's
   HOVD reference (~250 MB pac), that's ~500 MB. We compute once at startup,
   share via `Arc<[u8]>`. Already cheap.

2. **`build_seqs`** — same as `mem_api::align_pairs_into_indexed`'s loop,
   just inlined. 1.2M reads × 3 `Box<str>` allocations remains the same
   cost; that's not a regression.

3. **Disjoint slice safety**. Rust's borrow checker won't let us mutably
   split `seqs`/`chains`/`regs` into N chunks across N spawned tasks
   straightforwardly. Either use `split_at_mut` recursively (clean), or
   `&[Cell<_>]`-style interior mutability (ugly), or a small `unsafe`
   helper that asserts non-overlap (terse). The recursive `split_at_mut`
   is the right choice.

4. **`mem_pestat` cost** — it walks regs once. ~10 ns per reg × 2.4M regs
   = 24 ms per batch. Comparable to the 3 barriers we're saving (~10–30 ms).
   Net wash for big batches; net win for small.

## Caveats / trade-offs

1. **Cache locality argument upstream made**: with 3 barriers, all 40
   cores do FM-index walks at once (L3 hot for BWT data), then all do
   Smith-Waterman at once (L1 hot for vectorized DP), then all do SAM
   formatting at once. With per-task pipelining, threads do mixed work
   concurrently; cache lines for FM-index, SW state, and SAM buffers are
   all live across all cores. Documented as a 5–15% throughput hit on
   typical references at high core counts. May or may not matter on this
   CPU — only measurement will tell.

2. **Doesn't fix our memory problem on its own**. The 60 GiB bloat is in
   glibc per-thread arenas driven by per-block 64 KiB allocations across
   **the whole pipeline** — the BAM writer's `bgzf::compress` allocates
   fresh per block too, and that's not in bwa-mem2's code. Restructuring
   `mem_process_seqs` reduces one allocation site (`mmc`), not the BGZF
   writer's. Memory benefit will be partial.

3. **Slight risk of correctness drift** vs the original mem_process_seqs.
   We're calling the same kernels but in a different orchestration; need
   to verify SAM output is bit-identical (or at least equivalent) to the
   reference path on a small test case.
