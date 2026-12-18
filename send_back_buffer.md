# Suggested edit: BBGZDecoder buffer pooling

## Problem

`bascet align` peaked at ~68 GiB RSS while the equivalent `bascet exttool bwa-mem2`
(which calls the same translated `mem_process_seqs`) plateaued at ~17 GiB. We
ruled out:

- the writer (stubbing the SAM/RecordBuf output path left RSS unchanged at ~68 GiB)
- the alignment library API (FASTQ-input bypass through the same downstream
  pipeline plateaued at 11.8 GiB — even lower than exttool)
- the BBGZ thread count (forcing `countof_threads=1` still gave ~68 GiB)
- the global allocator (mimalloc gave 68 GiB; glibc gave 68 GiB; jemalloc gave 72 GiB)
- the input batch lifetime (early `drop(batch)` did not help)

`pmap` of the running process showed **928 anonymous 64 MiB mappings = 57.2 GiB**
of glibc per-thread arena chunks (91% of total RSS). Source: BBGZDecoder
allocates three fresh `Vec<u8>`s per BGZF block in
`crates/bascet-io/src/codec/bbgz/decode.rs`:

```rust
fn read_next_job(...) {
    let mut extra = vec![0u8; xlen];        // ~6 bytes
    let mut rest = vec![0u8; rest_len];     // ~64 KiB compressed
    BBGZDecodeJob { compressed: rest, ... }
}
fn decode_job(...) {
    let mut decoded = vec![0; expected_len]; // ~64 KiB decompressed + zero-init
}
```

At ~30K blocks/sec/worker × 6 workers × 3 allocs each = ~540K allocations/sec
of ~64 KiB Vecs spread across 7 threads. glibc's per-thread arenas keep every
freed buffer in their free-lists and grow to 64 MiB without returning to the
OS. `seq_io`'s FASTQ reader uses one shared buffer that gets refilled in place
— no churn — which is why the FASTQ-bypass test was clean.

## Fix

Two thread-safe buffer pools, one per buffer-side. Workers pull recycled
buffers before allocating; the consumer pushes spent buffers back. Bounded so
the pool can never accumulate beyond the in-flight job count.

**Lifecycles:**
- **Compressed buffers** flow `reader → worker → back to reader's pool`.
  Reader pulls from pool (or allocates), reads bytes in, hands ownership to a
  worker via `BBGZDecodeJob`. Worker decompresses, then `try_send`s the empty
  buffer back through `compressed_pool_tx`.
- **Decoded buffers** flow `worker → consumer → back to worker pool`. Worker
  pulls from `decoded_pool_rx` (or allocates), decompresses into it, sends
  through `result_tx`. Consumer's `decode_into` consumes bytes, then
  `try_send`s the empty buffer through `inner_decoded_pool_tx` for workers to
  grab.
- Both pool channels are `bounded(worker_count × 4)`. If the pool is full,
  `try_send` drops the buffer — glibc reclaims it, no leak.

**Why `try_recv`/`try_send` (not blocking):** the producer must never wait for
buffers from the consumer or vice versa — that creates deadlock risk between
the result channel and the pool channel. Falling back to a fresh allocation is
the correct degraded behavior.

**What stays unchanged:** the `OrderedDenseSender`/`Receiver` ordering
machinery, the EOF/cancel logic, the rayon-pool path semantics, the
public BBGZDecoder builder API. The patch only inserts pooling around the
two large per-block `Vec<u8>` allocations.

**Expected outcome:** at steady state, ~5 compressed + ~5 decoded buffers per
worker live in the pools (each ~64 KiB). With 6 workers that's ~4 MiB total
instead of 30K allocs/sec churning through 64-MiB glibc arenas. Peak RSS
should drop near the 12 GiB seen with the FASTQ-bypass.

## Patch

```diff
--- a/crates/bascet-io/src/codec/bbgz/decode.rs
+++ b/crates/bascet-io/src/codec/bbgz/decode.rs

 pub struct BBGZDecoder {
     inner_reader_handle: Option<JoinHandle<()>>,
     inner_worker_handles: Vec<JoinHandle<()>>,
     inner_result_rx: OrderedDenseReceiver<BBGZDecodeResult, 4096>,
     inner_decoded: Vec<u8>,
     inner_decoded_cursor: usize,
     inner_sizeof_alloc: usize,
     inner_eof: bool,
     inner_cancel: Arc<AtomicBool>,
+    // Return path so consumer can recycle decoded buffers back to workers.
+    inner_decoded_pool_tx: Sender<Vec<u8>>,
 }

 struct BBGZDecodeJob {
     seq: usize,
     compressed: Vec<u8>,
     trailer_crc32: u32,
     trailer_isize: u32,
+    // Return path so worker can recycle the compressed buffer back to the reader.
+    compressed_pool_tx: Sender<Vec<u8>>,
 }

 type BBGZDecodeResult = anyhow::Result<Vec<u8>>;

 #[bon::bon]
 impl BBGZDecoder {
     #[builder]
     pub fn new<P: AsRef<Path>>(
         with_path: P,
         #[builder(default = BoundedU64::const_new::<1>())] countof_threads: BoundedU64<
             1,
             { u64::MAX },
         >,
         with_opt_rayon_pool: Option<Arc<rayon::ThreadPool>>,
     ) -> Self {
         let file = File::open(with_path.as_ref()).unwrap_or_else(|err| {
             panic!(
                 "failed to open BBGZ input {}: {err}",
                 with_path.as_ref().display()
             )
         });

         let worker_count = with_opt_rayon_pool
             .as_ref()
             .map(|pool| pool.current_num_threads())
             .unwrap_or_else(|| countof_threads.get() as usize)
             .max(1);
         let sizeof_block = ByteSize::kib(64);
         let sizeof_alloc =
             ((worker_count as u64 * sizeof_block.as_u64()) / (size_of::<u8>() as u64)) as usize;
         let cancel = Arc::new(AtomicBool::new(false));
         let job_queue_capacity = worker_count.saturating_mul(2).max(1);
         let (job_tx, job_rx) = crossbeam::channel::bounded(job_queue_capacity);
         let (result_tx, result_rx) = bascet_core::channel::ordered_dense::<_, 4096>();

+        // Bounded buffer pools. Capacity sized so the pool can hold ~one buffer per in-flight
+        // job (jobs in queue + jobs being decoded + decoded results pending consumption).
+        let pool_cap = worker_count.saturating_mul(4).max(8);
+        let (compressed_pool_tx, compressed_pool_rx) =
+            crossbeam::channel::bounded::<Vec<u8>>(pool_cap);
+        let (decoded_pool_tx, decoded_pool_rx) =
+            crossbeam::channel::bounded::<Vec<u8>>(pool_cap);
+
         let reader_handle = spawn_reader(
             file,
             job_tx.clone(),
             result_tx.clone(),
             Arc::clone(&cancel),
+            compressed_pool_rx,
+            compressed_pool_tx.clone(),
         );
         let worker_handles = if let Some(rayon_pool) = with_opt_rayon_pool {
-            spawn_rayon_workers(job_rx, result_tx, Arc::clone(&cancel), rayon_pool)
+            spawn_rayon_workers(
+                job_rx,
+                result_tx,
+                Arc::clone(&cancel),
+                rayon_pool,
+                decoded_pool_rx,
+            )
         } else {
-            spawn_workers(worker_count, job_rx, result_tx, Arc::clone(&cancel))
+            spawn_workers(
+                worker_count,
+                job_rx,
+                result_tx,
+                Arc::clone(&cancel),
+                decoded_pool_rx,
+            )
         };

         Self {
             inner_reader_handle: Some(reader_handle),
             inner_worker_handles: worker_handles,
             inner_result_rx: result_rx,
             inner_decoded: Vec::new(),
             inner_decoded_cursor: 0,
             inner_sizeof_alloc: sizeof_alloc,
             inner_eof: false,
             inner_cancel: cancel,
+            inner_decoded_pool_tx: decoded_pool_tx,
         }
     }
 }

 impl Decode for BBGZDecoder {
     fn decode_into<B: AsMut<[u8]>>(&mut self, mut buf: B) -> DecodeResult {
         if self.inner_eof {
             return DecodeResult::Eof;
         }

         let out = buf.as_mut();
         if out.is_empty() {
             return DecodeResult::Decoded(0);
         }

         while self.inner_decoded_cursor == self.inner_decoded.len() {
-            self.inner_decoded.clear();
+            // Recycle the just-consumed buffer back to the worker pool. clear() keeps the
+            // capacity. try_send drops the buffer (back to glibc) only if the pool is at
+            // its bounded capacity — which means workers have plenty already.
+            if self.inner_decoded.capacity() > 0 {
+                let mut buf = std::mem::take(&mut self.inner_decoded);
+                buf.clear();
+                let _ = self.inner_decoded_pool_tx.try_send(buf);
+            }
             self.inner_decoded_cursor = 0;

             match self.inner_result_rx.recv() {
                 Ok(Ok(decoded)) => {
                     if decoded.is_empty() {
                         continue;
                     }
                     self.inner_decoded = decoded;
                 }
                 // ... rest unchanged ...
             }
         }
         // ... rest unchanged ...
     }
 }

 // ===== reader: pulls compressed buffers from pool, returns them via job =====

 fn spawn_reader(
     file: File,
     job_tx: Sender<BBGZDecodeJob>,
     result_tx: OrderedDenseSender<BBGZDecodeResult, 4096>,
     cancel: Arc<AtomicBool>,
+    compressed_pool_rx: Receiver<Vec<u8>>,
+    compressed_pool_tx: Sender<Vec<u8>>,
 ) -> JoinHandle<()> {
     std::thread::Builder::new()
         .name("BBGZRead@0".to_string())
         .spawn(move || {
             let mut reader = BufReader::new(file);
             let mut seq = 0;

             while !cancel.load(Ordering::Acquire) {
-                let job = match read_next_job(&mut reader, seq) {
+                let job = match read_next_job(
+                    &mut reader,
+                    seq,
+                    &compressed_pool_rx,
+                    compressed_pool_tx.clone(),
+                ) {
                     Ok(Some(job)) => job,
                     Ok(None) => break,
                     Err(err) => {
                         result_tx.send(seq, Err(err));
                         break;
                     }
                 };
                 // ... rest unchanged ...
             }
         })
         .unwrap()
 }

 fn read_next_job<R: Read>(
     reader: &mut R,
     seq: usize,
+    pool_rx: &Receiver<Vec<u8>>,
+    pool_tx: Sender<Vec<u8>>,
 ) -> anyhow::Result<Option<BBGZDecodeJob>> {
     let mut base = [0u8; BBGZHeaderBase::SSIZE];
     match read_exact_or_eof(reader, &mut base)? {
         ReadStatus::Eof => return Ok(None),
         ReadStatus::Read => {}
     }

     validate_base_header(&base)?;

     let xlen = u16::from_le_bytes([base[10], base[11]]) as usize;
+    // `extra` is small (~6 bytes) — not worth pooling; glibc small-bin handles this fine.
     let mut extra = vec![0u8; xlen];
     reader.read_exact(&mut extra)?;

     let bsize = find_bsize(&extra)?
         .checked_add(1)
         .ok_or_else(|| anyhow::anyhow!("BBGZ block size overflow"))?;
     let header_len = BBGZHeaderBase::SSIZE + xlen;
     if bsize < header_len + BBGZTrailer::SSIZE {
         return Err(anyhow::anyhow!(
             "invalid BBGZ block size: block={bsize}, header={header_len}"
         ));
     }

     let rest_len = bsize - header_len;
-    let mut rest = vec![0u8; rest_len];
+    // Pull a recycled buffer from the worker-return pool, fall back to a fresh allocation.
+    let mut rest = pool_rx.try_recv().unwrap_or_default();
+    rest.clear();
+    rest.resize(rest_len, 0);
     reader.read_exact(&mut rest)?;

     if is_eof_marker(&base, &extra, &rest) {
         return Ok(None);
     }

     let compressed_len = rest_len - BBGZTrailer::SSIZE;
     let trailer = BBGZTrailer::from_bytes(&rest[compressed_len..])
         .map_err(|_| anyhow::anyhow!("invalid BBGZ trailer"))?;
     let trailer_isize = trailer.ISIZE;
     let trailer_crc32 = trailer.CRC32;
     rest.truncate(compressed_len);

     Ok(Some(BBGZDecodeJob {
         seq,
         compressed: rest,
         trailer_crc32,
         trailer_isize,
+        compressed_pool_tx: pool_tx,
     }))
 }

 // ===== workers: pull decoded buffers from pool, return compressed via job =====

 fn spawn_workers(
     count: usize,
     job_rx: Receiver<BBGZDecodeJob>,
     result_tx: OrderedDenseSender<BBGZDecodeResult, 4096>,
     cancel: Arc<AtomicBool>,
+    decoded_pool_rx: Receiver<Vec<u8>>,
 ) -> Vec<JoinHandle<()>> {
     (0..count)
         .map(|idx| {
             let thread_job_rx = job_rx.clone();
             let thread_result_tx = result_tx.clone();
             let thread_cancel = Arc::clone(&cancel);
+            let thread_decoded_pool = decoded_pool_rx.clone();

             std::thread::Builder::new()
                 .name(format!("BBGZDecode@{idx}"))
                 .spawn(move || {
                     let mut decompressor = Decompressor::new();

                     loop {
                         let job = match thread_job_rx.recv_timeout(Duration::from_millis(100)) {
                             Ok(job) => job,
                             Err(RecvTimeoutError::Timeout) => {
                                 if thread_cancel.load(Ordering::Acquire) {
                                     break;
                                 }
                                 continue;
                             }
                             Err(RecvTimeoutError::Disconnected) => break,
                         };

                         let seq = job.seq;
-                        let result = decode_job(&mut decompressor, job);
+                        let decoded_buf = thread_decoded_pool.try_recv().unwrap_or_default();
+                        let result = decode_job(&mut decompressor, decoded_buf, job);
                         thread_result_tx.send(seq, result);
                     }
                 })
                 .unwrap()
         })
         .collect()
 }

 fn spawn_rayon_workers(
     job_rx: Receiver<BBGZDecodeJob>,
     result_tx: OrderedDenseSender<BBGZDecodeResult, 4096>,
     cancel: Arc<AtomicBool>,
     rayon_pool: Arc<rayon::ThreadPool>,
+    decoded_pool_rx: Receiver<Vec<u8>>,
 ) -> Vec<JoinHandle<()>> {
     let handle = std::thread::Builder::new()
         .name("BBGZDecodeDispatch@0".to_string())
         .spawn(move || {
             let inflight_limiter = Arc::new(InFlightLimiter::new(rayon_pool.current_num_threads()));
             rayon_pool.scope(|scope| {
                 loop {
                     let job = match job_rx.recv_timeout(Duration::from_millis(100)) {
                         Ok(job) => job,
                         Err(RecvTimeoutError::Timeout) => {
                             if cancel.load(Ordering::Acquire) {
                                 break;
                             }
                             continue;
                         }
                         Err(RecvTimeoutError::Disconnected) => break,
                     };
                     let permit = inflight_limiter.acquire();
                     let task_result_tx = result_tx.clone();
+                    let task_decoded_pool = decoded_pool_rx.clone();
                     scope.spawn(move |_| {
                         let _permit = permit;
                         let seq = job.seq;
                         let mut decompressor = Decompressor::new();
-                        let result = decode_job(&mut decompressor, job);
+                        let decoded_buf = task_decoded_pool.try_recv().unwrap_or_default();
+                        let result = decode_job(&mut decompressor, decoded_buf, job);
                         task_result_tx.send(seq, result);
                     });
                 }
             });
         })
         .unwrap();

     vec![handle]
 }

 fn decode_job(
     decompressor: &mut Decompressor,
+    mut decoded: Vec<u8>,
     job: BBGZDecodeJob,
 ) -> anyhow::Result<Vec<u8>> {
     let expected_len = job.trailer_isize as usize;
-    let mut decoded = vec![0; expected_len];
+    decoded.clear();
+    decoded.resize(expected_len, 0);
     let decoded_len = decompressor
         .deflate_decompress(&job.compressed, &mut decoded)
         .map_err(|err| anyhow::anyhow!("BBGZ deflate decompression failed: {err}"))?;

     if decoded_len != expected_len {
         return Err(anyhow::anyhow!(
             "BBGZ ISIZE mismatch: trailer={expected_len}, decoded={decoded_len}"
         ));
     }

     let actual_crc = crc32fast::hash(&decoded);
     if actual_crc != job.trailer_crc32 {
         return Err(anyhow::anyhow!(
             "BBGZ CRC mismatch: trailer={:#010x}, decoded={:#010x}",
             job.trailer_crc32,
             actual_crc
         ));
     }

+    // Return the now-spent compressed buffer to the reader's pool. Drop on full pool.
+    let mut compressed = job.compressed;
+    compressed.clear();
+    let _ = job.compressed_pool_tx.try_send(compressed);
+
     Ok(decoded)
 }
```

## Validation plan

1. After applying the patch, rebuild and re-run:

   ```
   /data/henriksson/github/bascet/target/release/bascet --log-level=info align \
     --in=/husky/henriksson/atrandi/v8_wgs_saliva2_mda/filtered_nohost.1.tirp.gz \
     --unsorted=/tmp/bascet_align_out/aligned_unsorted.bam \
     --sorted=/tmp/bascet_align_out/aligned_sorted.bam \
     --temp=/tmp/bascet_align_temp \
     --genome=/husky/henriksson/atrandi/bwamem_ref/hovd/bwamem2/HOVD-geneseqences.fasta \
     --memory=40GB --threads=40 --aligner=BWAMEM2
   ```

2. Sample peak RSS via `awk '/^VmRSS:/' /proc/$PID/status`. Expect ~12-20 GiB
   (close to the FASTQ-bypass measurement of 11.8 GiB and the exttool
   measurement of 17 GiB).

3. Check `pmap -x $PID` and confirm there are no longer ~900 anonymous
   64 MiB mappings.

4. Other commands that read TIRP via `BBGZDecoder` benefit equally:
   `kraken`, `transform`, `countsketch`, `align_minimap2`, `align_star`, and
   `iterate_shard_reader` users (skesa etc).

## Reference data leading to this fix

| Configuration                               | Peak RSS @ 40 threads |
|---------------------------------------------|-----------------------|
| Stock `bwa-mem2.avx512bw`                   | 12.3 GiB              |
| `bascet exttool bwa-mem2`                   | 17 GiB (steady state) |
| `bascet align` (current)                    | 68 GiB                |
| `bascet align`, FASTQ-bypass (no TIRP path) | 11.8 GiB              |
| `bascet align`, MALLOC_ARENA_MAX=1          | 57 GiB                |
| `bascet align`, jemalloc preload            | 72 GiB                |
| `bascet align`, BBGZ countof_threads=1      | 68 GiB                |

`pmap` of the running 68-GiB process: 928 anonymous 64-MiB mappings = 57.2 GiB
of glibc per-thread arena chunks.
