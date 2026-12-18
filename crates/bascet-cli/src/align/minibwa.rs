use std::{
    io::{self, BufRead, BufReader, Write},
    num::NonZeroUsize,
    path::Path,
    sync::Arc,
};

use anyhow::{Context, Result};
use bascet_io::codec;
use bytesize::ByteSize;
use minibwa_rs::{
    bseq::{mb_bseq1_t, mb_opt_str_t},
    format::mb_fmt_sam_hdr,
    kommon::kstring_t,
    map_algo::mb_idx_load,
    map_main::try_mb_map_batches_write,
    options::{mb_opt_preset, mb_opt_t},
};
use noodles::{
    bam, sam,
    sam::alignment::{
        RecordBuf, io::Write as _, record::data::field::Tag, record_buf::data::field::Value,
    },
};
use rayon::{ThreadPool, prelude::*};

use super::{
    output::{TaggedBamWriter, finish_tagged_bam_writer},
    tirp_input::{DecodeRead, parse_tirp_line, write_bascet_read_name},
};
use crate::{
    command::{
        bamsort::sort_and_index_encoded_bam_chunk_receiver,
        samtools_rs::sort::{EncodedBamChunk, ReferenceOrder},
    },
    utils::publish_atomic_output,
};

const SOURCE: &str = "minibwa";

pub fn try_execute_minibwa(
    input: &Path,
    prefix: &Path,
    unsorted: &Path,
    sorted: &Path,
    temp: &Path,
    preset: &str,
    memory: ByteSize,
    pool: Arc<ThreadPool>,
    max_pairs: Option<u64>,
) -> Result<()> {
    let prefix = prefix
        .to_str()
        .context("MiniBWA index prefix is not UTF-8")?;
    let index_size = [".l2b", ".mbw"]
        .into_iter()
        .try_fold(0u64, |size, suffix| {
            let path = format!("{prefix}{suffix}");
            let bytes = std::fs::metadata(&path)
                .with_context(|| format!("MiniBWA requires a packed index file at {path}"))?
                .len();
            Ok::<_, anyhow::Error>(size.saturating_add(bytes))
        })?;
    super::common::warn_if_index_disk_size_exceeds_memory(
        SOURCE,
        Path::new(prefix),
        index_size,
        memory,
    );
    let index = mb_idx_load(prefix, 0)
        .with_context(|| format!("could not load MiniBWA index at {prefix}"))?;
    let threads = pool.current_num_threads();
    let mut opt = mb_opt_t::default();
    anyhow::ensure!(
        mb_opt_preset(&mut opt, preset) == 0,
        "invalid MiniBWA preset"
    );
    opt.n_thread = i32::try_from(threads).context("too many MiniBWA workers")?;

    // Leave room for batches queued before and after mapping, including the hits
    // and CIGARs retained until the BAM writer consumes them.
    let available = memory.as_u64().saturating_sub(index_size);
    let bases_per_batch = (opt.mb_size as u64).min((available / 128).max(1));
    let mut sam_header = kstring_t::default();
    mb_fmt_sam_hdr(&mut sam_header, Some(&index.l2b), None, None, &[]);
    let header: sam::Header = std::str::from_utf8(&sam_header.s[..sam_header.l])?
        .parse()
        .context("parse MiniBWA SAM header")?;

    std::fs::create_dir_all(temp)?;
    let staged = tempfile::Builder::new()
        .prefix("minibwa-")
        .tempdir_in(temp)?;
    let unsorted_stage = staged.path().join("unsorted.bam");
    let sorted_stage = staged.path().join("sorted.bam");
    let mut writer = bam::io::Writer::from(
        noodles::bgzf::io::multithreaded_writer::Builder::default()
            .set_compression_level(noodles::bgzf::io::writer::CompressionLevel::FAST)
            .set_worker_count(NonZeroUsize::new(threads.clamp(1, 4)).unwrap())
            .build_from_writer(std::fs::File::create(&unsorted_stage)?),
    );
    writer.write_header(&header)?;
    let mut bam_header = bam::io::Writer::from(Vec::new());
    bam_header.write_header(&header)?;
    let bam_header = bam_header.into_inner();

    let decoder = codec::BBGZDecoder::builder().with_path(input).build();
    let lines = BufReader::with_capacity(1 << 20, DecodeRead::new(decoder));
    let mut input = TirpBatches {
        lines,
        line: Vec::new(),
        processed: 0,
        max_pairs,
    };
    std::thread::scope(|scope| -> Result<()> {
        let (sort_tx, sort_rx) = crossbeam_channel::bounded(4);
        let sort = std::thread::Builder::new()
            .name("minibwa-bam-sort".into())
            .spawn_scoped(scope, || {
                sort_and_index_encoded_bam_chunk_receiver(
                    bam_header,
                    sort_rx,
                    &sorted_stage,
                    staged.path(),
                    memory,
                    (threads / 4).clamp(1, 4),
                    1,
                    ReferenceOrder::Lexicographic,
                )
            })?;
        let mapping = {
            let mut output = SamToBam {
                writer: &mut writer,
                header: &header,
                sort_tx,
                pool: &pool,
                next_chunk: 0,
            };
            try_mb_map_batches_write(
                &opt,
                &index,
                || input.read_batch(bases_per_batch),
                &mut output,
                None,
                Some(&pool),
                true,
            )
        };
        let sorting = sort
            .join()
            .map_err(|_| anyhow::anyhow!("MiniBWA BAM sort thread panicked"))?;
        match mapping {
            Err(error) if error.kind() == io::ErrorKind::BrokenPipe => {
                sorting?;
                Err(error.into())
            }
            Err(error) => Err(error.into()),
            Ok(()) => sorting,
        }
    })?;
    finish_tagged_bam_writer(writer)?;
    let mut bai = sorted.as_os_str().to_os_string();
    bai.push(".bai");
    publish_atomic_output(&unsorted_stage, unsorted)?;
    publish_atomic_output(&sorted_stage, sorted)?;
    publish_atomic_output(staged.path().join("sorted.bam.bai"), bai)?;

    Ok(())
}

struct TirpBatches<R> {
    lines: R,
    line: Vec<u8>,
    processed: u64,
    max_pairs: Option<u64>,
}

impl<R: BufRead> TirpBatches<R> {
    fn read_batch(&mut self, max_bases: u64) -> io::Result<Vec<mb_bseq1_t>> {
        let mut batch = Vec::new();
        let mut bases = 0;
        while bases < max_bases && self.max_pairs.is_none_or(|limit| self.processed < limit) {
            self.line.clear();
            if self.lines.read_until(b'\n', &mut self.line)? == 0 {
                break;
            }
            while matches!(self.line.last(), Some(b'\n' | b'\r')) {
                self.line.pop();
            }
            if self.line.is_empty() {
                continue;
            }
            let fields = parse_tirp_line(&self.line).map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("TIRP record {}: {error}", self.processed),
                )
            })?;
            let mut name = String::new();
            write_bascet_read_name(&mut name, fields.id, fields.umi, self.processed);
            if fields.r1.is_empty() && fields.r2.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "empty TIRP read pair",
                ));
            }
            if !fields.r1.is_empty() {
                let name = if fields.r2.is_empty() {
                    std::mem::take(&mut name)
                } else {
                    name.clone()
                };
                batch.push(read(name, fields.r1, fields.q1)?);
            }
            if !fields.r2.is_empty() {
                batch.push(read(name, fields.r2, fields.q2)?);
            }
            self.processed += 1;
            bases += (fields.r1.len() + fields.r2.len()) as u64;
        }
        Ok(batch)
    }
}

fn read(name: String, sequence: &[u8], quality: &[u8]) -> io::Result<mb_bseq1_t> {
    if sequence.len() != quality.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "TIRP sequence and quality lengths differ",
        ));
    }
    let mut sequence = sequence.to_vec();
    for base in &mut sequence {
        if matches!(*base, b'U' | b'u') {
            *base -= 1;
        }
    }
    let sequence = String::from_utf8(sequence).map_err(io::Error::other)?;
    Ok(mb_bseq1_t {
        l_seq: sequence.len() as u64,
        name: name.into_boxed_str(),
        seq: sequence.into_boxed_str(),
        qual: Some(mb_opt_str_t::from_bytes(quality)),
        ..Default::default()
    })
}

struct SamToBam<'a> {
    writer: &'a mut TaggedBamWriter,
    header: &'a sam::Header,
    sort_tx: crossbeam_channel::Sender<EncodedBamChunk>,
    pool: &'a ThreadPool,
    next_chunk: usize,
}

impl Write for SamToBam<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        // MiniBWA writes whole SAM records. Encode once, then send the same
        // BAM bytes to the unsorted writer and the streaming sorter.
        let mut chunks = Vec::new();
        let mut tail = bytes;
        const CHUNK_BYTES: usize = 128 * 1024;
        while tail.len() > CHUNK_BYTES {
            let Some(end) = memchr::memchr(b'\n', &tail[CHUNK_BYTES..]) else {
                break;
            };
            let (chunk, rest) = tail.split_at(CHUNK_BYTES + end + 1);
            chunks.push(chunk);
            tail = rest;
        }
        if !tail.is_empty() {
            chunks.push(tail);
        }
        let header = self.header;
        let encoded = self.pool.install(|| {
            chunks
                .into_par_iter()
                .map(|chunk| encode_chunk(chunk, header))
                .collect::<Vec<_>>()
        });
        for chunk in encoded {
            let (data, records) = chunk?;
            self.writer.get_mut().write_all(&data)?;
            self.sort_tx
                .send(EncodedBamChunk {
                    chunk_idx: self.next_chunk,
                    data,
                    records,
                })
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::BrokenPipe, "MiniBWA BAM sorter closed")
                })?;
            self.next_chunk += 1;
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encode_chunk(bytes: &[u8], header: &sam::Header) -> io::Result<(Vec<u8>, u64)> {
    let mut reader = sam::io::Reader::new(bytes);
    let mut record = RecordBuf::default();
    let mut encoded = bam::io::Writer::from(Vec::with_capacity(bytes.len() / 2));
    let mut records = 0u64;
    while reader.read_record_buf(header, &mut record)? != 0 {
        let name = record.name().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "MiniBWA record has no read name",
            )
        })?;
        let mut fields = name.split(|&byte| byte == b':');
        let cell = Value::String(fields.next().unwrap_or_default().into());
        let umi = fields
            .next()
            .filter(|part| !part.is_empty())
            .map(|part| Value::String(part.into()));
        record.data_mut().insert(Tag::CELL_BARCODE_ID, cell);
        if let Some(umi) = umi {
            record.data_mut().insert(Tag::new(b'U', b'B'), umi);
        }
        encoded.write_alignment_record(header, &record)?;
        records += 1;
    }
    Ok((encoded.into_inner(), records))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tirp_batches_keep_mates_together_and_accept_r2_only_reads() {
        let lines = &b"cell1\t\t\tAU\tCC\tII\tJJ\tAAA\ncell2\t\t\t\tGU\t\tII\tBBB\n"[..];
        let mut input = TirpBatches {
            lines,
            line: Vec::new(),
            processed: 0,
            max_pairs: Some(2),
        };
        let pair = input.read_batch(1).unwrap();
        assert_eq!(pair.len(), 2);
        assert_eq!(&*pair[0].name, "cell1:AAA:0");
        assert_eq!(pair[0].name, pair[1].name);
        assert_eq!(&*pair[0].seq, "AT");
        let single = input.read_batch(1).unwrap();
        assert_eq!(single.len(), 1);
        assert_eq!(&*single[0].name, "cell2:BBB:1");
        assert_eq!(&*single[0].seq, "GT");
        assert_eq!(single[0].qual.as_ref().unwrap().as_bytes(), b"II");
        assert!(input.read_batch(1).unwrap().is_empty());
    }
}
