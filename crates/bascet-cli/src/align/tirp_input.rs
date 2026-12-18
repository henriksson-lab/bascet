use std::io::Read;

use anyhow::{Context, Result};
use bascet_core::{Decode, DecodeResult};

pub(super) struct DecodeRead<D> {
    decoder: D,
    eof: bool,
}

impl<D> DecodeRead<D> {
    pub(super) fn new(decoder: D) -> Self {
        Self {
            decoder,
            eof: false,
        }
    }
}

impl<D: Decode> Read for DecodeRead<D> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.eof || buf.is_empty() {
            return Ok(0);
        }

        match self.decoder.decode_into(buf) {
            DecodeResult::Decoded(n) => Ok(n),
            DecodeResult::Eof => {
                self.eof = true;
                Ok(0)
            }
            DecodeResult::Error(err) => {
                Err(std::io::Error::new(std::io::ErrorKind::InvalidData, err))
            }
        }
    }
}

/// Borrowed view of a parsed TIRP line. Mirrors the field layout used by
/// `bascet_io::parse::tirp::tirp_as_record::Tirp::parse_aligned`.
pub(super) struct TirpFields<'a> {
    pub(super) id: &'a [u8],
    pub(super) r1: &'a [u8],
    pub(super) r2: &'a [u8],
    pub(super) q1: &'a [u8],
    pub(super) q2: &'a [u8],
    pub(super) umi: &'a [u8],
}

/// Parse a single newline-stripped TIRP record. Matches the upstream parser's slicing — 7 tabs
/// dividing the record into 8 fields: `id, _, _, r1, r2, q1, q2, umi`.
pub(super) fn parse_tirp_line(line: &[u8]) -> Result<TirpFields<'_>> {
    let mut iter = memchr::memchr_iter(b'\t', line);
    let pos = [
        iter.next().context("tab 0")?,
        iter.next().context("tab 1")?,
        iter.next().context("tab 2")?,
        iter.next().context("tab 3")?,
        iter.next().context("tab 4")?,
        iter.next().context("tab 5")?,
        iter.next().context("tab 6")?,
    ];
    Ok(TirpFields {
        id: &line[..pos[0]],
        r1: &line[pos[2] + 1..pos[3]],
        r2: &line[pos[3] + 1..pos[4]],
        q1: &line[pos[4] + 1..pos[5]],
        q2: &line[pos[5] + 1..pos[6]],
        umi: &line[pos[6] + 1..],
    })
}

/// Compose a bascet-style read name: `{cell_id}:{umi}:{num_read}`.
pub(super) fn write_bascet_read_name(
    dst: &mut String,
    record_id: &[u8],
    record_umi: &[u8],
    num_read: u64,
) {
    use std::fmt::Write;
    dst.reserve(record_id.len() + record_umi.len() + 24);
    dst.push_str(&String::from_utf8_lossy(record_id));
    dst.push(':');
    dst.push_str(&String::from_utf8_lossy(record_umi));
    dst.push(':');
    let _ = write!(dst, "{num_read}");
}
