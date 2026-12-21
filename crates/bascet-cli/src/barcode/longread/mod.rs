//! Generic toolkit for debarcoding long reads (Nanopore/PacBio).
//!
//! Long reads differ from Illumina reads in ways that make fixed-position parsing unreliable:
//! - the barcode cassette may sit at either end, in either orientation,
//! - it is preceded by a variable amount of other adapter sequence (sequencing/native-barcode adapters),
//! - indels are common, also inside the barcode blocks, shifting everything downstream,
//! - reads may be chimeric (concatemers), and may be truncated before the far adapter.
//!
//! The approach here:
//! 1. The cassette is described as a [`TemplateLayout`]: fixed segments plus barcode blocks (`N`).
//! 2. The whole template is aligned semi-globally (template global, read local) to a window at
//!    each end of the read (head as-is, tail reverse-complemented), with `N` matching any base.
//!    This uses Myers' bit-parallel algorithm, so it is cheap, and as all fixed segments
//!    contribute jointly, a badly sequenced segment can be compensated for by the others.
//! 3. The alignment traceback gives the read coordinates of every barcode block, so indels
//!    inside or around a block are handled. Each block is looked up in a [`WhitelistIndex`]
//!    which accepts a unique best match within a set number of edits (substitutions and indels);
//!    ambiguous blocks are rejected rather than guessed.
//! 4. The insert is cut after the template; the far end is trimmed at the first detected
//!    far-end adapter, and the insert is truncated at any internal adapter (chimera).
//!
//! A chemistry typically only needs to declare its layout, whitelists and parameters;
//! see `li2026_barcode.rs` for an example.

use std::ops::Range;

use bio::alignment::AlignmentOperation;
use bio::pattern_matching::myers::MyersBuilder;
use bio::pattern_matching::myers::long::Myers as MyersLong;

/// Wildcard used for barcode positions in templates
pub const WILDCARD: u8 = b'N';

///////////////////////////////
/// One part of a read layout
#[derive(Clone, Debug)]
pub enum Segment {
    /// Known sequence (adapter, linker, primer)
    Fixed(Vec<u8>),
    /// Barcode block of the given nominal length, looked up in whitelist `pool`
    Barcode { len: usize, pool: usize },
}

///////////////////////////////
/// The expected structure of the barcode cassette, as read from the outer end of the read inwards.
/// The insert follows directly after the last segment.
#[derive(Clone, Debug)]
pub struct TemplateLayout {
    pub segments: Vec<Segment>,
}
impl TemplateLayout {
    pub fn new(segments: Vec<Segment>) -> Self {
        TemplateLayout { segments }
    }

    /// Template sequence with barcode positions as wildcards
    pub fn template(&self) -> Vec<u8> {
        let mut t = Vec::new();
        for s in &self.segments {
            match s {
                Segment::Fixed(seq) => t.extend_from_slice(seq),
                Segment::Barcode { len, .. } => t.extend(std::iter::repeat_n(WILDCARD, *len)),
            }
        }
        t
    }

    /// Template coordinates of each barcode block, with its pool
    pub fn blocks(&self) -> Vec<(Range<usize>, usize)> {
        let mut out = Vec::new();
        let mut pos = 0;
        for s in &self.segments {
            match s {
                Segment::Fixed(seq) => pos += seq.len(),
                Segment::Barcode { len, pool } => {
                    out.push((pos..pos + len, *pool));
                    pos += len;
                }
            }
        }
        out
    }

    /// Number of non-wildcard bases
    pub fn fixed_len(&self) -> usize {
        self.segments
            .iter()
            .map(|s| match s {
                Segment::Fixed(seq) => seq.len(),
                _ => 0,
            })
            .sum()
    }
}

///////////////////////////////
/// Reverse complement into a reusable buffer
pub fn revcomp_into(seq: &[u8], out: &mut Vec<u8>) {
    out.clear();
    out.extend(seq.iter().rev().map(|&b| match b {
        b'A' | b'a' => b'T',
        b'C' | b'c' => b'G',
        b'G' | b'g' => b'C',
        b'T' | b't' => b'A',
        _ => b'N',
    }));
}

pub fn revcomp(seq: &[u8]) -> Vec<u8> {
    let mut v = Vec::with_capacity(seq.len());
    revcomp_into(seq, &mut v);
    v
}

///////////////////////////////
/// 2-bit encoding of a short sequence, with its length, into a u64. None if it contains non-ACGT
#[inline]
fn encode_seq(seq: &[u8]) -> Option<u64> {
    if seq.len() > 28 {
        return None;
    }
    let mut v: u64 = 0;
    for &b in seq {
        let c = match b {
            b'A' | b'a' => 0,
            b'C' | b'c' => 1,
            b'G' | b'g' => 2,
            b'T' | b't' => 3,
            _ => return None,
        };
        v = (v << 2) | c;
    }
    Some(v | ((seq.len() as u64) << 58))
}

///////////////////////////////
/// Whitelist lookup accepting a unique best match within `max_edits` edits (substitution,
/// insertion or deletion). All sequences within reach are precomputed, so lookup is a single
/// hash probe. A sequence that is equally close to two whitelist entries is ambiguous and rejected.
#[derive(Clone, Debug)]
pub struct WhitelistIndex {
    names: Vec<String>,
    seqs: Vec<Vec<u8>>,
    /// encoded sequence -> (whitelist index, edits); index u32::MAX = ambiguous
    map: std::collections::HashMap<u64, (u32, u8), ahash::RandomState>,
}
impl WhitelistIndex {
    /// `entries` = (name, sequence)
    pub fn new(entries: &[(String, String)], max_edits: u8) -> anyhow::Result<Self> {
        if max_edits > 1 {
            anyhow::bail!("WhitelistIndex supports at most 1 edit");
        }
        let mut map: std::collections::HashMap<u64, (u32, u8), ahash::RandomState> =
            Default::default();
        let mut insert = |seq: &[u8], idx: u32, d: u8| {
            let Some(key) = encode_seq(seq) else { return };
            match map.get_mut(&key) {
                None => {
                    map.insert(key, (idx, d));
                }
                Some(e) => {
                    if d < e.1 {
                        *e = (idx, d);
                    } else if d == e.1 && e.0 != idx {
                        e.0 = u32::MAX; //ambiguous
                    }
                }
            }
        };
        for (i, (_, s)) in entries.iter().enumerate() {
            let s = s.as_bytes();
            let i = i as u32;
            insert(s, i, 0);
            if max_edits >= 1 {
                let mut buf = Vec::with_capacity(s.len() + 1);
                for p in 0..s.len() {
                    //substitutions
                    for &b in b"ACGT" {
                        if b != s[p] {
                            buf.clear();
                            buf.extend_from_slice(s);
                            buf[p] = b;
                            insert(&buf, i, 1);
                        }
                    }
                    //deletions
                    buf.clear();
                    buf.extend_from_slice(&s[..p]);
                    buf.extend_from_slice(&s[p + 1..]);
                    insert(&buf, i, 1);
                }
                //insertions
                for p in 0..=s.len() {
                    for &b in b"ACGT" {
                        buf.clear();
                        buf.extend_from_slice(&s[..p]);
                        buf.push(b);
                        buf.extend_from_slice(&s[p..]);
                        insert(&buf, i, 1);
                    }
                }
            }
        }
        Ok(WhitelistIndex {
            names: entries.iter().map(|(n, _)| n.clone()).collect(),
            seqs: entries.iter().map(|(_, s)| s.as_bytes().to_vec()).collect(),
            map,
        })
    }

    /// Unique best match: (index, edits)
    #[inline]
    pub fn lookup(&self, seq: &[u8]) -> Option<(u32, u8)> {
        let key = encode_seq(seq)?;
        match self.map.get(&key) {
            Some(&(idx, d)) if idx != u32::MAX => Some((idx, d)),
            _ => None,
        }
    }

    pub fn sequences(&self) -> Vec<Vec<u8>> {
        self.seqs.clone()
    }

    pub fn name(&self, idx: u32) -> &str {
        &self.names[idx as usize]
    }

    pub fn len(&self) -> usize {
        self.names.len()
    }

    /// Sort rank of each entry when ordering by name
    pub fn name_sort_ranks(&self) -> Vec<u32> {
        let mut order: Vec<usize> = (0..self.names.len()).collect();
        order.sort_by(|&a, &b| self.names[a].cmp(&self.names[b]));
        let mut ranks = vec![0u32; self.names.len()];
        for (rank, &i) in order.iter().enumerate() {
            ranks[i] = rank as u32;
        }
        ranks
    }
}

///////////////////////////////
/// Adapter pattern searched with Myers; `N` (WILDCARD) matches any base, e.g. for sample indices.
/// Far-end adapters may be of any length; internal adapters at most 64 bp.
#[derive(Clone, Debug)]
pub struct AdapterPattern {
    pub seq: Vec<u8>,
    pub max_dist: u8,
}
impl AdapterPattern {
    pub fn new(seq: &[u8], max_dist: u8) -> Self {
        AdapterPattern {
            seq: seq.to_vec(),
            max_dist,
        }
    }
}

///////////////////////////////
/// Tunable parameters of the long read debarcoder
#[derive(Clone, Debug)]
pub struct LongReadParams {
    /// How far into each end of the read to look for the cassette
    pub end_window: usize,
    /// Maximum edit distance of the whole template alignment (barcode positions are free)
    pub max_template_dist: usize,
    /// Number of template bases on each side of a block used as context when resolving it
    pub block_flank: usize,
    /// How far the aligned block boundaries may be off (gap placement next to a block is ambiguous)
    pub block_slack: usize,
    /// Maximum edit distance of the best whitelist entry, aligned with its flanks, to the read
    pub max_block_dist: u8,
    /// Required distance difference between the best and second best whitelist entry
    pub min_block_margin: u8,
    /// Maximum block distances summed over all blocks
    pub max_total_block_dist: u8,
    /// Adapters marking the far end of the insert, given as read from the far end inwards.
    /// Tried in order; the first one found is used to trim the insert.
    pub far_end_adapters: Vec<AdapterPattern>,
    /// How far into the far end of the read to look for the far end adapter
    pub far_end_window: usize,
    /// Adapter sequences (searched in both orientations) that should never occur inside an insert;
    /// the insert is truncated at the first occurrence, as seen from the barcode end.
    pub internal_adapters: Vec<AdapterPattern>,
    /// Discard reads with less insert than this
    pub min_insert_len: usize,
}

///////////////////////////////
/// Why a read could not be debarcoded
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LongReadFail {
    NoCassette,
    BadBarcode,
    ConflictingEnds,
    ShortInsert,
}

///////////////////////////////
/// A successfully debarcoded read
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LongReadHit {
    /// Whitelist index of each barcode block, in template order
    pub barcode: smallvec::SmallVec<[u32; 4]>,
    /// Insert, in coordinates of the original read (original orientation)
    pub insert: Range<usize>,
    /// true if the cassette was at the start of the read, false if at the end (reverse complemented)
    pub forward: bool,
    /// Edit distance of the template alignment
    pub template_dist: usize,
    /// Edits summed over all barcode blocks
    pub block_edits: u8,
}

/// Result of matching the cassette to one end
struct EndHit {
    barcode: smallvec::SmallVec<[u32; 4]>,
    /// Position just after the template, in the oriented window
    template_end: usize,
    dist: usize,
    block_edits: u8,
}

///////////////////////////////
/// Resolves the whitelist entry of one barcode block.
///
/// The template alignment gives approximate block boundaries; but as barcode positions are
/// wildcards, a gap next to a block can be placed on either side at equal cost, so the aligned
/// span may include a linker base or miss a barcode base. Each block is therefore resolved by
/// aligning every whitelist entry *with its flanking template bases* to the read around the
/// aligned span; the flanks penalise misplaced boundaries. A unique best with a margin is required.
#[derive(Clone)]
struct BlockResolver {
    pool: usize,
    /// template range of the block
    range: Range<usize>,
    left_flank: Vec<u8>,
    right_flank: Vec<u8>,
    /// one pattern per whitelist entry: left flank + barcode + right flank
    flanked: Vec<bio::pattern_matching::myers::Myers<u64>>,
}
impl BlockResolver {
    fn new(template: &[u8], range: Range<usize>, pool: usize, wl: &WhitelistIndex, entries: &[Vec<u8>], flank: usize) -> Self {
        let left_flank = template[range.start.saturating_sub(flank)..range.start].to_vec();
        let right_flank = template[range.end..(range.end + flank).min(template.len())].to_vec();
        let flanked = entries
            .iter()
            .map(|bc| {
                let mut p = left_flank.clone();
                p.extend_from_slice(bc);
                p.extend_from_slice(&right_flank);
                assert!(p.len() <= 64, "flanked barcode longer than 64 bp");
                MyersBuilder::new()
                    .ambig(WILDCARD, b"ACGT")
                    .text_wildcard(b'N')
                    .build_64(p)
            })
            .collect();
        let _ = wl;
        BlockResolver { pool, range, left_flank, right_flank, flanked }
    }

    #[inline]
    fn flank_eq(read: &[u8], flank: &[u8]) -> bool {
        read.len() == flank.len() && read.iter().zip(flank).all(|(&r, &f)| r == f || f == WILDCARD)
    }

    /// Returns (whitelist index, distance)
    fn resolve(&self, wl: &WhitelistIndex, params: &LongReadParams, window: &[u8], from: usize, to: usize) -> Option<(u32, u8)> {
        let (lf, rf) = (self.left_flank.len(), self.right_flank.len());

        //Fast path: span has nominal length, flanks match exactly, barcode is exact
        if to - from == self.range.len()
            && from >= lf
            && to + rf <= window.len()
            && Self::flank_eq(&window[from - lf..from], &self.left_flank)
            && Self::flank_eq(&window[to..to + rf], &self.right_flank)
            && let Some((idx, 0)) = wl.lookup(&window[from..to])
        {
            return Some((idx, 0));
        }

        //Full resolution against all entries
        let a = from.saturating_sub(lf + params.block_slack);
        let b = (to + rf + params.block_slack).min(window.len());
        let region = &window[a..b];
        let (mut best, mut best_idx, mut second) = (u8::MAX, u32::MAX, u8::MAX);
        for (i, m) in self.flanked.iter().enumerate() {
            let d = m.distance(region.iter().copied());
            if d < best {
                second = best;
                best = d;
                best_idx = i as u32;
            } else if d < second {
                second = d;
            }
        }
        if best <= params.max_block_dist && second.saturating_sub(best) >= params.min_block_margin {
            Some((best_idx, best))
        } else {
            None
        }
    }
}

///////////////////////////////
/// Debarcoder for one long read chemistry. Not Sync due to internal scratch buffers; clone per thread.
#[derive(Clone)]
pub struct LongReadDebarcoder {
    template: Vec<u8>,
    blocks: Vec<BlockResolver>,
    whitelists: Vec<WhitelistIndex>,
    params: LongReadParams,
    myers_template: MyersLong<u64>,
    myers_far: Vec<(MyersLong<u64>, usize)>,
    myers_internal: Vec<(bio::pattern_matching::myers::Myers<u64>, u8)>,
    buf_rc: Vec<u8>,
    buf_ops: Vec<AlignmentOperation>,
}
impl LongReadDebarcoder {
    pub fn new(
        layout: &TemplateLayout,
        whitelists: Vec<WhitelistIndex>,
        params: LongReadParams,
    ) -> anyhow::Result<Self> {
        let template = layout.template();
        let layout_blocks = layout.blocks();
        if layout_blocks.is_empty() || layout_blocks.len() > 8 {
            anyhow::bail!("Layout must have 1..8 barcode blocks");
        }
        let mut blocks = Vec::new();
        for (range, pool) in layout_blocks {
            let Some(wl) = whitelists.get(pool) else {
                anyhow::bail!("Layout refers to whitelist pool {pool} which is not given");
            };
            let entries = wl.sequences();
            if entries.iter().any(|e| e.len() != range.len()) {
                anyhow::bail!("Whitelist pool {pool} has entries not matching block length {}", range.len());
            }
            blocks.push(BlockResolver::new(&template, range, pool, wl, &entries, params.block_flank));
        }
        let myers_template = MyersBuilder::new()
            .ambig(WILDCARD, b"ACGT")
            .text_wildcard(b'N')
            .build_long_64(template.iter().copied());
        let build = |p: &AdapterPattern| {
            (
                MyersBuilder::new()
                    .ambig(WILDCARD, b"ACGT")
                    .text_wildcard(b'N')
                    .build_64(p.seq.iter().copied()),
                p.max_dist,
            )
        };
        let myers_far = params
            .far_end_adapters
            .iter()
            .map(|p| {
                (
                    MyersBuilder::new()
                        .ambig(WILDCARD, b"ACGT")
                        .text_wildcard(b'N')
                        .build_long_64(p.seq.iter().copied()),
                    p.max_dist as usize,
                )
            })
            .collect();
        let mut myers_internal = Vec::new();
        for p in &params.internal_adapters {
            if p.seq.len() > 64 {
                anyhow::bail!("Internal adapters are limited to 64 bp");
            }
            myers_internal.push(build(p));
            let rc = AdapterPattern::new(&revcomp(&p.seq), p.max_dist);
            if rc.seq != p.seq {
                myers_internal.push(build(&rc));
            }
        }
        Ok(LongReadDebarcoder {
            template,
            blocks,
            whitelists,
            params,
            myers_template,
            myers_far,
            myers_internal,
            buf_rc: Vec::new(),
            buf_ops: Vec::new(),
        })
    }

    pub fn whitelists(&self) -> &[WhitelistIndex] {
        &self.whitelists
    }

    pub fn params(&self) -> &LongReadParams {
        &self.params
    }

    ///////////////////////////////
    /// Align the template to an (oriented) end window and decode the barcode blocks
    fn match_end(
        myers: &mut MyersLong<u64>,
        template_len: usize,
        blocks: &[BlockResolver],
        whitelists: &[WhitelistIndex],
        params: &LongReadParams,
        ops: &mut Vec<AlignmentOperation>,
        window: &[u8],
    ) -> Result<EndHit, LongReadFail> {
        if window.len() + params.max_template_dist < template_len {
            return Err(LongReadFail::NoCassette);
        }
        let mut matches = myers.find_all_lazy(window.iter().copied(), params.max_template_dist);
        //Best hit = lowest distance; earliest end on ties
        let mut best: Option<(usize, usize)> = None;
        for (end, dist) in matches.by_ref() {
            if best.is_none_or(|(_, d)| dist < d) {
                best = Some((end, dist));
            }
        }
        let Some((best_end, best_dist)) = best else {
            return Err(LongReadFail::NoCassette);
        };
        //path_at appends to the buffer
        ops.clear();
        let Some((start, _)) = matches.path_at(best_end, ops) else {
            return Err(LongReadFail::NoCassette);
        };

        //Walk the alignment; record read positions where each block starts and ends.
        //Pattern = template (x), text = window (y). Ins consumes template only, Del consumes read only
        let mut block_from = [usize::MAX; 8];
        let mut block_to = [usize::MAX; 8];
        let nblocks = blocks.len().min(8);
        let mut ti = 0usize;
        let mut ri = start;
        let mark = |ti: usize, ri: usize, block_from: &mut [usize; 8], block_to: &mut [usize; 8]| {
            for (b, blk) in blocks.iter().enumerate().take(nblocks) {
                if ti == blk.range.start && block_from[b] == usize::MAX {
                    block_from[b] = ri;
                }
                if ti == blk.range.end && block_to[b] == usize::MAX {
                    block_to[b] = ri;
                }
            }
        };
        for op in ops.iter() {
            match op {
                AlignmentOperation::Match | AlignmentOperation::Subst => {
                    mark(ti, ri, &mut block_from, &mut block_to);
                    ti += 1;
                    ri += 1;
                }
                AlignmentOperation::Ins => {
                    mark(ti, ri, &mut block_from, &mut block_to);
                    ti += 1;
                }
                AlignmentOperation::Del => {
                    ri += 1;
                }
                _ => {}
            }
        }
        mark(ti, ri, &mut block_from, &mut block_to);
        let template_end = ri;

        let mut barcode = smallvec::SmallVec::new();
        let mut block_edits = 0u8;
        for b in 0..nblocks {
            let (from, to) = (block_from[b], block_to[b]);
            if from == usize::MAX || to == usize::MAX || to < from {
                return Err(LongReadFail::BadBarcode);
            }
            let blk = &blocks[b];
            match blk.resolve(&whitelists[blk.pool], params, window, from, to) {
                Some((idx, d)) => {
                    barcode.push(idx);
                    block_edits += d;
                }
                None => return Err(LongReadFail::BadBarcode),
            }
        }
        if block_edits > params.max_total_block_dist {
            return Err(LongReadFail::BadBarcode);
        }
        Ok(EndHit {
            barcode,
            template_end,
            dist: best_dist,
            block_edits,
        })
    }

    ///////////////////////////////
    /// Position of the first far-end adapter in an oriented window (start of adapter... i.e. the
    /// adapter occupies window[0..returned end]). Returns the position just after the adapter.
    fn find_far_end(
        myers_far: &mut [(MyersLong<u64>, usize)],
        window: &[u8],
    ) -> Option<usize> {
        for (m, k) in myers_far.iter_mut() {
            let best = m
                .find_all_end(window.iter().copied(), *k)
                .min_by_key(|&(end, d)| (d, end));
            if let Some((end, _)) = best {
                return Some(end + 1);
            }
        }
        None
    }

    ///////////////////////////////
    /// Detect the barcode in a long read and locate the insert
    pub fn detect(&mut self, seq: &[u8]) -> Result<LongReadHit, LongReadFail> {
        let len = seq.len();
        let w = self.params.end_window.min(len);
        let tlen = self.template.len();

        //Cassette at the start of the read
        let head = Self::match_end(
            &mut self.myers_template,
            tlen,
            &self.blocks,
            &self.whitelists,
            &self.params,
            &mut self.buf_ops,
            &seq[..w],
        );

        //Cassette at the end of the read, i.e. present in the reverse complement
        revcomp_into(&seq[len - w..], &mut self.buf_rc);
        let tail = Self::match_end(
            &mut self.myers_template,
            tlen,
            &self.blocks,
            &self.whitelists,
            &self.params,
            &mut self.buf_ops,
            &self.buf_rc,
        );

        //Insert range in original coordinates, from the barcode side
        let (hit, forward) = match (head, tail) {
            (Ok(h), Ok(t)) => {
                if h.barcode != t.barcode {
                    return Err(LongReadFail::ConflictingEnds);
                }
                //Same cell at both ends: keep the insert between the cassettes
                let from = h.template_end;
                let to = len - t.template_end;
                if to < from + self.params.min_insert_len {
                    return Err(LongReadFail::ShortInsert);
                }
                let insert = self.truncate_internal(seq, from..to, true);
                return self.finish(h, insert, true);
            }
            (Ok(h), Err(_)) => (h, true),
            (Err(_), Ok(t)) => (t, false),
            (Err(a), Err(b)) => {
                //Report the most informative reason
                return Err(if a == LongReadFail::BadBarcode || b == LongReadFail::BadBarcode {
                    LongReadFail::BadBarcode
                } else {
                    LongReadFail::NoCassette
                });
            }
        };

        //Trim the far end
        let fw = self.params.far_end_window.min(len);
        let insert = if forward {
            let from = hit.template_end;
            revcomp_into(&seq[len - fw..], &mut self.buf_rc);
            let to = match Self::find_far_end(&mut self.myers_far, &self.buf_rc) {
                Some(p) => len - p,
                None => len,
            };
            from..to
        } else {
            let to = len - hit.template_end;
            let from = Self::find_far_end(&mut self.myers_far, &seq[..fw]).unwrap_or(0);
            from..to
        };
        if insert.end < insert.start + self.params.min_insert_len {
            return Err(LongReadFail::ShortInsert);
        }
        let insert = self.truncate_internal(seq, insert, forward);
        self.finish(hit, insert, forward)
    }

    fn finish(
        &self,
        hit: EndHit,
        insert: Range<usize>,
        forward: bool,
    ) -> Result<LongReadHit, LongReadFail> {
        if insert.end < insert.start + self.params.min_insert_len {
            return Err(LongReadFail::ShortInsert);
        }
        Ok(LongReadHit {
            barcode: hit.barcode,
            insert,
            forward,
            template_dist: hit.dist,
            block_edits: hit.block_edits,
        })
    }

    ///////////////////////////////
    /// Truncate the insert at the first internal adapter, as seen from the barcode side
    fn truncate_internal(&mut self, seq: &[u8], insert: Range<usize>, forward: bool) -> Range<usize> {
        if self.myers_internal.is_empty() || insert.is_empty() {
            return insert;
        }
        let s = &seq[insert.clone()];
        let mut cut: Option<Range<usize>> = None; //adapter hit, in insert coordinates
        for (m, k) in self.myers_internal.iter_mut() {
            let mut matches = m.find_all_lazy(s.iter().copied(), *k);
            let hits: Vec<usize> = matches.by_ref().map(|(end, _)| end).collect();
            //nearest hit to the barcode side
            let end = if forward { hits.first() } else { hits.last() };
            if let Some(&end) = end {
                if let Some((start, _)) = matches.hit_at(end) {
                    let better = match &cut {
                        None => true,
                        Some(c) => {
                            if forward {
                                start < c.start
                            } else {
                                end + 1 > c.end
                            }
                        }
                    };
                    if better {
                        cut = Some(start..end + 1);
                    }
                }
            }
        }
        match cut {
            None => insert,
            Some(c) => {
                if forward {
                    insert.start..insert.start + c.start
                } else {
                    insert.start + c.end..insert.end
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wl(seqs: &[&str]) -> WhitelistIndex {
        let e: Vec<(String, String)> = seqs
            .iter()
            .enumerate()
            .map(|(i, s)| (format!("x{i}"), s.to_string()))
            .collect();
        WhitelistIndex::new(&e, 1).unwrap()
    }

    #[test]
    fn whitelist_unique_best() {
        let w = wl(&["AAAAAAA", "CCCCCCC", "AAAAACC"]);
        assert_eq!(w.lookup(b"AAAAAAA"), Some((0, 0)));
        assert_eq!(w.lookup(b"CCCCCCA"), Some((1, 1))); //substitution
        assert_eq!(w.lookup(b"CCCCCC"), Some((1, 1))); //deletion
        assert_eq!(w.lookup(b"CCCCCCCC"), Some((1, 1))); //insertion
        assert_eq!(w.lookup(b"AAAAAAC"), None); //1 from both 0 and 2: ambiguous
        assert_eq!(w.lookup(b"GGGGGGG"), None);
        assert_eq!(w.lookup(b"AAANAAA"), None);
    }

    fn toy() -> LongReadDebarcoder {
        let layout = TemplateLayout::new(vec![
            Segment::Fixed(b"CTACACGACGCTCTTCCGATCT".to_vec()),
            Segment::Barcode { len: 7, pool: 0 },
            Segment::Fixed(b"ACAG".to_vec()),
            Segment::Barcode { len: 7, pool: 1 },
            Segment::Fixed(b"GTCTCGTGGGCTCGGAGATGTGTATAAGAGACAG".to_vec()),
        ]);
        let params = LongReadParams {
            end_window: 150,
            max_template_dist: 12,
            block_flank: 3,
            block_slack: 2,
            max_block_dist: 2,
            min_block_margin: 1,
            max_total_block_dist: 4,
            far_end_adapters: vec![AdapterPattern::new(b"TCGTCGGCAGCGTCAGATGTGTATAAGAGACAG", 5)],
            far_end_window: 150,
            internal_adapters: vec![AdapterPattern::new(b"AGATGTGTATAAGAGACAG", 1)],
            min_insert_len: 10,
        };
        LongReadDebarcoder::new(
            &layout,
            vec![wl(&["AAACCTG", "TTTGGCA"]), wl(&["GATTACA", "CCGGTTA"])],
            params,
        )
        .unwrap()
    }

    const INSERT: &str = "GCATTGCAAGCTTGGACCTAGGTCAGTCAATTGGCCAAGTTCCAGGTCAAGTCATGCAATG";

    fn read(prefix: &str, bc1: &str, bc2: &str, insert: &str, n5: bool) -> String {
        let mut s = format!(
            "{prefix}CTACACGACGCTCTTCCGATCT{bc1}ACAG{bc2}GTCTCGTGGGCTCGGAGATGTGTATAAGAGACAG{insert}"
        );
        if n5 {
            s.push_str(&String::from_utf8(revcomp(b"TCGTCGGCAGCGTCAGATGTGTATAAGAGACAG")).unwrap());
            s.push_str("GGGTTTAAACCC");
        }
        s
    }

    #[test]
    fn forward_exact() {
        let mut d = toy();
        let r = read("TTGGAACCTTGG", "TTTGGCA", "CCGGTTA", INSERT, true);
        let h = d.detect(r.as_bytes()).unwrap();
        assert!(h.forward);
        assert_eq!(&h.barcode[..], &[1, 1]);
        assert_eq!(&r.as_bytes()[h.insert.clone()], INSERT.as_bytes());
    }

    #[test]
    fn reverse_with_indel_in_barcode() {
        let mut d = toy();
        //deletion inside barcode 1, substitution in barcode 2, errors in adapters
        let r = read("ACGTTGCA", "AACCTG", "GATTAGA", INSERT, true)
            .replace("CTCTTCCGATCT", "CTCTTCGATCT")
            .replace("GTCTCGTGGG", "GTCACGTGGG");
        let rr = String::from_utf8(revcomp(r.as_bytes())).unwrap();
        let h = d.detect(rr.as_bytes()).unwrap();
        assert!(!h.forward);
        assert_eq!(&h.barcode[..], &[0, 0]);
        let expect = revcomp(INSERT.as_bytes());
        assert_eq!(&rr.as_bytes()[h.insert.clone()], &expect[..]);
    }

    #[test]
    fn repeated_detection_is_stable() {
        let mut d = toy();
        let r = read("TTGGAACCTTGG", "TTTGGCA", "CCGGTTA", INSERT, true);
        let first = d.detect(r.as_bytes()).unwrap();
        for _ in 0..3 {
            assert_eq!(d.detect(r.as_bytes()).unwrap(), first);
        }
    }

    #[test]
    fn untrimmed_far_end_is_kept() {
        let mut d = toy();
        let r = read("", "TTTGGCA", "GATTACA", INSERT, false);
        let h = d.detect(r.as_bytes()).unwrap();
        assert_eq!(&r.as_bytes()[h.insert.clone()], INSERT.as_bytes());
    }

    #[test]
    fn chimera_is_truncated() {
        let mut d = toy();
        let r = read("", "TTTGGCA", "GATTACA", &format!("{INSERT}AGATGTGTATAAGAGACAGTTTTTTTTTTTTTTT"), false);
        let h = d.detect(r.as_bytes()).unwrap();
        assert_eq!(&r.as_bytes()[h.insert.clone()], INSERT.as_bytes());
    }

    #[test]
    fn conflicting_ends_rejected() {
        let mut d = toy();
        let a = read("", "TTTGGCA", "GATTACA", INSERT, false);
        let b = read("", "AAACCTG", "GATTACA", "", false);
        let r = format!("{a}{}", String::from_utf8(revcomp(b.as_bytes())).unwrap());
        assert_eq!(d.detect(r.as_bytes()), Err(LongReadFail::ConflictingEnds));
    }

    #[test]
    fn no_cassette() {
        let mut d = toy();
        let r = INSERT.repeat(5);
        assert_eq!(d.detect(r.as_bytes()), Err(LongReadFail::NoCassette));
    }

    #[test]
    fn ambiguous_barcode_rejected() {
        let mut d = toy();
        //"TTTGGCC" is 1 from TTTGGCA only -> ok; "GGGGGGG" is far from everything -> bad
        let r = read("", "GGGGGGG", "GATTACA", INSERT, true);
        assert_eq!(d.detect(r.as_bytes()), Err(LongReadFail::BadBarcode));
    }
}
