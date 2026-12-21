//! CAP-seq long read single-microbe genomics, Li et al. 2026 Nature Methods,
//! doi:10.1038/s41592-026-03360-y (NGDC BioProject PRJCA047574).
//!
//! Nanopore read, cassette end, read from the outer end inwards (Supplementary Table 1, "Final read"):
//!
//!   [other adapters] CTACACGACGCTCTTCCGATCT BC1(7) ACAG BC2(7) GTCA BC3(7)
//!                    GTCTCGTGGGCTCGG AGATGTGTATAAGAGACAG [genomic insert]
//!                    CTGTCTCTTATACACATCT GACGCTGCCGACGA [other adapters]
//!
//! i.e. bulk PCR forward handle, three 7 bp barcode blocks from the bead with two fixed linkers,
//! the N7 handle and the Tn5 mosaic end. The far end carries the N5 Tn5 adapter; in the deposited
//! reads it is preceded by Illumina P5 and an 8 bp i5 index (AATGATACGGCGACCACCGAGATCTACAC NNNNNNNN
//! TCGTCGGCAGCGTC AGATGTGTATAAGAGACAG, read from the far end inwards).
//! Reads occur in both orientations. Barcodes: 3 pools x 96 (authors' barcode_seq.xlsx,
//! github.com/Liulab2023/CAP-seq), named A01..A96, B01..B96, C01..C96 in their order.
//!
//! Observed in the deposited reads (CRR2205494, five-pool mock): the cassette starts ~0-110 bp
//! into the read; indels inside the barcode region are common (~45% of cassettes are not
//! exactly 29 bp between PCR handle and N7); adapters frequently carry several errors;
//! internal mosaic ends (chimeras) occur in ~1.5% of reads. Hence template alignment rather than
//! fixed-position parsing, see [`crate::barcode::longread`].

use std::io::{BufRead, Cursor};

use crate::barcode::longread::{
    AdapterPattern, LongReadDebarcoder, LongReadParams, Segment, TemplateLayout, WhitelistIndex,
};
use crate::common::ReadPair;

pub const LI2026_PCR_HANDLE: &[u8] = b"CTACACGACGCTCTTCCGATCT";
pub const LI2026_LINKER1: &[u8] = b"ACAG";
pub const LI2026_LINKER2: &[u8] = b"GTCA";
pub const LI2026_N7_HANDLE: &[u8] = b"GTCTCGTGGGCTCGG";
pub const TN5_MOSAIC_END: &[u8] = b"AGATGTGTATAAGAGACAG";
/// N5 handle + mosaic end, as read from the far end of the read inwards
pub const LI2026_N5_ADAPTER: &[u8] = b"TCGTCGGCAGCGTCAGATGTGTATAAGAGACAG";
/// Full far-end construct as observed in the reads: Illumina P5, 8 bp i5 index (any), N5 handle, mosaic end
pub const LI2026_FAR_END_P5: &[u8] =
    b"AATGATACGGCGACCACCGAGATCTACACNNNNNNNNTCGTCGGCAGCGTCAGATGTGTATAAGAGACAG";

#[derive(Clone)]
pub struct Li2026Chemistry {
    debarcoder: LongReadDebarcoder,
}

impl Li2026Chemistry {
    pub fn new(max_block_dist: u8, min_block_margin: u8) -> anyhow::Result<Self> {
        Self::with_pools(Self::load_pools()?, max_block_dist, min_block_margin)
    }

    /// The embedded whitelist: 3 pools of (name, sequence)
    pub fn load_pools() -> anyhow::Result<Vec<Vec<(String, String)>>> {
        let mut pools: Vec<Vec<(String, String)>> = vec![Vec::new(); 3];
        let reader = Cursor::new(include_bytes!("li2026_barcodes.tsv"));
        for (i, line) in reader.lines().enumerate() {
            let line = line?;
            if i == 0 || line.is_empty() {
                continue;
            }
            let parts: Vec<&str> = line.split('\t').collect();
            if parts.len() != 3 {
                anyhow::bail!("Malformed li2026 barcode line: {line}");
            }
            let pool = match parts[0] {
                "A" => 0,
                "B" => 1,
                "C" => 2,
                p => anyhow::bail!("Unknown li2026 barcode pool {p}"),
            };
            pools[pool].push((parts[1].to_string(), parts[2].to_string()));
        }
        Ok(pools)
    }

    /// Construct with given whitelist pools (used for evaluation with decoy barcodes)
    pub fn with_pools(
        pools: Vec<Vec<(String, String)>>,
        max_block_dist: u8,
        min_block_margin: u8,
    ) -> anyhow::Result<Self> {
        let whitelists = pools
            .iter()
            .map(|p| WhitelistIndex::new(p, 0))
            .collect::<anyhow::Result<Vec<_>>>()?;

        let layout = TemplateLayout::new(vec![
            Segment::Fixed(LI2026_PCR_HANDLE.to_vec()),
            Segment::Barcode { len: 7, pool: 0 },
            Segment::Fixed(LI2026_LINKER1.to_vec()),
            Segment::Barcode { len: 7, pool: 1 },
            Segment::Fixed(LI2026_LINKER2.to_vec()),
            Segment::Barcode { len: 7, pool: 2 },
            Segment::Fixed(LI2026_N7_HANDLE.to_vec()),
            Segment::Fixed(TN5_MOSAIC_END.to_vec()),
        ]);

        let params = LongReadParams {
            //cassette ends at most ~200 bp into the read
            end_window: 250,
            //64 fixed bases; ~25% divergence allowed. Precision comes from the whitelist check
            max_template_dist: 16,
            block_flank: 3,
            block_slack: 2,
            max_block_dist,
            min_block_margin,
            max_total_block_dist: 2 * max_block_dist,
            //Most specific first: the long construct tolerates more errors at the same specificity
            far_end_adapters: vec![
                AdapterPattern::new(LI2026_FAR_END_P5, 18),
                AdapterPattern::new(LI2026_N5_ADAPTER, 6),
                AdapterPattern::new(TN5_MOSAIC_END, 2),
            ],
            far_end_window: 250,
            internal_adapters: vec![AdapterPattern::new(TN5_MOSAIC_END, 1)],
            min_insert_len: 50,
        };

        Ok(Li2026Chemistry {
            debarcoder: LongReadDebarcoder::new(&layout, whitelists, params)?,
        })
    }

    /// Access to the generic debarcoder, e.g. for statistics
    pub fn debarcoder_mut(&mut self) -> &mut LongReadDebarcoder {
        &mut self.debarcoder
    }
}

impl crate::barcode::Chemistry for Li2026Chemistry {
    ///////////////////////////////
    /// No preparation needed: the cassette is searched for in every read
    fn prepare_using_rp_vecs<C: bascet_core::Composite>(
        &mut self,
        _vec_r1: Vec<C>,
        _vec_r2: Vec<C>,
    ) -> anyhow::Result<()>
    where
        C: bascet_core::Get<bascet_core::attr::sequence::R0>,
        <C as bascet_core::Get<bascet_core::attr::sequence::R0>>::Value: AsRef<[u8]>,
    {
        Ok(())
    }

    ///////////////////////////////
    /// Detect barcode, and trim if ok. Single-end: only R1 is used
    fn detect_barcode_and_trim<'a>(
        &mut self,
        r1_seq: &'a [u8],
        r1_qual: &'a [u8],
        r2_seq: &'a [u8],
        r2_qual: &'a [u8],
    ) -> (u32, ReadPair<'a>) {
        if r1_seq.len() == r1_qual.len()
            && let Ok(hit) = self.debarcoder.detect(r1_seq)
        {
            let bc = (hit.barcode[0] << 16) | (hit.barcode[1] << 8) | hit.barcode[2];
            return (
                bc,
                ReadPair {
                    r1: &r1_seq[hit.insert.clone()],
                    r2: r2_seq,
                    q1: &r1_qual[hit.insert],
                    q2: r2_qual,
                    umi: &[],
                },
            );
        }
        (
            u32::MAX, //=Discard
            ReadPair {
                r1: r1_seq,
                r2: r2_seq,
                q1: r1_qual,
                q2: r2_qual,
                umi: &[],
            },
        )
    }

    fn bcindexu32_to_bcu8(&self, index32: &u32) -> Vec<u8> {
        let wl = self.debarcoder.whitelists();
        let a = (index32 >> 16) & 0xff;
        let b = (index32 >> 8) & 0xff;
        let c = index32 & 0xff;
        format!("{}_{}_{}", wl[0].name(a), wl[1].name(b), wl[2].name(c)).into_bytes()
    }

    /// Names are zero-padded in whitelist order, so the index itself sorts like the name
    fn read_profile(&self) -> crate::barcode::ReadProfile {
        crate::barcode::ReadProfile::Long
    }

    fn bcindexu32_to_sort_key(&self, index32: &u32) -> u32 {
        *index32
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::barcode::Chemistry;
    use crate::barcode::longread::revcomp;

    /// Evaluate on real reads: recovery, failure reasons, speed, and precision estimated with decoy
    /// barcodes (random 7-mers >= 2 substitutions from all real and other decoy barcodes; the library
    /// cannot contain them, so calls to a decoy are false). Run with
    /// LI2026_EVAL_FASTQ=reads.fastq[.gz] cargo +nightly test --release -p bascet-cli --lib li2026_eval -- --ignored --nocapture
    /// Optional: LI2026_EVAL_N (reads, default 100000), LI2026_EVAL_DIST, LI2026_EVAL_MARGIN,
    /// LI2026_EVAL_DUMP=path (writes "reason<TAB>mean_q<TAB>sequence" for up to 5000 failed reads per reason)
    #[test]
    #[ignore]
    fn li2026_eval_real_reads() {
        use crate::barcode::longread::LongReadFail;
        use std::collections::HashMap;
        let Ok(path) = std::env::var("LI2026_EVAL_FASTQ") else {
            eprintln!("LI2026_EVAL_FASTQ not set");
            return;
        };
        let n: usize = std::env::var("LI2026_EVAL_N").ok().and_then(|v| v.parse().ok()).unwrap_or(100_000);
        let dist: u8 = std::env::var("LI2026_EVAL_DIST").ok().and_then(|v| v.parse().ok()).unwrap_or(2);
        let margin: u8 = std::env::var("LI2026_EVAL_MARGIN").ok().and_then(|v| v.parse().ok()).unwrap_or(1);

        //Add decoys to each pool
        let mut pools = Li2026Chemistry::load_pools().unwrap();
        let mut rng: u64 = 0x9E3779B97F4A7C15;
        let mut next = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        let hamming = |a: &str, b: &str| a.bytes().zip(b.bytes()).filter(|(x, y)| x != y).count();
        let nreal = pools[0].len();
        for pool in pools.iter_mut() {
            let mut k = 0;
            while k < nreal {
                let s: String = (0..7).map(|_| b"ACGT"[(next() % 4) as usize] as char).collect();
                if pool.iter().all(|(_, e)| hamming(e, &s) >= 2) {
                    pool.push((format!("decoy{k}"), s));
                    k += 1;
                }
            }
        }
        let mut c = Li2026Chemistry::with_pools(pools, dist, margin).unwrap();

        let file = std::fs::File::open(&path).unwrap();
        let reader: Box<dyn std::io::Read> = if path.ends_with(".gz") {
            Box::new(flate2::read::MultiGzDecoder::new(file))
        } else {
            Box::new(file)
        };
        let mut lines = std::io::BufReader::new(reader).lines();
        let mut fails: HashMap<LongReadFail, usize> = HashMap::new();
        let (mut total, mut ok, mut decoy_blocks, mut decoy_reads, mut fwd) = (0usize, 0usize, 0usize, 0usize, 0usize);
        let mut edits: HashMap<u8, usize> = HashMap::new();
        let mut insert_bases = 0usize;
        let mut read_bases = 0usize;
        let mut qstat = [(0usize, 0usize, 0usize); 4]; //reads, calls, decoy calls
        let mut dump = std::env::var("LI2026_EVAL_DUMP")
            .ok()
            .map(|p| std::io::BufWriter::new(std::fs::File::create(p).unwrap()));
        let mut dumped: HashMap<LongReadFail, usize> = HashMap::new();
        let started = std::time::Instant::now();
        while total < n {
            let (Some(Ok(_)), Some(Ok(seq)), Some(Ok(_)), Some(Ok(qual))) = (lines.next(), lines.next(), lines.next(), lines.next()) else {
                break;
            };
            //mean read quality, binned: <8, 8-10, 10-12, >=12
            let perr: f64 = qual.bytes().map(|q| 10f64.powf(-((q - 33) as f64) / 10.0)).sum::<f64>() / qual.len().max(1) as f64;
            let mq = -10.0 * perr.log10();
            let qbin = if mq < 8.0 { 0 } else if mq < 10.0 { 1 } else if mq < 12.0 { 2 } else { 3 };
            qstat[qbin].0 += 1;
            total += 1;
            read_bases += seq.len();
            match c.debarcoder.detect(seq.as_bytes()) {
                Ok(h) => {
                    ok += 1;
                    qstat[qbin].1 += 1;
                    if h.barcode.iter().any(|&i| i as usize >= nreal) {
                        qstat[qbin].2 += 1;
                    }
                    if h.forward {
                        fwd += 1;
                    }
                    *edits.entry(h.block_edits).or_default() += 1;
                    insert_bases += h.insert.len();
                    let nd = h.barcode.iter().filter(|&&i| i as usize >= nreal).count();
                    decoy_blocks += nd;
                    if nd > 0 {
                        decoy_reads += 1;
                    }
                }
                Err(e) => {
                    *fails.entry(e).or_default() += 1;
                    if let Some(w) = dump.as_mut() {
                        let k = dumped.entry(e).or_default();
                        if *k < 5000 {
                            *k += 1;
                            use std::io::Write;
                            writeln!(w, "{e:?}\t{mq:.1}\t{seq}").unwrap();
                        }
                    }
                }
            }
        }
        let el = started.elapsed().as_secs_f64();
        eprintln!("reads {total}, debarcoded {ok} ({:.1}%), forward {:.1}%", 100.0 * ok as f64 / total as f64, 100.0 * fwd as f64 / ok.max(1) as f64);
        eprintln!("fails {fails:?}");
        eprintln!("block edits of calls {:?}", { let mut v: Vec<_> = edits.into_iter().collect(); v.sort(); v });
        eprintln!(
            "decoy: reads with any decoy block {decoy_reads} ({:.3}% of calls); decoy blocks {decoy_blocks} ({:.3}% of blocks)",
            100.0 * decoy_reads as f64 / ok.max(1) as f64,
            100.0 * decoy_blocks as f64 / (3 * ok).max(1) as f64
        );
        eprintln!("insert bases kept {:.1}% of all read bases", 100.0 * insert_bases as f64 / read_bases as f64);
        for (name, (r, c, d)) in ["Q<8", "Q8-10", "Q10-12", "Q>=12"].iter().zip(qstat) {
            eprintln!(
                "  {name}: reads {r}, debarcoded {:.1}%, decoy calls {:.3}%",
                100.0 * c as f64 / r.max(1) as f64,
                100.0 * d as f64 / c.max(1) as f64
            );
        }
        eprintln!("time {el:.2}s, {:.1} us/read, {:.1} Mbp/s", 1e6 * el / total as f64, read_bases as f64 / el / 1e6);
    }

    /// The error-tolerant searches must not fire on genomic (here: random) sequence
    #[test]
    fn random_sequence_false_positive_rates() {
        use bio::pattern_matching::myers::MyersBuilder;
        let mut rng: u64 = 0x2545F4914F6CDD1D;
        let mut next = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        let n = 2000;
        let (mut far_hits, mut cassette_hits) = (0, 0);
        let mut c = Li2026Chemistry::new(2, 2).unwrap();
        let far = MyersBuilder::new()
            .ambig(b'N', b"ACGT")
            .build_long_64(LI2026_FAR_END_P5.iter().copied());
        for _ in 0..n {
            let s: Vec<u8> = (0..1000).map(|_| b"ACGT"[(next() % 4) as usize]).collect();
            if far.find_all_end(s[..250].iter().copied(), 18).next().is_some() {
                far_hits += 1;
            }
            if c.debarcoder.detect(&s).is_ok() {
                cassette_hits += 1;
            }
        }
        eprintln!("random: far-end hits {far_hits}/{n}, cassette hits {cassette_hits}/{n}");
        //far-end template: < 0.5% of 250 bp windows; debarcoding: no random read accepted
        assert!(far_hits * 200 < n, "far-end false hits {far_hits}/{n}");
        assert_eq!(cassette_hits, 0, "random reads debarcoded");
    }

    #[test]
    fn whitelist_loads_and_names() {
        let c = Li2026Chemistry::new(2, 1).unwrap();
        let wl = c.debarcoder.whitelists();
        assert_eq!(wl.len(), 3);
        assert!(wl.iter().all(|w| w.len() == 96));
        assert_eq!(c.bcindexu32_to_bcu8(&((0 << 16) | (4 << 8) | 95)), b"A01_B05_C96");
    }

    #[test]
    fn synthetic_read_both_orientations() {
        let mut c = Li2026Chemistry::new(2, 1).unwrap();
        //A01=AAACCTG B02=AAATCCA C03=AAATGAG
        let insert = "ATGCGTACGTTAGCCGATCGATCGGCTAGCTAGGCTAACGTTAGCAGCTAGCTAGCATCGACTGACTGATCGAT";
        let read = format!(
            "TTGTACCTGCTC{}AAACCTGACAGAAATCCAGTCAAAATGAGGTCTCGTGGGCTCGGAGATGTGTATAAGAGACAG{}CTGTCTCTTATACACATCTGACGCTGCCGACGAGGT",
            String::from_utf8(LI2026_PCR_HANDLE.to_vec()).unwrap(),
            insert
        );
        for r in [read.as_bytes().to_vec(), revcomp(read.as_bytes())] {
            let q = vec![b'I'; r.len()];
            let (bc, rp) = c.detect_barcode_and_trim(&r, &q, &[], &[]);
            assert_eq!(c.bcindexu32_to_bcu8(&bc), b"A01_B02_C03");
            assert_eq!(rp.r1.len(), insert.len());
        }
    }
}
