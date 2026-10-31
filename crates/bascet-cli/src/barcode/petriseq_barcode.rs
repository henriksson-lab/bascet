//! PETRI-seq, including Yanai/Pountain Nature 2024 (GSE217715).
//! R1: UMI 0..7, BC3 7..14, linker 14..29, BC2 29..36,
//! linker 36..50, BC1 50..57. R2 is the transcript read.
//! References: doi:10.1038/s41586-023-06974-w and
//! https://tavazoielab.c2b2.columbia.edu/PETRI-seq/.
use std::sync::{Arc, LazyLock};

use anyhow::{Result, ensure};
use bascet_core::{Composite, Get, attr::sequence::R0};
use tracing::info;

use super::Chemistry;
use crate::common::ReadPair;

const INVALID: u16 = u16::MAX;
const AMBIGUOUS: u16 = u16::MAX - 1;
const LOOKUP_SIZE: usize = 78_125; // 5^7: A/C/G/T/N.
const LINKER3: &[u8] = b"GGTCCTTGGCTTCGC";
const LINKER2: &[u8] = b"CCTCCTACGCCAGA";
const BARCODE_RANGES: [(usize, usize); 3] = [(50, 57), (29, 36), (7, 14)];

#[derive(Default)]
struct BarcodeRound {
    barcodes: Vec<(String, [u8; 7])>,
    lookup: Vec<u16>,
}

fn key(sequence: &[u8]) -> Option<usize> {
    if sequence.len() != 7 {
        return None;
    }
    sequence.iter().try_fold(0, |value, base| {
        let digit = match base.to_ascii_uppercase() {
            b'A' => 0,
            b'C' => 1,
            b'G' => 2,
            b'T' => 3,
            b'N' => 4,
            _ => return None,
        };
        Some(value * 5 + digit)
    })
}

impl BarcodeRound {
    fn build_lookup(&mut self, followed_by_separator: bool) {
        // Plate order (a1,a2,...,a10) is not lexical (a1,a10,...,a2).
        // Rank names before assigning IDs, so integer sorting is correct.
        self.barcodes.sort_unstable_by(|a, b| {
            a.0.bytes()
                .chain(followed_by_separator.then_some(b'_'))
                .cmp(b.0.bytes().chain(followed_by_separator.then_some(b'_')))
        });
        self.lookup = vec![INVALID; LOOKUP_SIZE];
        for (index, (_, barcode)) in self.barcodes.iter().enumerate() {
            for position in 0..7 {
                for base in b"ACGTN" {
                    let mut variant = *barcode;
                    variant[position] = *base;
                    let distance = u16::from(*base != barcode[position]);
                    let candidate = (distance << 8) | index as u16;
                    let entry = &mut self.lookup[key(&variant).expect("embedded DNA barcode")];
                    if *entry == INVALID
                        || distance == 0
                        || (*entry != AMBIGUOUS && distance < (*entry >> 8))
                    {
                        *entry = candidate;
                    } else if *entry != candidate
                        && (*entry == AMBIGUOUS || distance == (*entry >> 8))
                    {
                        *entry = AMBIGUOUS;
                    }
                }
            }
        }
    }
    fn identify(&self, sequence: &[u8], max_mismatches: u8) -> Option<u8> {
        let hit = self.lookup[key(sequence)?];
        if hit >= AMBIGUOUS || (hit >> 8) > u16::from(max_mismatches) {
            None
        } else {
            Some(hit as u8)
        }
    }
}

static BARCODE_ROUNDS: LazyLock<Arc<[BarcodeRound; 3]>> = LazyLock::new(|| {
    let mut rounds: [BarcodeRound; 3] = std::array::from_fn(|_| BarcodeRound::default());
    for line in include_str!("petriseq_barcodes.tsv").lines().skip(1) {
        let mut columns = line.split('\t');
        let round: usize = columns
            .next()
            .expect("barcode round")
            .parse()
            .expect("round number");
        let well = columns.next().expect("barcode well");
        let sequence: [u8; 7] = columns
            .next()
            .expect("barcode sequence")
            .as_bytes()
            .try_into()
            .expect("7-base PETRI-seq barcode");
        rounds[round - 1].barcodes.push((well.to_owned(), sequence));
    }
    for (index, round) in rounds.iter_mut().enumerate() {
        assert_eq!(round.barcodes.len(), 96);
        round.build_lookup(index < 2);
    }
    Arc::new(rounds)
});

#[derive(Clone)]
pub struct PetriseqChemistry {
    rounds: Arc<[BarcodeRound; 3]>,
    max_barcode_mismatches: u8,
}

impl Default for PetriseqChemistry {
    fn default() -> Self {
        Self::new(1)
    }
}

impl PetriseqChemistry {
    pub fn new(max_barcode_mismatches: u8) -> Self {
        assert!(max_barcode_mismatches <= 1);
        Self {
            rounds: Arc::clone(&BARCODE_ROUNDS),
            max_barcode_mismatches,
        }
    }

    fn barcode_index(&self, r1: &[u8]) -> Option<u32> {
        if r1.len() < 57 {
            return None;
        }
        // Anchor fixed offsets with <=2 substitutions per linker. Shifted
        // layouts and indels are not silently interpreted as this chemistry.
        for (observed, expected) in [(&r1[14..29], LINKER3), (&r1[36..50], LINKER2)] {
            if observed
                .iter()
                .zip(expected)
                .filter(|(a, b)| !a.eq_ignore_ascii_case(b))
                .count()
                > 2
            {
                return None;
            }
        }
        let mut index = 0u32;
        for (round, (start, end)) in self.rounds.iter().zip(BARCODE_RANGES) {
            index = (index << 8)
                | u32::from(round.identify(&r1[start..end], self.max_barcode_mismatches)?);
        }
        Some(index)
    }
}

impl Chemistry for PetriseqChemistry {
    fn prepare_using_rp_vecs<C: Composite>(&mut self, vec_r1: Vec<C>, vec_r2: Vec<C>) -> Result<()>
    where
        C: Get<R0>,
        <C as Get<R0>>::Value: AsRef<[u8]>,
    {
        ensure!(
            !vec_r1.is_empty() && vec_r1.len() == vec_r2.len(),
            "PETRI-seq requires matched R1 (barcodes/UMI) and R2 (transcript) FASTQs"
        );
        let sampled = vec_r1.len().min(1000);
        let matched = vec_r1
            .iter()
            .zip(&vec_r2)
            .take(sampled)
            .filter(|(r1, r2)| {
                !r2.as_bytes::<R0>().is_empty() && self.barcode_index(r1.as_bytes::<R0>()).is_some()
            })
            .count();
        ensure!(
            matched > 0,
            "No PETRI-seq barcodes found in sampled R1 reads. Expected 7-base UMI and BC3/BC2/BC1 at offsets 7/29/50; check mate order and raw FASTQ layout"
        );
        info!(
            sampled,
            matched,
            max_barcode_mismatches = self.max_barcode_mismatches,
            "Prepared PETRI-seq: retain R2 transcript and 7-base R1 UMI"
        );
        Ok(())
    }

    fn detect_barcode_and_trim<'a>(
        &mut self,
        r1_seq: &'a [u8],
        r1_qual: &'a [u8],
        r2_seq: &'a [u8],
        r2_qual: &'a [u8],
    ) -> (u32, ReadPair<'a>) {
        let original = ReadPair {
            r1: r1_seq,
            r2: r2_seq,
            q1: r1_qual,
            q2: r2_qual,
            umi: &[],
        };
        if r1_seq.len() != r1_qual.len() || r2_seq.len() != r2_qual.len() || r2_seq.is_empty() {
            return (u32::MAX, original);
        }
        match self.barcode_index(r1_seq) {
            Some(index) => (
                index,
                ReadPair {
                    r1: &[],
                    r2: r2_seq,
                    q1: &[],
                    q2: r2_qual,
                    umi: &r1_seq[..7],
                },
            ),
            None => (u32::MAX, original),
        }
    }

    fn bcindexu32_to_bcu8(&self, index32: &u32) -> Vec<u8> {
        let indices = [(index32 >> 16) & 255, (index32 >> 8) & 255, index32 & 255];
        let names: Vec<_> = self
            .rounds
            .iter()
            .zip(indices)
            .map(|(round, index)| round.barcodes[index as usize].0.as_str())
            .collect();
        names.join("_").into_bytes()
    }
    // Default identity sort key works: IDs rank the rendered BC1_BC2_BC3.
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r1(chemistry: &PetriseqChemistry, indices: [usize; 3]) -> Vec<u8> {
        let mut read = b"ACGTNAC".to_vec();
        read.extend_from_slice(&chemistry.rounds[2].barcodes[indices[2]].1);
        read.extend_from_slice(LINKER3);
        read.extend_from_slice(&chemistry.rounds[1].barcodes[indices[1]].1);
        read.extend_from_slice(LINKER2);
        read.extend_from_slice(&chemistry.rounds[0].barcodes[indices[0]].1);
        read.push(b'T'); // Actual Yanai R1 reads have 58 cycles.
        read
    }

    #[test]
    fn petriseq_extracts_umi_and_only_r2_transcript() {
        let mut chemistry = PetriseqChemistry::default();
        let read = r1(&chemistry, [0, 0, 0]);
        let quality = vec![b'I'; read.len()];
        let (index, pair) = chemistry.detect_barcode_and_trim(&read, &quality, b"ACGT", b"ABCD");
        assert_ne!(index, u32::MAX);
        assert_eq!(chemistry.bcindexu32_to_bcu8(&index), b"a10_b10_c1");
        assert_eq!(pair.umi, b"ACGTNAC");
        assert!(pair.r1.is_empty() && pair.q1.is_empty());
        assert_eq!(pair.r2, b"ACGT");
        assert_eq!(pair.q2, b"ABCD");
    }

    #[test]
    fn petriseq_corrects_unique_single_substitutions_including_n() {
        let chemistry = PetriseqChemistry::default();
        let original = r1(&chemistry, [0, 1, 2]);
        let expected = chemistry.barcode_index(&original).unwrap();
        for (start, _) in BARCODE_RANGES {
            for base in b"ACGTN" {
                let mut read = original.clone();
                read[start] = *base;
                assert_eq!(chemistry.barcode_index(&read), Some(expected));
                if *base != original[start] {
                    assert_eq!(PetriseqChemistry::new(0).barcode_index(&read), None);
                }
            }
        }
    }

    #[test]
    fn petriseq_rejects_invalid_short_and_shifted_reads_without_panics() {
        let mut chemistry = PetriseqChemistry::default();
        let valid = r1(&chemistry, [0, 0, 0]);
        for length in 0..57 {
            assert_eq!(chemistry.barcode_index(&valid[..length]), None);
        }
        let mut bad = valid.clone();
        bad[7..14].fill(b'N');
        assert_eq!(chemistry.barcode_index(&bad), None);
        let mut shifted = valid.clone();
        shifted.insert(0, b'A');
        assert_eq!(chemistry.barcode_index(&shifted), None);
        let quality = vec![b'I'; valid.len()];
        assert_eq!(
            chemistry
                .detect_barcode_and_trim(&valid, &quality[..56], b"AC", b"II")
                .0,
            u32::MAX
        );
        assert_eq!(
            chemistry
                .detect_barcode_and_trim(&valid, &quality, b"", b"")
                .0,
            u32::MAX
        );
        assert_eq!(
            chemistry
                .detect_barcode_and_trim(&valid, &quality, b"AC", b"I")
                .0,
            u32::MAX
        );
    }

    #[test]
    fn petriseq_embedded_whitelists_and_sort_keys_are_unambiguous() {
        let chemistry = PetriseqChemistry::default();
        for round in chemistry.rounds.iter() {
            assert!(!round.lookup.contains(&AMBIGUOUS));
            for (index, (_, sequence)) in round.barcodes.iter().enumerate() {
                assert_eq!(round.identify(sequence, 0), Some(index as u8));
            }
        }
        for varying_round in 0..3 {
            let mut previous = Vec::new();
            for index in 0..96 {
                let mut indices = [0; 3];
                indices[varying_round] = index;
                let read = r1(&chemistry, indices);
                let id = chemistry.barcode_index(&read).unwrap();
                let name = chemistry.bcindexu32_to_bcu8(&id);
                assert!(previous < name);
                assert_eq!(chemistry.bcindexu32_to_sort_key(&id), id);
                previous = name;
            }
        }
    }

    #[test]
    fn petriseq_rejects_tied_matches() {
        let mut round = BarcodeRound {
            barcodes: vec![("a".into(), *b"AAAAAAA"), ("b".into(), *b"CAAAAAA")],
            lookup: Vec::new(),
        };
        round.build_lookup(false);
        assert_eq!(round.identify(b"AAAAAAA", 1), Some(0));
        assert_eq!(round.identify(b"CAAAAAA", 1), Some(1));
        assert_eq!(round.identify(b"NAAAAAA", 1), None);
    }
}
