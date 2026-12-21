// use crate::command::getraw::GetRawChemistry;

///////////////////////////////
/// This trait defines a "single cell chemistry" i.e. barcoding, UMI-definition, trimming, etc
///
#[enum_dispatch::enum_dispatch]
pub trait Chemistry {
    ///////////////////////////////
    /// Prepare a chemistry by e.g. fine-tuning parameters or binding barcode position
    fn prepare_using_rp_files(
        &mut self,
        _fastq_file_r1: &mut seq_io::fastq::Reader<Box<dyn std::io::Read>>,
        _fastq_file_r2: &mut seq_io::fastq::Reader<Box<dyn std::io::Read>>,
    ) -> anyhow::Result<()> {
        unimplemented!();
    }

    fn prepare_using_rp_vecs<C: bascet_core::Composite>(
        &mut self,
        _vec_r1: Vec<C>,
        _vec_r2: Vec<C>,
    ) -> anyhow::Result<()>
    where
        C: bascet_core::Get<bascet_core::attr::sequence::R0>,
        <C as bascet_core::Get<bascet_core::attr::sequence::R0>>::Value: AsRef<[u8]>,
    {
        unimplemented!();
    }

    ///////////////////////////////
    /// Detect barcode, and trim if ok
    fn detect_barcode_and_trim<'a>(
        &mut self,
        _r1_seq: &'a [u8],
        _r1_qual: &'a [u8],
        _r2_seq: &'a [u8],
        _r2_qual: &'a [u8],
    ) -> (u32, crate::common::ReadPair<'a>) {
        unimplemented!();
    } // get back if ok, cellid, readpair

    fn bcindexu32_to_bcu8(&self, _index32: &u32) -> Vec<u8> {
        unimplemented!()
    }

    fn bcindexu32_to_sort_key(&self, index32: &u32) -> u32 {
        *index32
    }

    ///////////////////////////////
    /// Read-length class of this chemistry. getraw sizes its read batches, work
    /// batches and first-round sort chunks from it: the defaults are tuned for
    /// short reads and can stall when kilobase reads pin the decode arenas.
    fn read_profile(&self) -> ReadProfile {
        ReadProfile::Short
    }
}

/// Typical read length of a chemistry, as far as buffer sizing is concerned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadProfile {
    /// Illumina-style reads of up to a few hundred bases.
    Short,
    /// Nanopore or PacBio reads of kilobases, occasionally hundreds of kilobases.
    Long,
}
