use clap::{Args, ValueEnum};
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;

use std::sync::Arc;
use std::sync::Mutex;

use noodles::core::{Position, Region};
use noodles::sam::alignment::RecordBuf as BamRecord;
use tracing::info;

use noodles::gff::feature::record::Strand;

use super::determine_thread_counts_1;
use crate::fileformat::new_anndata::SparseMatrixAnnDataWriter;
use crate::umi::umi_dedup::UMIcounter;
use crate::utils::{atomic_temp_path, publish_atomic_output};

use sprs::{CsMat, TriMat};

use crate::fileformat::gff::*;

type Cellid = Vec<u8>;

/// UMI mode preserves the original directional deduplication behavior.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum FeatureCountMode {
    Umi,
    /// Count primary mapped alignment records without UMI deduplication.
    Reads,
}

impl FeatureCountMode {
    fn includes(self, flags: noodles::sam::alignment::record::Flags) -> bool {
        !flags.is_unmapped()
            && (self == Self::Umi || (!flags.is_secondary() && !flags.is_supplementary()))
    }
}

#[derive(Args)]
pub struct CountFeatureCMD {
    /// BAM or CRAM file; has to be sorted
    #[arg(short = 'i', value_parser)]
    pub path_in: PathBuf,

    /// GFF3 file
    #[arg(short = 'g', value_parser)]
    pub path_gff: PathBuf,

    /// Full path to file to store in
    #[arg(short = 'o', value_parser)]
    pub path_out: PathBuf,

    // Feature to count
    #[arg(long = "use-feature", default_value = "gene")]
    //Not used, but kept here for consistency with other commands
    pub use_feature: String,

    // Attribute id for gene ID
    #[arg(long = "attr-id", default_value = "gene_id")]
    //Not used, but kept here for consistency with other commands
    pub attr_id: String,

    // Attribute id for gene ID
    #[arg(long = "attr-name", default_value = "name")]
    //Not used, but kept here for consistency with other commands
    pub attr_name: String,

    /// Counting unit; reads counts each primary mapped alignment, on either strand.
    /// An alignment overlapping multiple features contributes to every feature.
    #[arg(long = "count-mode", value_enum, default_value = "umi")]
    pub count_mode: FeatureCountMode,

    /// Optional one-cell-ID-per-line file, retaining zero-count cells in the matrix.
    #[arg(long = "cells", value_parser)]
    pub path_cells: Option<PathBuf>,

    // Temp file directory
    #[arg(short = 't', value_parser= clap::value_parser!(PathBuf), default_value = "temp")]
    //Not used, but kept here for consistency with other commands
    pub path_tmp: PathBuf,

    //Thread settings
    #[arg(short = '@', value_parser = clap::value_parser!(usize))]
    num_threads_total: Option<usize>,
}
impl CountFeatureCMD {
    pub fn try_execute(&mut self) -> anyhow::Result<()> {
        let num_threads_total = determine_thread_counts_1(self.num_threads_total)?;
        info!("Using threads {}", num_threads_total);

        //TODO Can check that input file is sorted via header

        let gff_settings = GFFparseSettings {
            use_feature: self.use_feature.clone(),
            attr_id: self.attr_id.clone(),
            attr_name: self.attr_name.clone(),
        };

        CountFeature::run(
            self.path_in.clone(),
            self.path_gff.clone(),
            self.path_out.clone(),
            gff_settings,
            num_threads_total,
            self.count_mode,
            self.path_cells.as_ref(),
        )?;

        info!("CountFeature has finished succesfully");
        Ok(())
    }
}

/*
pub enum BascetStrand {  //equivalent to GFF
    None,
    Forward,
    Reverse,
    Unknown,
}
 */

///
/// Counter known and unknown cells. This is used to reduce memory consumption by avoiding the storage of strings.
/// Known cells already have
///
/// an option is to rewrite this using https://docs.rs/flashmap/latest/flashmap/ ; but not sure if possible if we need to generate IDs too
///
pub struct CountPerCell {
    pub known_cells: Arc<CellIntMapping>,
    pub counter_known_cell: BTreeMap<u32, u32>, //Option: store a list (cell, cnt), and presort until later
    pub counter_other_cell: BTreeMap<Vec<u8>, u32>,
    //we are now sorting triplets at the end, so treemap is overkill.
    //also, does clear() remove the underlying allocation? for hashmap, it retains the allocation
}
impl CountPerCell {
    ///
    /// Create a new counter given cell->int mapping
    ///
    pub fn new(known_cells: Arc<CellIntMapping>) -> CountPerCell {
        CountPerCell {
            known_cells: known_cells,
            counter_known_cell: BTreeMap::new(),
            counter_other_cell: BTreeMap::new(),
        }
    }

    ///
    /// Add count for a cell
    ///
    pub fn insert(&mut self, cellid: &Vec<u8>, cnt: u32) {
        if let Some(i) = self.known_cells.map_cell_int.get(cellid) {
            self.counter_known_cell.insert(*i as u32, cnt);
        } else {
            self.counter_other_cell.insert(cellid.clone(), cnt);
        }
    }

    ///
    /// Propagage unknown cell identities into cell->int map
    ///
    fn add_unknown_ids(&mut self, new_cellintmapping: &mut CellIntMapping) {
        //For all unknown cells, update their identity
        for (cellid, cnt) in &self.counter_other_cell {
            if let Some(i) = new_cellintmapping.map_cell_int.get(cellid) {
                //This cell received an ID from another process already, so it can just be reused
                self.counter_known_cell.insert(*i as u32, *cnt);
            } else {
                //Generate a new ID
                let i = new_cellintmapping.list_cell.len();

                //Add ID to mapping
                new_cellintmapping.map_cell_int.insert(cellid.clone(), i);
                new_cellintmapping.list_cell.push(cellid.clone());

                //Now insert cell in known list
                self.counter_known_cell.insert(i as u32, *cnt);
            }
        }

        //Clear up memory
        self.counter_other_cell.clear();
    }
}

#[derive(Clone)]
pub struct CellIntMapping {
    pub map_cell_int: HashMap<Vec<u8>, usize>,
    pub list_cell: Vec<Vec<u8>>,
}
impl CellIntMapping {
    fn new() -> CellIntMapping {
        CellIntMapping {
            map_cell_int: HashMap::new(),
            list_cell: Vec::new(),
        }
    }
}

struct CounterResult {
    processed_reads: u64,
}

struct CurrentCounterState {
    finished_genes: Vec<(
        GeneMeta,
        Vec<(u32, u32)>, // stored list of (cellid, count)
                         //            BTreeMap<u32, u32>,   //Option: store a list (cell, cnt), and presort until later
    )>,
    processed_reads: u64,
    processed_features: u64,
    num_features: usize,
    current_cellintmapping: Arc<CellIntMapping>,
}

///
/// Feature counter. A single thread reads the file while deduplication is performed on separate threads
///
pub struct CountFeature {}
impl CountFeature {
    ///
    /// Initialize a new feature counter
    ///
    pub fn run(
        path_in: PathBuf,
        path_gff: PathBuf,
        path_out: PathBuf,
        gff_settings: GFFparseSettings,
        num_threads: usize,
        count_mode: FeatureCountMode,
        path_cells: Option<&PathBuf>,
    ) -> anyhow::Result<()> {
        //Check that the input file is present to give a nicer error message before threads start
        if !path_in.exists() {
            anyhow::bail!(format!("Input BAM does not exist: {:?}", path_in));
        }
        let mut path_bam_index = path_in.to_string_lossy().to_string();
        path_bam_index.push_str(".bai");
        let path_bam_index = PathBuf::from(path_bam_index);
        if !path_bam_index.exists() {
            anyhow::bail!(format!("Input BAI does not exist: {:?}", path_bam_index));
        }

        //Parse GFF-like file
        info!("Reading feature file");
        let gff = FeatureCollection::read_file(&path_gff, &gff_settings)?;
        anyhow::ensure!(
            !gff.list_feature.is_empty(),
            "No requested features with the requested ID attribute were found"
        );
        info!(
            ?count_mode,
            "Feature counting is unstranded; overlapping features each receive the full count"
        );
        let mut cell_mapping = CellIntMapping::new();
        if let Some(path) = path_cells {
            for line in BufReader::new(std::fs::File::open(path)?).lines() {
                let cell = line?.into_bytes();
                anyhow::ensure!(
                    !cell.is_empty() && !cell.iter().any(u8::is_ascii_whitespace),
                    "Invalid cell ID in --cells file"
                );
                let index = cell_mapping.list_cell.len();
                anyhow::ensure!(
                    !cell_mapping.map_cell_int.contains_key(&cell),
                    "Duplicate cell ID in --cells file"
                );
                cell_mapping.map_cell_int.insert(cell.clone(), index);
                cell_mapping.list_cell.push(cell);
            }
        }

        //Common data for threads
        let current_state = CurrentCounterState {
            finished_genes: Vec::new(),
            processed_reads: 0,
            processed_features: 0,
            num_features: gff.list_feature.len(),
            current_cellintmapping: Arc::new(cell_mapping),
        };
        let current_state = Arc::new(Mutex::new(current_state));

        //Prepare thread pool
        let thread_pool_work = threadpool::ThreadPool::new(num_threads);
        let (tx, rx) = crossbeam::channel::bounded(num_threads * 2);

        //Prepare to process BAM in parallel
        for _tidx in 0..num_threads {
            let rx = rx.clone();
            let current_state = Arc::clone(&current_state);
            let path_in = path_in.clone();

            //println!("Starting deduper thread {}", tidx);

            thread_pool_work.execute(move || {
                //Open file for reading in this thread. This can fail if file is not there; or index not present. ideally check earlier!
                let mut bam = noodles::bam::io::indexed_reader::Builder::default()
                    .build_from_path(path_in)
                    .unwrap();
                let header = bam.read_header().unwrap();

                while let Ok(Some(meta)) = rx.recv() {
                    //Get a suitable counter
                    let current_cellintmapping = {
                        let state = current_state.lock().unwrap();
                        Arc::clone(&state.current_cellintmapping)
                    };
                    let mut cell_counter = CountPerCell::new(current_cellintmapping);

                    //Read BAM file and deduplicate
                    let cnt = Self::process_bam_one_feature(
                        &mut bam,
                        &header,
                        &meta,
                        &mut cell_counter,
                        count_mode,
                    )
                    .expect("Failed to count featuee in BAM");

                    //Put count data into matrix. To do this, we need access to the common state
                    //of the process. The operations below should thus be as fast as possible
                    let mut state = current_state.lock().unwrap();

                    if !cell_counter.counter_other_cell.is_empty() {
                        //Need to extend common list of cells with new IDs
                        let mut new_cellintmapping =
                            CellIntMapping::clone(&state.current_cellintmapping);
                        cell_counter.add_unknown_ids(&mut new_cellintmapping);

                        //Ensure other threads use the updated cellIDs
                        state.current_cellintmapping = Arc::new(new_cellintmapping);
                    }

                    //now store counts as-is
                    //let known_counter = cell_counter.counter_known_cell;

                    //Compress the data.
                    //Assume that this is rather fast. Otherwise could actually move out of the mutex lock for this operation, but
                    //we will soon need it again
                    let arr_counter: Vec<(u32, u32)> = cell_counter
                        .counter_known_cell
                        .iter()
                        .map(|(x, y)| (*x, *y))
                        .collect();

                    state.finished_genes.push((meta, arr_counter));
                    state.processed_reads += cnt.processed_reads;
                    state.processed_features += 1;

                    //Don't print too frequently as this need to lock screen I/O. Should possibly do this one main thread only
                    if state.processed_features % 1000 == 0 {
                        info!(
                            "Processed #features: {} / {}\t#reads: {}",
                            state.processed_features, state.num_features, state.processed_reads
                        );
                    }
                }
                //println!("Ending thread {}", tidx);
            });
        }

        //Ask for each feature to be processed
        for f in &gff.list_feature {
            tx.send(Some(f.clone())).unwrap();
        }

        // Send termination signals to workers, then wait for them to complete
        info!("Shutting down counters");
        for _ in 0..num_threads {
            let _ = tx.send(None);
        }
        thread_pool_work.join();

        info!("Writing count matrix");
        //        let current_state = current_state.lock().unwrap();
        Self::write_matrix(&current_state, &gff, &path_out)?;

        Ok(())
    }

    ///
    /// Extract counts for one single feature
    ///
    fn process_bam_one_feature(
        bam: &mut noodles::bam::io::IndexedReader<noodles::bgzf::io::Reader<std::fs::File>>,
        header: &noodles::sam::Header,
        meta: &GeneMeta,
        map_cell_count: &mut CountPerCell,
        count_mode: FeatureCountMode,
    ) -> anyhow::Result<CounterResult> {
        let mut counters: HashMap<Cellid, CellCounter> = HashMap::new();
        let mut read_counts: HashMap<Cellid, u32> = HashMap::new();

        let start = Position::try_from(meta.gene_start as usize + 1)?;
        let end = Position::try_from(meta.gene_end as usize)?;
        let region = Region::new(meta.gene_chr.clone(), start..=end);

        let mut num_reads: u64 = 0;

        //Transfer all records
        for result in bam.query(header, &region)? {
            let record = BamRecord::try_from_alignment_record(header, &result?)?;

            //Only keep mapping reads
            let flags = record.flags();
            if count_mode.includes(flags) {
                //Figure out the cell barcode. In one format, this is before the first :
                //TODO support read name as a TAG
                let read_name: &[u8] = record.name().expect("missing read name").as_ref();
                let mut splitter = read_name.split(|b| *b == b':');
                let cell_id = splitter
                    .next()
                    .expect("Could not parse cellID from read name");
                if count_mode == FeatureCountMode::Reads {
                    *read_counts.entry(cell_id.into()).or_default() += 1;
                    num_reads += 1;
                    continue;
                }
                let umi = splitter.next().expect("Could not parse UMI from read name");

                let _strand = match flags.is_reverse_complemented() {
                    false => Strand::Forward,
                    true => Strand::Reverse,
                };

                //This gene overlaps, so add to its read count
                let counter = counters.entry(cell_id.into()).or_insert(CellCounter::new());

                //counter.umis.push(umi.into());
                counter.push(umi);

                //Keep track of where we are
                num_reads += 1;
            }
        }

        if num_reads > 20000000 {
            let chrom = String::from_utf8_lossy(meta.gene_chr.as_slice());
            let gene_id = String::from_utf8_lossy(meta.gene_id.as_slice());
            info!(
                "Very common feature with {} reads: {}    {}:{}-{}",
                num_reads, gene_id, chrom, meta.gene_start, meta.gene_end
            );
        }

        for (cellid, count) in read_counts {
            map_cell_count.insert(&cellid, count);
        }

        //Convert UMI to cell counts
        for (cellid, counter) in counters.iter() {
            //Perform UMI deduplication and counting
            let mut prep_data = UMIcounter::prepare_from_map(&counter.umis);
            let cnt = UMIcounter::directional_algorithm(&mut prep_data, 1);

            map_cell_count.insert(cellid, cnt);
        }

        Ok(CounterResult {
            processed_reads: num_reads,
        })
    }

    /// Write count matrix to disk
    fn write_matrix(
        state: &Arc<Mutex<CurrentCounterState>>,
        gff: &FeatureCollection,
        path_out: &PathBuf,
    ) -> anyhow::Result<()> {
        let mut state = state.lock().unwrap();

        //Operate on the finished counts from all threads
        //Sort by genes such that count table from shards always match up
        {
            //Keep mutable borrow here
            info!("- Sorting genes");
            let finished_genes = &mut state.finished_genes;
            finished_genes.sort_by(|(a, _), (b, _)| a.gene_id.cmp(&b.gene_id));
        }
        let finished_genes = &state.finished_genes;

        //Proceed to fill in matrix in triplet format.
        //matrix is indexed as [gene,cell]
        info!("- Generate triplets");

        let num_features = gff.list_feature.len();
        let num_cells = state.current_cellintmapping.list_cell.len();

        let mut trimat = TriMat::new((num_cells, num_features));
        for (gene_id, (_meta, map)) in finished_genes.iter().enumerate() {
            for (cell_id, cnt) in map {
                trimat.add_triplet(*cell_id as usize, gene_id, *cnt); // is u32 too small? maybe not for kraken etc
            }
        }

        info!("- To CSR format");
        // This matrix type does not allow computations, and must to
        // converted to a compatible sparse type, using for example
        let compressed_mat: CsMat<u32> = trimat.to_csr();

        info!("- Store as anndata");

        let path_tmp = atomic_temp_path(path_out);
        let mut file = SparseMatrixAnnDataWriter::create_anndata(&path_tmp)?;

        let list_cell_names =
            SparseMatrixAnnDataWriter::list_string_to_h5(&state.current_cellintmapping.list_cell);

        let list_feature_names: Vec<Vec<u8>> = finished_genes
            .into_iter()
            .map(|(x, _)| x.gene_id.clone())
            .collect();
        let list_feature_names = SparseMatrixAnnDataWriter::list_string_to_h5(&list_feature_names);

        file.store_feature_names(&list_feature_names)?;

        file.store_cell_names(&list_cell_names, None)?;

        let n_rows = num_cells as u32;
        let n_cols = num_features as u32;

        let max_count = compressed_mat.data().iter().max();
        let can_convert_u16 = if let Some(max_count) = max_count {
            *max_count <= u16::MAX as u32
        } else {
            false
        };

        if can_convert_u16 {
            let compressed_mat: CsMat<u16> =
                SparseMatrixAnnDataWriter::cast_csr_mat(&compressed_mat);
            file.store_sparse_count_matrix(&compressed_mat, n_rows, n_cols)?;
        } else {
            file.store_sparse_count_matrix(&compressed_mat, n_rows, n_cols)?;
        }

        file.close()?;
        publish_atomic_output(path_tmp, path_out)?;

        anyhow::Ok(())
    }
}

///
/// Counter of UMIs for a cell, prior to deduplication
///
/// Comparison of keeping list of UMIs vs keeping hashmap.
///
/// Just looking at MT reads (time, memory)
/// 151s (list),   9,345,486,848
/// 154s (hashmap) 3,574,112,256
///
/// It is the same speed but hashmaps only uses 30% of RAM
///
pub struct CellCounter {
    pub umis: HashMap<u32, u32>, //umi -> count
}
impl CellCounter {
    fn new() -> CellCounter {
        CellCounter {
            umis: HashMap::new(),
        }
    }

    ///
    /// Note: this implementation assumes 8 byte UMIs!! pad if needed. could do unsafe reading outside memory and bitwise & to make this fast
    ///
    pub fn push(&mut self, umi: &[u8]) {
        let encoded_umi = unsafe { crate::umi::KMER2bit::encode_u32(umi) };

        let cur_value = self.umis.entry(encoded_umi).or_insert(0); //get(k)
        *cur_value += 1;
    }
}

pub fn print_mem_usage() {
    if let Some(usage) = memory_stats::memory_stats() {
        //    println!("Current physical memory usage: {}", usage.physical_mem);
        info!(
            "...........Current virtual memory usage: {}",
            usage.virtual_mem
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use noodles::sam::alignment::record::Flags;

    #[test]
    fn reads_count_only_primary_mapped_alignments() {
        let mode = FeatureCountMode::Reads;
        assert!(mode.includes(Flags::empty()));
        assert!(mode.includes(Flags::REVERSE_COMPLEMENTED));
        assert!(mode.includes(Flags::SEGMENTED | Flags::LAST_SEGMENT));
        assert!(!mode.includes(Flags::UNMAPPED));
        assert!(!mode.includes(Flags::SECONDARY));
        assert!(!mode.includes(Flags::SUPPLEMENTARY));
    }

    #[test]
    fn default_umi_mode_keeps_legacy_flag_selection() {
        assert!(FeatureCountMode::Umi.includes(Flags::SECONDARY));
        assert!(FeatureCountMode::Umi.includes(Flags::SUPPLEMENTARY));
        assert!(!FeatureCountMode::Umi.includes(Flags::UNMAPPED));
    }
}
