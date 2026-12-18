<p align="center">
<img src="./assets/img/Bascet.png" alt="Bascet logo" style="height: 50%; width: 50%;"/>
</p>

# Bascet (Bacterial Single CEll Toolkit)

Bascet is a complete solution for single-cell analysis, with focus on microbial analysis.
It is however design to also do RNA-seq, ATAC-seq (you-name-it), agnostic from the instrument used.
It has also been designed to analyze large numbers of bulk samples in a manner analogous to single-cell analysis
(i.e. with a focus on clustering and data-driven analysis).

Bascet is an advanced command-line tool aimed primarily to be used through the Zorn R library, which offers multi-node compute capability and ease of use.

Most users will prefer to interface Bascet indirectly, using Zorn. For more information, follow this link: https://henriksson-lab.github.io/zorn/

## PETRI-seq / Yanai bacterial RNA-seq

The PETRI-seq chemistry supports the Yanai/Pountain Nature 2024 study,
doi:10.1038/s41586-023-06974-w (GEO GSE217715, BioProject PRJNA900215).
Download both raw mates, retaining R1's barcode sequence. Debarcode expects
BGZF FASTQs; ENA files compressed with ordinary gzip must first be
losslessly recompressed to separate files:

    gzip -cd raw_1.fastq.gz | bgzip -@ 6 -c > library_1.fastq.gz
    gzip -cd raw_2.fastq.gz | bgzip -@ 6 -c > library_2.fastq.gz

Then run:

    bascet debarcode -1 library_1.fastq.gz -2 library_2.fastq.gz \
      -o library.tirp.gz --library unique_library_name -@ 6 -m "1 GiB" petriseq

The chemistry aliases petri-seq and yanai are also accepted. By default,
each barcode permits one uniquely correctable substitution; use
petriseq --max-barcode-mismatches 0 for exact matching only.

R1 layout (zero-based, half-open):

| Region | Range |
|---|---|
| UMI | 0–7 |
| Round 3 barcode | 7–14 |
| Round 3 linker | 14–29 |
| Round 2 barcode | 29–36 |
| Round 2 linker | 36–50 |
| Round 1 barcode | 50–57 |

Cell IDs are BC1_BC2_BC3 well labels, with the library prefix added by
debarcode. Use a different --library for each independent barcoding
library; sequencing lanes of the same library should share the prefix.
IDs sort lexicographically, including well names such as a10 and a2.

The technical R1 is removed completely, including any cycles beyond the
barcode cassette. The original R2 transcript sequence, orientation, and
qualities are preserved in TIRP's R2/Q2 fields; R1/Q1 are empty. The original
7-base UMI is retained, including N calls. No fragmentation, UMI deduplication,
expression threshold, or cell calling is performed. All valid barcode
combinations are retained, including low-count combinations.

Barcode matching uses the embedded round-specific whitelist. Ambiguous
matches are rejected. Linkers permit up to two substitutions each; shifted
layouts and indels are not corrected. Short reads, missing R2, and mismatched
sequence/quality lengths are rejected. Preparation checks the sampled mate
layout and reports an error if no PETRI-seq barcode is found.

The deposited SRR22254357 validation sample has 58-cycle R1 and 26-cycle R2.
The GEO RAW.tar archive contains processed count tables, not raw FASTQ;
obtain the paired raw reads from SRA/ENA for the BioProject above.


For the 26-base transcript reads in GSE217715, use `bascet align --aligner BWAMEM2 --bwamem2-min-score 20` (plus the required input/output/reference arguments). The stock/default score threshold is 30 and rejects even perfect 26-base matches. Other alignment workflows keep their existing default.

## MiniBWA alignment

The optional `minibwa-rs-align` feature runs MiniBWA in process on paired or
single-end TIRP reads. It writes the unsorted BAM and streams the same encoded
records to the coordinate sorter and BAI indexer. Bascet adds `CB` and `UB`
tags from the TIRP cell ID and UMI.

The batch API is under development. Until the dependency pin includes it,
build against the MiniBWA checkout that provides `try_mb_map_batches_write`.
The release workflow omits this feature until that pin is updated. Set
`minibwa_checkout` to an absolute path, then run from the Bascet checkout.

```sh
cargo --config "patch.\"https://github.com/henriksson-lab/minibwa-rs\".minibwa-rs.path=\"$minibwa_checkout\"" \
  build --release -p bascet-cli --features minibwa-rs-align --bin bascet

target/release/bascet exttool minibwa index reference.fa ref
target/release/bascet align --aligner minibwa --in reads.tirp.gz --genome ref \
  --unsorted reads.bam --sorted reads.sorted.bam --temp tmp -@ 8 -m 8GiB
```

Pass the index prefix without the `.l2b` or `.mbw` extension. The default
preset is `adap`. Use `--minibwa-preset sr` or `--minibwa-preset lr` to select
the fixed short-read or long-read preset.
