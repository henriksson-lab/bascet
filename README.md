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


## li2026 / CAP-seq long-read single-microbe genomics

The li2026 chemistry supports CAP-seq, Li et al. Nature Methods 2026,
doi:10.1038/s41592-026-03360-y (NGDC BioProject PRJCA047574): Nanopore
reads of hydrogel-capsule-amplified single microbial genomes. Input is
single-end. GSA FASTQs are ordinary gzip and must first be recompressed
to BGZF:

    gzip -cd CRR2207647.fastq.gz | bgzip -@ 6 -c > library.fastq.gz

    bascet debarcode -1 library.fastq.gz -o library.tirp.gz \
      --library unique_library_name -@ 6 -m "4 GiB" li2026

Read layout, cassette end read from the outer end inwards:

| Region | Sequence |
|---|---|
| Bulk PCR handle | CTACACGACGCTCTTCCGATCT |
| Barcode 1 / linker | 7 bp (pool A) / ACAG |
| Barcode 2 / linker | 7 bp (pool B) / GTCA |
| Barcode 3 | 7 bp (pool C) |
| N7 handle + Tn5 mosaic end | GTCTCGTGGGCTCGG AGATGTGTATAAGAGACAG |
| Insert | genomic DNA |
| Far end (reverse complement) | P5, 8 bp i5, TCGTCGGCAGCGTC, mosaic end |

The cassette can sit at either end of the read, 0–150 bp in. Cell IDs are
A01..A96_B01..B96_C01..C96 in the order of the authors' whitelist
(github.com/Liulab2023/CAP-seq, barcode_seq.xlsx). The output R1 is the
insert in its original orientation, with the cassette and far-end adapter
removed. Inserts are truncated at an internal mosaic end (chimera).
Reads with different barcodes at the two ends, or less than 50 bp of
insert, are discarded.

Indels are common in Nanopore barcodes, so positions are not fixed. The
whole cassette is aligned to each read end, with barcode positions as
wildcards. Each block is then resolved by aligning every whitelist entry,
with 3 bp of adapter on each side, to the read around the aligned span.
The best entry must be within `--max-block-dist` (default 2) and at least
`--min-block-margin` (default 2) better than the runner-up; otherwise the
read is discarded as ambiguous. The generic machinery is in
`barcode/longread` and can be reused for other long-read chemistries.

Measured on 100,000 reads with decoy barcodes added to each pool (calls
to a decoy are false):

| Run | Debarcoded | Reads assigned a decoy | Note |
|---|---|---|---|
| CRR2207647 (gut) | 51.1% | 0.004% | median read Q18 |
| CRR2205494 (five-pool mock) | 9.8% | 0.34% | median read Q8.7 |

The deposited mock-community runs (CRA031187) are low-quality basecalls:
0.3% of reads reach Q15. The authors analysed sup basecalls filtered at
Q15, so their recovery figures do not apply to these files. Most gut
reads without a cassette have P5 at both ends, i.e. N5–N5 Tn5 fragments
that carry no cell barcode: the bulk PCR reverse primer (P5 + i5 + N5
handle, inferred from the reads; the paper prints only TCGTCGGCAGCGTC)
amplifies them on its own.

li2026 (like atrandi-wgslr) declares itself a long-read chemistry, so
getraw uses small read and work batches, small first-round sort chunks, and
copies kept reads out of the decode arenas. One million gut reads (1.2 GB
of FASTQ, reads up to 193 kb) debarcode in about 30 s with 6 threads at
`-m 1 GiB`, `2 GiB` or `8 GiB`, with identical output. Records larger
than one BBGZ block continue in the next block of the same cell.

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
