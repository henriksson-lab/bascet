# Mapping and host-read filtering

## `filterbam` mapped/unmapped classification

As of the current implementation in `crates/bascet-cli/src/command/filterbam.rs`, a BAM record is considered **mapped** when both conditions hold:

- The record's unmapped flag (`0x4`) is clear.
- Its CIGAR `M` operations cover at least `--min-matching-percent` percent of the read length (default: **90%**).

The default `--min-matching` is **0**, which disables the absolute matching-base cutoff. The filter counts only CIGAR `M` operations for these thresholds; it does not check mapping quality or sequence identity. A record with the unmapped flag set, or with less than 90% `M` coverage under the defaults, is classified as **unmapped** by this filter even if the BAM aligner assigned a position.

`filterbam --keep unmapped` retains records classified as unmapped. For adjacent R1/R2 records with the same read name, if **either** mate matches the requested class, Bascet writes **both** mates. Thus, host filtering can retain a mapped mate together with an unmapped or weakly aligned mate. Records that are not recognized as adjacent mates are filtered individually.

Zorn's `BascetFilterAlignment(..., keepMapped=FALSE)` calls `filterbam --keep unmapped`. Its `minMatching` and `minMatchingPercent` arguments pass through to `--min-matching` and `--min-matching-percent`; leaving them `NULL` uses the Bascet defaults above. The output is BAM. For TIRP output, the documented workflow follows this with `BascetMapTransform(..., outFormat="tirp.gz")`.

If the host-removal rule needs to change, review `is_record_aligned`, `should_keep_record`, and the adjacent-mate handling in `crates/bascet-cli/src/command/filterbam.rs`, along with the corresponding defaults and documentation in `R/refgenome.R` in Zorn.
