# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Bascet (Bacterial Single CEll Toolkit) is a Rust CLI tool for single-cell analysis focused on microbial data. It also handles RNA-seq, ATAC-seq, and bulk sample analysis. Primarily used through the [Zorn R library](https://henriksson-lab.github.io/zorn/) for multi-node compute.

## Build Commands

```bash
cargo +nightly build --profile=release   # Build (requires nightly toolchain)
cargo +nightly test                       # Run tests
cargo +nightly fix --lib -p bascet --allow-dirty  # Auto-fix lint warnings
rustup toolchain install nightly          # Install nightly toolchain (first-time setup)
```

**Nightly is required** — the project uses Rust edition 2024 and nightly features.

Build dependencies: `build-essential`, `git`, `cmake`, `libhdf5-serial-dev`, `libclang-dev`, `libz-dev`.

The `.cargo/config.toml` enables AES target feature (`-C target-feature=+aes`) for gxhash.

## Running Individual Test Targets

The Makefile contains integration test recipes using test data directories (`testdata/`, `test10x/`, `testrna/`, etc.):

```bash
make test_debarcode       # Test barcode detection/parsing
make test_countfeature    # Test feature counting from BAM
make test_kraken          # Test taxonomic classification
make test_minhash_fq      # Test MinHash from FASTQ
make test_shardify        # Test data sharding
make test_transform_tirp_fastq  # Test format conversion
```

Commands follow the pattern: `cargo +nightly run [subcommand] [args]`

## Workspace Architecture

Cargo workspace with 6 crates in `crates/`:

- **bascet-cli** — Main binary. Contains all CLI subcommands, barcode chemistry implementations, file format handlers, k-mer algorithms, and UMI handling. This is where most feature work happens.
- **bascet-core** — Core abstractions: attribute system (sequence/quality/barcode metadata), backing stores, encode/decode traits, streaming, serialization, arena allocators, threading utilities.
- **bascet-io** — I/O implementations: BBGZ (Binary Blocked GZIP) codec, TIRP/FASTQ/BBGZ parsers and serializers.
- **bascet-runtime** — Runtime infrastructure: resource budgeting (threads, memory) and structured logging.
- **bascet-derive** — Proc macros: `#[derive(Composite)]`, `define_attr!`, `define_backing!`, `#[derive(Budget)]`.
- **bascet-variadic** — Proc macro crate for variadic generic utilities.

## Key Design Patterns

**Composite attribute model**: Records are composed of attributes (sequence, quality, barcode, UMI) accessed via traits. Defined through derive macros for zero-cost abstractions. Core types live in `bascet-core/src/attr/`.

**Chemistry trait system** (`bascet-cli/src/barcode/chemistry.rs`): Pluggable barcode detection supporting 10x Genomics, Parse Biosciences, Atrandi (WGS + RNA), PETRIseq, SeqSpec, and custom schemes.

**Multi-threaded pipeline**: Separate reader/processor/writer threads connected via crossbeam channels and lock-free ring buffers (rtrb). Thread pools are configurable per operation phase via the Budget system.

**Custom file formats**: TIRP (tagged record pairs) and BBGZ (block-based GZIP) are project-specific binary formats in `bascet-io/`.

## CLI Subcommands (in `bascet-cli/src/command/`)

Major commands: `debarcode` (barcode parsing, largest command), `transform` (format conversion), `align`, `countfeature`, `kraken`, `mapcell` (per-cell script execution), `shardify`, `countsketch`, `minhash-hist`, `qc`.

## Clippy Lints

Workspace lints warn on `unwrap_used` and `expect_used` — use proper error handling with `anyhow`.

## Container Builds

```bash
docker build -t henriksson-lab/bascet .   # Docker build
```

Singularity definitions are in `singularity/`. The binary installs to `/bin/bascet` inside containers.
