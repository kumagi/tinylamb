# Single-Node 12-Suite Benchmark: TinyLamb vs DuckDB 2.0.0 vs Lakeserve 0.2.0

This directory contains the exact runner scripts, summary JSONs, per-query SF=100 timings, and plots used to compare **TinyLamb**, **DuckDB 2.0.0**, and **Contrast Lakeserve 0.2.0** on a single local machine across 12 analytical / BI suites (8 scalable suites from `SF=0.1` to `SF=100` plus 4 fixed Cloud/BI suites). The Lakeserve `lakeserve.toml` settings shown below are generated dynamically per suite by `run_lakeserve_12suites.py` inside its temporary `data_dir` rather than checked in as a standalone file.

> **Scope note:** This is strictly a **single-node** benchmark on a 30 GiB RAM local workstation. It does not measure multi-node MPP scale-out or cloud object-storage caching, which are core design goals of Lakeserve.

---

## Hardware & Environment

- **Host**: `evo-x2` — AMD Ryzen AI MAX+ 395 (16 cores / 32 threads), 30 GiB physical RAM, local NVMe SSD
- **OS / Kernel**: Ubuntu 26.04.1 LTS, Linux 7.0.0-43-generic, `TZ=UTC`
- **Two tested configurations**:
  1. **8T / 24 GiB**: pinned to CPUs `0..7` (`os.sched_setaffinity`), 24 GiB (`25,769,803,776` B) memory limit
  2. **32T / 24 GiB**: all 32 logical threads (`os.sched_setaffinity(0, range(32))`), 24 GiB (`25,769,803,776` B) memory limit
- **Measurement protocol**: 1 warmup run + 3 measured runs per query; suite totals are sums of per-query medians. Engines are run sequentially with zero concurrent CPU/memory contention.

## Engine Versions & Build Settings

| Engine | Version / Commit | Build / Interface | Storage Format |
|---|---|---|---|
| **TinyLamb** | `master` (2026-12-04) | `Release` (`-O3`, LTO, `mimalloc`, `clang 21.1.8`) — native `--serve` for TPC-H/TPC-DS/ClickBench; PostgreSQL v3 (`tinylamb_server`) for Analytics 5 & Cloud/BI 4 | TLCS compact directory (`--load-compact`) |
| **DuckDB** | `2.0.0` | Official Python wheel (`duckdb==2.0.0`), `SET threads=N; SET memory_limit='24GB'` | Single-file `.duckdb` |
| **Lakeserve** | `0.2.0` (`contrastdata/lakeserve` @ `598b4aa6f64d7a0a35b08901b87c02390057b1a3`) | `cargo build --release -p lakeserve` (`rustc 1.99.0`), local coordinator (`lakeserve start`), queried via HTTP `POST /v1/query` with persistent session ID | Local Iceberg warehouse (`CREATE TABLE t AS SELECT * FROM 't.parquet'`, unpartitioned) |

### Lakeserve Configuration (generated as `lakeserve.toml` by `run_lakeserve_12suites.py`)

No standalone `lakeserve.toml` file is checked into this directory; `run_lakeserve_12suites.py` writes the following TOML into each suite's temporary `data_dir` and removes that directory after the suite finishes:

```toml
[execution]
default_parallelism = 32   # 8 for the 8T run

[memory]
limit = 25769803776        # 24 GiB
reuse_fraction = 0

[session.lakeserve.reuse]
enabled = false
```

### Important Caveats Observed in Logs

1. **Per-query memory cap in Lakeserve's memory governor**:
   Even with `memory.limit = 25769803776` (24 GiB), Lakeserve's startup log reported:
   ```
   memory: 12096 MiB for queries (3628 MiB per query) and 192 MiB of room for decoded metadata ...
   memory governor: budget 12288 MiB, hard limit 21504 MiB
   ```
   Because DuckDB and TinyLamb can allocate up to ~24 GiB for a single query while Lakeserve capped a single query to `3,628 MiB` (~3.5 GiB), heavy SF=100 queries (especially **TPC-DS SF=100 at 32T**, where Lakeserve slowed from `176.2s` at 8T to `234.7s` at 32T) likely experienced significant spilling under this default governor split.
2. **Result reuse disabled (`lakeserve.reuse.enabled = false`)**:
   We disabled reuse so repeats 1..3 would execute rather than return cached query results. Note that `enabled = false` may also disable intra-query `join_builds` reuse.
3. **HTTP `/v1/query` overhead on sub-10ms suites**:
   Lakeserve was queried over loopback HTTP JSON (`/v1/query`), which adds noticeable per-query overhead on the 4 small Cloud/BI suites (`CostBench`, `PBench`, `Iceberg SQL`, `Public BI`) compared to in-process DuckDB.
4. **SQL dialect adaptations** (in `run_lakeserve_12suites.py`):
   - TPC-DS: double-quoted column aliases (`"..."`) converted to backticks (`` `...` ``) for Spark SQL syntax (99/99 pass).
   - ClickBench: `BYTE_LENGTH(` → `OCTET_LENGTH(` and `TIMESTAMP_TRUNC(x, MINUTE)` → `DATE_TRUNC('MINUTE', x)` (43/43 pass).
5. **Two edge cases encountered on Lakeserve `0.2.0`**:
   - **TPC-DS SF=0.3 `q64`**: server process crashed (`Remote end closed connection`) reproducibly at 32T (passed 99/99 at SF=0.1, 1, 3, 10, 30, 100).
   - **H2O `H5`** (high-cardinality `GROUP BY`): took `99.3s` at SF=30 (8T) / `14.2s` at SF=30 (32T) and timed out (`>180s`) at SF=100 on both 8T and 32T.

---

## Results Summary (32T / 24 GiB)

![32T Speed Comparison](evo_x2_12suites_tl_dd_ls_32t_speed.png)

![32T On-Disk Size Comparison](evo_x2_12suites_tl_dd_ls_32t_size.png)

### Scalable 8 Suites @ SF=100 (32T / 24 GiB)

| Suite | TinyLamb (s) | DuckDB 2.0.0 (s) | Lakeserve 0.2.0 (s) | TinyLamb Size | DuckDB Size | Lakeserve Iceberg Size |
|---|---:|---:|---:|---:|---:|---:|
| **TPC-H (22Q)** | **20.747** | 21.015 | 21.678 | 26.44 GiB | 53.04 GiB | **25.24 GiB** |
| **TPC-DS (99Q)** | 41.520 | **40.178** | 234.692 | 34.67 GiB | 43.52 GiB | **28.14 GiB** |
| **ClickBench (43Q)** | **6.991** | 7.682 | 15.671 | 12.45 GiB | 18.05 GiB | **10.01 GiB** |
| **JOB / IMDb (5Q)** | **0.274** | 0.369 | 1.578 | **389.3 MiB** | 433.0 MiB | 561.9 MiB |
| **STATS-CEB (5Q)** | **0.700** | 2.491 | 15.893 | **159.5 MiB** | 185.8 MiB | 222.1 MiB |
| **H2O GroupBy (6Q)** | **0.137** | 0.139 | `H5 >180s` (5/6) | 313.5 MiB | 549.8 MiB | **300.1 MiB** |
| **LDBC-SNB (5Q)** | **2.493** | 10.062 | 4.807 | **121.6 MiB** | 133.5 MiB | 190.2 MiB |
| **BigBench (5Q)** | 1.223 | **1.202** | 2.344 | 423.7 MiB | 464.3 MiB | **359.0 MiB** |

### Fixed 4 Cloud/BI Suites (32T / 24 GiB)

| Suite | TinyLamb | DuckDB 2.0.0 | Lakeserve 0.2.0 | TinyLamb Size | DuckDB Size | Lakeserve Size |
|---|---:|---:|---:|---:|---:|---:|
| **CostBench (Mixed)** | **4.52 ms** | 9.32 ms | 63.19 ms | **19.5 KiB** | 780.0 KiB | 677.5 KiB |
| **Snowflake BI (PBench 4Q)** | **4.84 ms** | 32.44 ms | 171.89 ms | **8.2 KiB** | 780.0 KiB | 19.2 KiB |
| **Iceberg SQL (v2 Del 4Q)** | **4.12 ms** | 6.25 ms | 23.23 ms | **44.9 KiB** | 1,292.0 KiB | 94.5 KiB |
| **Public BI (MLB_11 6Q)** | **2.59 ms** | 10.58 ms | 24.58 ms | 1,168.3 KiB | 1,804.0 KiB | **873.1 KiB** |

*(8T / 24 GiB plots and full SF=0.1..100 raw JSONs are also included in this directory: `evo_x2_12suites_tl_dd_ls_{speed,size}.png` and `summary_12suites_tl_dd_ls_{8t,32t}.json`.)*

---

## Files in This Directory

- `run_lakeserve_12suites.py` — Lakeserve benchmark runner (supports `--threads 8|32`, `--sfs`, `--suites`, `--out-dir`, `--smoke`)
- `run_tl_dd_32t.py` — TinyLamb + DuckDB 32T benchmark runner
- `plot_tl_dd_ls_32t.py` / `plot_tl_dd_ls.py` — Plot generators for 32T and 8T runs
- `summary_12suites_tl_dd_ls_32t.json` / `summary_12suites_tl_dd_ls_8t.json` — Aggregated speed & on-disk size across all 12 suites and all SFs
- `per_query_sf100_32t.json` — Checked-in snapshot of per-query SF=100 median latencies (ms) for TinyLamb, DuckDB, and Lakeserve at 32T across TPC-H, TPC-DS, ClickBench, and Analytics 5 (assembled offline from the per-suite `results_32t` JSONs; the reproduction scripts below emit the per-suite JSONs and `summary_12suites_tl_dd_ls_32t.json`, not this combined file)
- `evo_x2_12suites_tl_dd_ls_32t_{speed,size}.png` & `evo_x2_12suites_tl_dd_ls_{speed,size}.png` — Rendered plots

## Reproducing

The Analytics 5 and Cloud/BI 4 generators and queries live in `benchmark/comparison/analytics_bench.py` and `benchmark/comparison/cloud_bi_bench.py`. TPC-H, TPC-DS, and ClickBench datasets are loaded from DuckDB reference databases (`reference.duckdb`) exported to Parquet and ingested into Lakeserve via `CREATE TABLE ... AS SELECT * FROM '<file>.parquet'`.

```bash
# Override default paths via environment variables if running outside evo-x2:
export BENCH_BASE=/path/to/benchmark-datasets
export LAKESERVE_BENCH_ROOT=/path/to/lakeserve-bench
export LAKESERVE_BIN=/path/to/lakeserve/target/release/lakeserve
# Optional overrides for TinyLamb binaries & comparison harness (defaults:
# COMPARISON_DIR=benchmark/comparison, TINYLAMB_* under $BENCH_BASE/bin/v4):
export COMPARISON_DIR="$(pwd)/benchmark/comparison"
export TINYLAMB_SERVER=/path/to/build/tinylamb_server
export TINYLAMB_TPCDS_COMPARE=/path/to/build/tinylamb_tpcds_compare
export TINYLAMB_GOOGLESQL_BIN=/path/to/execute_query
# Optional TinyLamb+DuckDB size baseline JSON for plotters (falls back to the
# committed summary_12suites_tl_dd_ls_{32t,8t}.json when $BENCH_BASE/sf_scaling_12/summary_12suites_sf_v4.json is absent):
# export V4_SUMMARY_JSON=/path/to/summary_12suites_sf_v4.json

# Smoke test (SF=0.1 + Cloud/BI)
python3 benchmark/comparison/reports/lakeserve/run_lakeserve_12suites.py --smoke

# Full 32T / 24 GiB sweep
export TINYLAMB_BENCH_QUERY_DRIVER=native  # reproduce the published HTTP and embedded timings
python3 benchmark/comparison/reports/lakeserve/run_lakeserve_12suites.py \
  --threads 32 --out-dir "$LAKESERVE_BENCH_ROOT/results_32t/lakeserve"
python3 benchmark/comparison/reports/lakeserve/run_tl_dd_32t.py
python3 benchmark/comparison/reports/lakeserve/plot_tl_dd_ls_32t.py
```

For a new Arrow-based run, install the [comparison ADBC dependencies](../../README.md#分析クエリの-adbc-計測)
and set `TINYLAMB_BENCH_QUERY_DRIVER=adbc`. Point `LAKESERVE_BIN` at Lakeserve
0.2.1 or later. The runner uses the PostgreSQL endpoint for measured reads
and HTTP for fixture creation. Pass a fresh `--out-dir` to each runner.

To measure all four engines, including ClickHouse, use the
[12-suite ADBC runner](../../README.md#12スイート4-db-の-adbc-一括計測).
