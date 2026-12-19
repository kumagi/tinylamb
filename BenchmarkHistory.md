# Benchmark history

> The verification numbers in each dated section are point-in-time snapshots
> of that revision, not today's baseline. In particular the
> `check_ooc_invariants.py` allowlist count changes as categories are added or
> paid down, so run the script directly before quoting a current number; a
> difference from an older section is expected, not a regression.

## 2026-12-19 — Intermediate IR & Pipeline Polish (Phases 5–9): TPC-H SF=1 Victory over DuckDB 1.5.5

Measured via `benchmark/comparison/tpch.py` on TPC-H SF=1 (native compacted TLCS fixture vs DuckDB 1.5.5, 22/22 exact row-count and value matches, 0 diffs), pinned to idle CPUs 0–7 (`--threads 8`, 2 warmups, 5 repeats) and CPU 0 (`--threads 1`, 1 warmup, 3 repeats), Release LLVM ORC build (`clang++ 21.1.8`, `b339f19d`).

### End-to-End Progression (TPC-H SF=1, 8 threads)

| Revision / Milestone | TinyLamb Total (ms) | DuckDB 1.5.5 Total (ms) | Total Ratio | Geomean | Drop-best-1 | Median | p90 | Wins |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Baseline (`65e52662`, pre-Phase 5.2) | 2,235.46 | 399.20 | 5.600× | 3.007× | — | — | — | 0/22 |
| Phases 5–9 (`b339f19d`) | 345.02 | 361.40 | 0.955× (-16.38 ms) | 1.164× | 1.259× | 1.207× | 2.030× | 4/22 |
| Final (`OOC-2..5` + `HAVING` fusion removal + parallel Grace) | **342.89** | 355.68 | **0.964× (-12.79 ms)** | **1.158×** | **1.250×** | **1.227×** | **1.963×** | **4/22** |

### Scaling (1T → 8T, Final)

| Engine | 1T Total (ms) | 8T Total (ms) | 1T → 8T Speedup |
|---|---:|---:|---:|
| TinyLamb (Final) | **2,138.22** | **342.89** | **6.24×** (7.34× at `b339f19d`) |
| DuckDB 1.5.5 | 1,602.07 | 355.68 | 4.50× |

### Key Canonical Improvements Contributing to the 6.48× Speedup
- **High IR & Optimizer (Phases 5, 9)**: `HighProgram::EliminateRedundantFilters()` forward-dataflow pass; `FilterTransparentChild` through `GroupBy`/`Distinct` with shared-CTE RPT barrier and selectivity guard; inner-join residual predicate lifting to vectorized `FilterOp`; exact-literal plan caching for multi-relation/derived-plan and grouped (`kGroupedSelect`) queries guarded by `PlanBase::DependsOnClusteredOrder()`.
- **Low IR / LLVM & OOC Sinks (Phases 6–8)**: Knuth `TwoSum` lazy `ExactF64Sum` promotion (`kTwoSumF64` / `kAddLazyExactF64`); 1024-bucket range-disjoint parallel finalize + fused `HAVING` + `DirectHavingFilter` in `OocGroupAggSink::CompactState`; parallel vectorized broadcast path in `OocLazyCrossJoinSource`; lock-free bucket-partitioned parallel `BuildTupleJoinIndexFromCollection`; hoisted `RuntimeFilterGroup::FilterBatch` with inlined `ExactSetRuntimeFilter`; Dict8/flat-varchar `IN`/`NOT IN` and `FastSimpleLike` scan filters.
- **Correctness & OOC Verification**: Non-scale CTest 6,429/6,429 passed (4 skipped; excluding 2 `.claude/worktrees` lint wrappers, 0 non-worktree violations across all 6 static lints), 500-iteration `SqlOracleFuzzer` passed, LLVM-OFF `DifferentialTest` (26/26) passed, and OOC-1 (`seed=378`) auto-TLCS crash-recovery fixed (`9642bda8`).

## 2026-12-18 — Exact group states, batch updates and memory grants

The baseline already includes reproducible floating SUM and AVG. Both
binaries use LLVM release builds from the same workspace. The third binary
in the SQL session comparison predates the exact-sum integration.

With hardware counters unavailable, a 1 ms CPU timer sampled instruction
pointers on a single pinned core. Including startup, the ordinary accumulator
accounted for 32.1% of samples on TPC-H Q1 and 18.2% on low-cardinality
grouping. After the change, the runtime helper accounted for 0.7% and
0.1% respectively. Normal additions now execute inside the LLVM kernel,
so the helper percentages exclude that work. Ungrouped scan/filter
aggregation still uses the C++ accumulator (13.2% → 13.1%). On the integer
high-cardinality grouping, the environment lookup fell from 8.8% to 0.1%.
New keys previously ended a batch, triggering repeated kernel setup and
another hash probe. Group IDs now survive growth until a flush or chunk end.

The SQL session lane used `roadmap_bench.py run` and `compare` on CPUs
0–7 with 200k rows, three warmups and 15 repeats, reversing the order of
the three binaries on alternate runs. The table uses the median per query
across four runs. Row counts and digests matched in all runs. Both
comparisons passed all six `bench_gate.py` metrics at 10%. The ratio of
1T to 8T totals improved from 3.21× to 3.47×. Untracked RSS was unavailable.
Concurrent fuzzing makes small timing differences hard to interpret.

| Build | 1T geomean ms | 8T geomean ms | 1T total ms | 8T total ms | 1T peak RSS MiB | 8T peak RSS MiB |
|---|---:|---:|---:|---:|---:|---:|
| Before exact integration | 3.933 | 1.284 | 37.61 | 11.49 | 164.66 | 161.14 |
| Exact baseline | 4.143 | 1.357 | 38.29 | 11.93 | 165.34 | 160.87 |
| Revised | 3.367 | 1.094 | 31.33 | 9.02 | 164.30 | 159.78 |

A separate rotation on CPU 3 excluded preparation and discarded two warmups.
Median Q1 time over eight runs was 184.20 / 258.29 / 183.64 ms in the
same build order. Q6 was 64.71 / 64.76 / 64.66 ms. High-cardinality full
grouping took 9.89 / 10.04 / 6.28 ms over 39 runs. On the 450k-row test
below, the 1T default-budget JIT group calls fell from 20,432 to 440.

The paired suites used one warmup and six alternating samples per query
and binary, excluding preparation. Ratios are revised / exact baseline.
Drop best excludes the largest relative speedup. Spill is the maximum
per execution in bytes. The last results of every pair matched as unordered
rows with numeric tolerances of 1e-7 absolute and 1e-9 relative. Q67 also
matched across four repeats per binary and thread setting.

| Suite | Threads | Sum of medians (ms) | Geomean | Median | p90 | Wins | Drop best | Peak spill |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| TPC-H SF1 | 1 | 2603.1 → 2533.0 | 0.9671 | 0.9983 | 1.0320 | 12/22 | 0.9812 | 1606317 → 1606317 |
| TPC-H SF1 | 8 | 581.2 → 503.1 | 0.9039 | 0.9774 | 1.0091 | 19/22 | 0.9604 | 15703204 → 0 |
| TPC-DS SF0.1 | 1 | 3836.8 → 3811.9 | 0.9544 | 0.9745 | 1.0142 | 78/99 | 0.9564 | 32270205 → 32271795 |
| TPC-DS SF0.1 | 8 | 1717.9 → 1718.5 | 0.9829 | 0.9852 | 1.0228 | 70/99 | 0.9843 | 24915257 → 24923823 |

TPC-H Q1 fell from 250.29 to 178.62 ms at 1T. At 8T, Q15 fell from
77.09 to 19.50 ms. TPC-DS totals at 8T were essentially flat. Individual
regressions included Q28 at 1T (84.80 → 92.53 ms), Q43 at 8T (11.10 →
12.87 ms) and Q91 at 8T (1.76 → 2.13 ms).

Q15 retained 10,000 groups despite a filtered estimate of 1,989. The
unfiltered key statistics and physical state sizes let the graph request
about 11 MiB at 8T, up from 8 MiB under the same ceiling.

A separate 450,000-row test used 20,011 keys and eight aggregate outputs
with six physical updates. Ordered output was byte-identical across both
builds at 1T and 8T with the default, 8 MiB and 4 MiB query budgets. At 8T
the default grant was 64 MiB for both builds. Spill fell from 254,845,968
bytes to zero. Under the two smaller caps both versions still spilled
roughly 648 and 654 MB. A 150,000-row test also matched across stage JIT
settings and forced spill. Forced spill chose one worker even at 8T.

Validation caveat: a 30-minute OOC campaign on an intermediate build
completed 417 sessions with 11 failure signatures, all present in the
earlier campaign. Replays on both the exact baseline and the revised
binary reproduced leaked temporary descriptors (28), TLCS compaction
failure (60), PreCommit failure (126), an integer aggregate mismatch after
abort (205), and a count mismatch after crash recovery (378). These remain
open. Trace minimization was stopped after collection. A separate final
build sweep of seeds 1–24 found no failures.

## 2026-12-18 — Nested schemas, exact sums and grouped ARRAY subqueries

Pre-integration workspace and LLVM release build, CPU affinity 0–7.

The final `roadmap_bench.py run` and `compare` SQL session lane used 200k
rows, four alternating pairs, three warmups and 15 repeats per pair.
Digests matched. The first 1T geomean exceeded the 10% regression gate
(+12.5%). Splitting a signed significand once per addition lowered the
final 1T geomean difference to +9.4% (3.864 → 4.227 ms). At 8T the
difference was +6.2% (0.947 → 1.005 ms). Median per-query totals went
from 36.98 → 39.59 ms at 1T and 8.42 → 8.97 ms at 8T (4.39× → 4.41×
scaling). Peak RSS was 164.76 → 164.49 and 160.32 → 160.56 MiB. Untracked
RSS was unavailable. All six final `bench_gate.py` metrics passed at 10%.

The paired suite below measures the integrated group-state changes before
the final elementwise, signed-zero and nested collection fixes. One warmup
then six samples in alternating order, excluding preparation. Ratios are
after/before. Peak spill is the maximum reported per execution in bytes.

| Suite | Threads | Sum of medians (ms) | Geomean | Median | p90 | Wins | Drop best | Peak spill |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| TPC-H SF1 | 1 | 2442.1 → 2552.7 | 1.0363 | 1.0089 | 1.0514 | 6/22 | 1.0385 | 1606317 → 1606317 |
| TPC-H SF1 | 8 | 554.4 → 629.1 | 1.0866 | 1.0051 | 1.2482 | 9/22 | 1.0982 | 0 → 15038050 |
| TPC-DS SF0.1 | 1 | 4500.3 → 4495.9 | 1.0149 | 1.0034 | 1.1143 | 42/99 | 1.0180 | 28926728 → 32270205 |
| TPC-DS SF0.1 | 8 | 2906.4 → 2980.2 | 1.0097 | .9995 | 1.0884 | 50/99 | 1.0107 | 13822170 → 24120715 |

All last-sample row counts matched. The only multiset discrepancy above
1e-7 absolute or 1e-9 relative tolerance was Q67 at 8T. Four repetitions
per binary at each thread count on the final build confirmed that the 8T
rank changes occurred only in the baseline. The new ranks matched 1T.
Exact accumulation costs CPU and increases the state footprint. Concurrent
fuzzing limits the precision of these timing and spill comparisons.

The SQL feature census yielded 286 successful statements out of 322, with
identical CLI output for the prior 285. The STRUCT setup and read now
succeed. For 3,000 parents and 20,000 children, the sum of lengths and sums
at offsets 0 and 100 matched an independent calculation (594062, 155268,
30455268). EXPLAIN ANALYZE reported four LLVM stages and zero interpreted
stages. Randomized binary64 comparisons against Python math.fsum with a
rational fallback matched for 18,200 cases including partial-state reload.

The 453-session OOC run during integration reported 13 buckets. Replays
on both revisions reproduced the abort/aggregate, compaction, precommit,
and crash-recovery count failures. Seed 135 also terminated with SIGABRT
intermittently on both. The underlying issues and the remaining timeout
and temporary-file findings are unresolved.

## 2026-12-18 — High IR operand binding and publication order

Fresh pre-port workspace vs. integration of selected changes through
`ir/relprogram-core@3e83bb90`, LLVM release builds on CPUs 0–7. Measurements
precede the final fix for an omitted LISTAGG separator. No workload below
uses that spelling. Concurrent verification makes these regression checks
unsuitable for claims of speedup.

- `roadmap_bench.py run` and `compare`, sql_session, 200k rows, four
  alternating pairs, 3 warmups and 15 repeats. Median per-query medians,
  matching digests. Execution totals 37.28 → 37.74 ms (1T), 9.05 → 8.84 ms
  (8T), scaling 4.12× → 4.27×. Peak RSS 164.49 → 164.14 and 160.31 → 160.55
  MiB. The six metrics passed `bench_gate.py` at 10%. Untracked RSS was
  unavailable.
- Paired SQL runs, one warmup and six samples alternating order. Times
  exclude preparation. Ratios are after/before. The last column is maximum
  reported spill bytes per execution.

| Suite | Threads | Sum of medians (ms) | Geomean | Median | p90 | Wins | Drop best | Peak spill |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| TPC-H SF1 | 1 | 2512.5 → 2496.6 | .9960 | .9948 | 1.0158 | 13/22 | .9981 | 1606317 → 1606317 |
| TPC-H SF1 | 8 | 787.7 → 531.5 | .8584 | .9918 | 1.0305 | 13/22 | .9941 | 0 → 0 |
| TPC-DS SF0.1 | 1 | 3789.4 → 3831.4 | 1.0124 | 1.0090 | 1.0375 | 25/99 | 1.0135 | 28926728 → 28926728 |
| TPC-DS SF0.1 | 8 | 1706.3 → 1708.3 | .9598 | 1.0012 | 1.0288 | 48/99 | .9988 | 15985213 → 16900459 |

All last-sample row counts matched. Multisets matched within 1e-7 absolute
or 1e-9 relative tolerance except TPC-DS Q67 at 8T. Four repeats per binary
and thread count reproduced variable ranks on both 8T builds with small
floating SUM differences. Both 1T builds agreed. The discrepancy remains open.

The final CLI also ran the 322 statements from
`ir/relprogram-core@3e83bb90:ir/testdata/sql_feature_probes.sql` in file
order with the setup blocks on separate fresh databases for each binary.
All 274 previously successful statements retained identical CLI output.
Eleven more succeeded, including FILTER, LISTAGG and bare set operations.
Of 285 successes, 284 also reported HighIR and LLVM stages under EXPLAIN
ANALYZE, with zero interpreted stages reported. CTAS ran directly. The
remaining 37 include intentional errors. One additional STRUCT setup
statement failed in both builds. These counts measure execution coverage,
not agreement with a SQL reference engine.

## 2026-12-18 — Plan-independent High IR and native operator state

The comparison uses binaries built from the working tree immediately before
this change and from the final implementation. Both used Clang Release with
LLVM and the same local data. CPU affinity was 0–7. Separate OOC fuzzers ran
on other CPUs. The results measure this refactor within Tinylamb.

The SQL session lane used `roadmap_bench.py run` and `compare`, 200,000 rows,
3 warmups, 15 timed repetitions and 12 alternating pairs after the build and
CTest finished. Each query contributes its median execution time across
pairs. All result counts and digests matched. The 10% `bench_gate.py`
threshold passed for both thread counts on the geometric mean, total, and
peak RSS. The 1T to 8T total time speedup changed from 4.36× to 4.35×.

| Lane | Total exec ms before → after | Geomean ratio | Median ratio | p90 ratio | Faster | Geomean excluding best |
|---|---:|---:|---:|---:|---:|---:|
| Session 1T | 36.21 → 37.08 | 1.0148 | 1.0083 | 1.0528 | 2/6 | 1.0221 |
| Session 8T | 8.30 → 8.52 | 1.0104 | 0.9988 | 1.0629 | 3/6 | 1.0181 |
| TPC-H SF1 1T | 2670.1 → 2679.1 | 1.0058 | 1.0095 | 1.0367 | 8/22 | 1.0109 |
| TPC-H SF1 8T | 1074.5 → 1092.4 | 1.0103 | 1.0106 | 1.0741 | 10/22 | 1.0147 |
| TPC-DS SF0.1 1T | 4467.7 → 4481.0 | 0.9980 | 1.0013 | 1.0857 | 47/99 | 1.0002 |
| TPC-DS SF0.1 8T | 1817.4 → 1850.2 | 1.0598 | 1.0074 | 1.0910 | 40/99 | 1.0613 |

Ratios are after divided by before, with p90 taken by nearest rank.
High-cardinality grouping followed by top-k regressed by 5.3% at 1T and
6.3% at 8T. The initial four-pair trial before batched lookup regressed
11.3% on the 8T session total and missed the gate. Before the partition
reload fix, another twelve-pair trial showed a 14.3% 8T top-k regression
and a 0.4% decrease in the 8T session total. The final measurements do
not demonstrate a general speedup.

The TPC runs used persistent comparison processes, one warmup and six
alternating timed samples per query. Execution time is elapsed time less
preparation time. Compilation and fuzzing overlapped these runs. The final
sample for each query had the same row count on both sides. Multiset
comparison with relative tolerance 1e-9 and absolute tolerance 1e-7 found
one difference in TPC-DS Q67 at 8T. Four repetitions per binary and thread
count reproduced rank variation in column 10 on both binaries at 8T.
At 1T the results agreed across repetitions. The 8T TPC-DS geometric mean
includes Q93, whose six-sample medians were 0.139 and 8.12 ms. Both binaries
had samples below 0.15 ms and above 7 ms. An additional 60 paired samples
of Q93 had medians of 7.68 and 7.78 ms. Both returned zero rows.

Median session peak RSS in MiB changed from 164.78 to 164.21 at 1T and
160.99 to 160.38 at 8T. Separate 8T EXPLAIN ANALYZE runs reported maximum
sampled RSS / unaccounted RSS of 1581.84 / 759.17 → 1624.03 / 801.34 MiB
for TPC-H and 416.57 / 232.23 → 417.63 / 233.25 MiB for TPC-DS. Summing
the OOC summary lines gave zero spill bytes on both TPC-H runs and
11,424,772 → 17,082,187 bytes on TPC-DS. Every query exposed High IR.
The final runs reported 168 and 1,946 LLVM control stages respectively
and no interpreted control stages. These counters do not measure the
fraction of operator work in native code. A separate JOIN / GROUP BY
smoke test produced LLVM IR and object files for bucket lookup, chain
updates, column probing and aggregate state updates.

OOC seed 252 exposed repeated probe compilation when each partition
reload displaced the cache entry. The intermediate binary timed out
three times at 120 seconds. In a separate diagnostic run it generated
1,570 probe modules in 16 seconds. Binding once per join and key layout
reduced this to 15 modules across the complete trace. Three alternating
replays took 3.62–3.82 seconds after the fix and 3.82–4.02 seconds on
the reference. The [regression trace](query/testdata/ooc_regressions/20261218_hash_probe_reload.test)
runs in CTest. An additional sweep of seeds 247–274 found the existing
deleted-file descriptor issue on seed 254, reproducible on both binaries.

## 2026-12-18 — High IR instructions and compiled pipeline control

The reference binaries came from the working tree immediately before the
compiler change. Both sides used the same local data. This comparison covers
the removal of operator-pair fusion, the new instruction import and column
analysis, LLVM control flow, and changes to expression validation.

The initial four pairs of SQL session runs shared physical cores with fuzz
workers. The eight-thread total grew from 9.974 to 11.422 ms and failed the
10% gate. For the repeat, benchmarks ran on CPUs 0–7 and the fuzz workers on
separate physical cores. Eight alternating pairs used 200,000 rows, three
warmups and 15 measured samples per query. The table uses the median of
per-run medians for each query. Ratios are new execution time divided by
reference execution time. Drop best omits the largest relative improvement.

| SQL session | Total ms before → after | Geomean | Median | p90 | Wins | Drop best | Peak RSS MiB before → after |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 thread | 36.15 → 36.05 | 0.996 | 1.000 | 1.007 | 3/6 | 1.001 | 164.1 → 164.6 |
| 8 threads | 8.86 → 9.56 | 1.093 | 1.088 | 1.140 | 0/6 | 1.102 | 161.0 → 159.8 |

All row counts and digests matched. The repeated bench gate passed for
geomean, total and RSS. Scaling dropped from 4.08× to 3.77×. The eight-thread
slowdown merits investigation, particularly scan/filter/aggregate (+14%).
These runs do not isolate which part of the change caused it.

The comparison runner alternated binaries per query, with one warmup and
six timed executions. Totals sum the medians of elapsed time minus prepare
time. The spill column shows the largest reported spill in bytes. There is
no per-query RSS breakdown in this runner.

| Suite | Total ms before → after | Geomean | Median | p90 | Wins | Drop best | Peak spill before → after |
|---|---:|---:|---:|---:|---:|---:|---:|
| TPC-H SF1 1T | 2573.2 → 2554.2 | 1.002 | 0.999 | 1.036 | 12/22 | 1.004 | 1606317 → 1606317 |
| TPC-H SF1 8T | 776.6 → 771.6 | 0.978 | 0.988 | 1.020 | 16/22 | 0.984 | 0 → 0 |
| TPC-DS SF0.1 1T | 3811.6 → 4026.3 | 1.024 | 1.011 | 1.059 | 23/99 | 1.025 | 28926728 → 28926728 |
| TPC-DS SF0.1 8T | 1705.3 → 1734.2 | 0.939 | 0.983 | 1.039 | 68/99 | 0.944 | 16878639 → 16004939 |

The last result sets had identical row counts in all 242 comparisons.
Multiset comparison with relative tolerance 1e-9 and absolute tolerance
1e-7 found a rank difference in TPC-DS Q67 at eight threads. Four repeats
of each build also varied in the rank column at eight threads. This remains
an open correctness issue. EXPLAIN ANALYZE showed High IR for all 121
queries and zero interpreted pipeline stages. These counts describe control
flow only. Runtime functions and scalar expression fallback still execute.

These measurements precede the follow-up fix for repeated JIT compilation
after a memory reservation failed. The full OOC trace for seed 286 exceeded
120 seconds during the change. After the fix it completed in 1.81 seconds in
three replays. The reduced regression is `20261218_jit_variant_pressure.test`.

After the memory-pressure fix, four further SQL session pairs passed
the 10% gate with matching digests. The total was 35.80 → 36.13 ms at 1T
and 8.52 → 8.60 ms at 8T. The corresponding geometric mean ratios were
1.007 and 1.055. Peak RSS was 164.2 → 164.4 and 162.3 → 161.2 MiB.
The final comparison repeated the same sampling method and reproduced
the Q67 discrepancy with no row count differences.

| Final build | Total ms before → after | Geomean | Median | p90 | Wins | Drop best | Peak spill before → after |
|---|---:|---:|---:|---:|---:|---:|---:|
| TPC-H SF1 1T | 2480.8 → 2480.7 | 1.0008 | 1.0017 | 1.0093 | 9/22 | 1.0017 | 1606317 → 1606317 |
| TPC-H SF1 8T | 727.5 → 737.5 | 0.9887 | 0.9839 | 1.0252 | 16/22 | 0.9914 | 0 → 0 |
| TPC-DS SF0.1 1T | 3717.3 → 3783.8 | 1.013 | 1.0084 | 1.0297 | 27/99 | 1.0138 | 28926728 → 28926728 |
| TPC-DS SF0.1 8T | 1628.8 → 1670.2 | 0.9041 | 0.9838 | 1.035 | 63/99 | 0.9447 | 7568570 → 15942335 |

## 2026-12-18 — Pipeline output memory and selection lifetime

Thunder, Release, CPU affinity 0–7. The baseline includes the uncommitted High IR
and worker lifetime changes present at the start of this iteration. Both versions
used copies of the same native fixtures. A sequential run showed a large shift
in elapsed time partway through the suite. For the paired run below, the two
binaries alternated first place for each query, with one warmup and six measured
executions each. Sums use median execution time excluding preparation. Ratios
are candidate / baseline. OOC fuzzing ran concurrently.

| Suite | Threads | Before ms | After ms | Geomean | Median | p90 | Wins | Geomean excluding best |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| TPC-H SF1 | 1 | 2511.8 | 2512.3 | 1.004 | 1.003 | 1.021 | 8/22 | 1.006 |
| TPC-H SF1 | 8 | 754.8 | 784.6 | 1.003 | 1.009 | 1.039 | 7/22 | 1.009 |
| TPC-DS SF0.1 | 1 | 3779.2 | 3819.3 | 1.011 | 1.007 | 1.036 | 24/99 | 1.011 |
| TPC-DS SF0.1 | 8 | 1659.6 | 1667.3 | 1.002 | 1.004 | 1.035 | 42/99 | 1.003 |

All row counts matched. Comparing result multisets with numeric tolerances
(relative 1e-9, absolute 1e-7) found varying ranks in TPC-DS Q67 at 8T.
Four repeats per binary reproduced the variation on each side. At 1T both
versions agreed. TPC-H Q20 accounted for 26 ms of the 30 ms 8T difference.
A second run with the database copies exchanged and 20 measured samples per
binary gave 268.1 ms before and 266.5 ms after for Q20. Spill per suite averaged
1.53 MiB at 1T and zero at 8T for TPC-H. TPC-DS was 29.01 MiB at 1T on both
versions and 8.69 versus 10.75 MiB at 8T, with variation in Q51.

The roadmap sql_session lane used 200k rows, four alternating pairs, three
warmups and 15 samples per query. Digests matched. The six-metric gate passed.
Geomean execution time went from 3.929 to 4.055 ms at 1T and 1.265 to
1.270 ms at 8T. Median peak RSS went from 163.71 to 163.71 MiB at 1T and
162.80 to 162.07 MiB at 8T. These measurements show no general speedup.

## 2026-12-18 — High IR column binding in PipelineGraph

Thunder, Release, working tree at ce409a20 including the preceding uncommitted
IR changes. Both binaries used the same native fixtures. Each entry sums
per-query medians of three warm executions after one warmup, excluding
preparation. Ratios are candidate / baseline. OOC fuzzing ran concurrently,
so these measurements do not establish a general speedup.

| Suite | Threads | Before ms | After ms | Geomean | Median | p90 | Wins | Geomean excluding best |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| TPC-H SF1 | 1 | 2644.26 | 2589.40 | 0.941 | 0.983 | 1.023 | 17/22 | 0.976 |
| TPC-H SF1 | 8 | 890.17 | 876.31 | 0.922 | 0.933 | 1.066 | 14/22 | 0.947 |
| TPC-DS SF0.1 | 1 | 4690.59 | 4361.79 | 0.949 | 0.979 | 1.100 | 60/99 | 0.962 |
| TPC-DS SF0.1 | 8 | 2151.00 | 1958.72 | 0.968 | 1.019 | 1.146 | 40/99 | 0.981 |

Row counts matched throughout. At 8 threads, Q77 in TPC-DS differed in
floating-point rounding and Q67 had varying ranks on repeated runs of both
binaries. At 1 thread both queries agreed. Spill volume stayed similar
(TPC-H 8T zero, TPC-DS 8T about 20.23 MiB per run). Separate 8T EXPLAIN
ANALYZE runs showed explicit HighIR edge narrowing in 3/22 and 38/99 queries.

The roadmap sql_session lane used 200k rows, CPUs 0–7, four alternating A/B
pairs, three warmups and 15 samples per query. Across run medians, 1T/8T
geomeans went from 3.802/1.176 to 3.805/1.051 ms and peak RSS from
164.5/161.9 to 163.8/161.1 MiB. Digests matched. The six-metric gate passed.
Individual 8T geomean ratios ranged from 0.77 to 1.01.

## 2026-12-18 — Post-`RelationalExecutor` Deletion Stabilization & General Bottleneck Fixes (`fe5260d1`)

- **Host & build**: AMD Ryzen 9 9950X3D (32 CPUs, 121.12 GiB RAM); Clang `RelWithDebInfo`, Ninja + mold, DuckDB `2.0.1` reference.
- **Changes verified (`671d1e9b`, `6b9b3a69`, `f12dc66c`, `fe5260d1`)**:
  - Excluded `kVarChar` from standalone RPT transfer (`plan/rpt_transfer_pass.cpp`) where case-folding build keys mismatched case-sensitive filter probes (fixing TPC-DS Q85 `0 -> 6` exact rows).
  - Released `QueryMemoryGrant` immediately on `PipelineExecutor::NextBatch` drain and floored unknown-cardinality grants over opaque `PK::kOther` children (`executor/detail/pipeline/pipeline_ir.*`, `executor/pipeline_lowering.cpp`), eliminating Q22's spurious spill (`5.9 MiB -> 0 B`, `4,151 ms -> 1,556 ms`, `2.67×`).
  - Removed the inverted `input.Size() < JitDefaultThresholdRows()` gate in `ProjectOp::Process` and added zero-copy passthrough slots for direct columns in mixed projections (`executor/detail/pipeline/pipeline_ops.*`).
  - Floored `EnsureOrderedInput` sort cost at `1000` rows for unknown/sub-1 cardinality estimates in `MergeJoinAlternative` (`plan/implementation_rules.cpp`), preventing `MergeJoin(BufferedSort, BufferedSort)` from beating `PartitionedHashJoin` on unstatted tables.
  - Generalized `DecorrelateCorrelatedSumComparisons` (`query/join_reduction.cpp`) to resolve visible non-recursive CTEs and arithmetic wrappers (TPC-DS Q1 `>30,000 ms -> 176.6 ms`, Q30 `1,966 ms -> 63.8 ms`, Q81 `3,782 ms -> 133.5 ms`) and guarded `DecorrelateDisjunctiveExistsOne` against ungrouped aggregates.
  - Fixed `table/tlcs_file.cpp` zeroing `m->for_base` when `Enc::kZstdNumeric` compressed FOR-packed integer offsets (fixing 20 TLCS-compacted TPC-DS mismatches -> `99/99` exact multiset match), guarded `ParallelTableScanSource::RejectedByIntegerMembership` on block-lazy stores, and made `FlatIntSet::Insert` lock-free in hash mode via 3-state CAS.
- **A/B Benchmark Results (8 threads, warmup=1, repeats=3)**:
  - **TPC-DS SF=1 (99 queries vs DuckDB `2.0.1`, `sum_median_ms = 950.8 ms`)**:
    - Uncompacted baseline (`38572823`): `97/99` matched (Q1 >30s timeout, Q85 mismatch), sum `51,787 ms` (97q; `>81.8 s` incl. Q1), geomean `7.33×`.
    - Uncompacted after (`6b9b3a69`): **`99/99` exact multiset match**, sum `44,500 ms`, geomean `6.49×`.
    - TLCS-compacted after (`f12dc66c`): **`99/99` exact multiset match** (0 failures, 0 timeouts), sum **`14,694 ms`** (`3.03×` faster than uncompacted, `>5.5×` faster than baseline), geomean **`5.66×`**.
  - **BigBench SF=5 (`analytics_bench.py`, B1–B5, 8T vs DuckDB `2.0.1` `71.1 ms` total)**:
    - Baseline (`38572823`): `1,955.3 ms` total (`B1=49.0`, `B2=866.0`, `B3=469.3`, `B4=3.9`, `B5=567.1 ms`).
    - After (`f12dc66c`): **`380.3 ms` total (`5.14×` faster, `5/5` exact match)** — `B1=48.0 ms` (`1.11×` vs DuckDB), `B2=251.7 ms` (`3.44×` faster), `B3=73.9 ms` (`6.35×` faster), `B4=3.1 ms` (`1.94×` vs DuckDB), `B5=3.5 ms` (**`162×` faster**, `1.46×` vs DuckDB `2.4 ms`).
  - **`scripts/roadmap_bench.py` (`sql_micro` 100k rows & `ooc_sql` 512M/1G)**: flat / slight improvement (`0.99×–1.01×` geomean across 1T–32T, `3/3` OOC SQL OK with `0 B` spill, `136.2 MiB` peak RSS).
- **Governance & test verification**:
  - `scripts/check_layering.py`: `13` upward edges (all allowlisted).
  - `scripts/check_ooc_invariants.py --strict-stale`: `10` allowlisted occurrences across 6 entries.
  - `scripts/check_perf_antipatterns.py --strict-stale`: `20` allowlisted across 11 entries (`raw_thread=20`).
  - `scripts/check_code_budget.py --strict-stale`: `1` frozen file (`738/738` lines).
  - `scripts/check_tlaplus.py`: `15` modules, `79` configs.

## 2026-12-13 — Roadmap Phase 0–3 Overhaul (`roadmap-p0-p3`, `phase3-complete`)

- **Host & build**: 48-CPU Xeon @ 2.60 GHz, 117.91 GiB RAM; Clang 19.1.7, `RelWithDebInfo`, `-march=native -fno-omit-frame-pointer`, jemalloc, Zstandard, LLVM 19.1.7 ORC JIT.
- **Measured quiet-machine progression (`scripts/roadmap_bench.py`)**:
  - **OOC Memory Footprint (`tinylamb_ooc_baseline_measure`, Peak Query RSS, 512M budget)**: Baseline `297.66 MiB` → Phase 0 `212.5 MiB` → Phase 1 `427.4 MiB` → Phase 2 `225.3 MiB` → **Phase 3 `197.8 MiB` (`-33.5%` vs Baseline; `1G` budget: `202.2 MiB`, unaccounted RSS `-245.8 MiB` vs Phase 1)**.
  - **OLTP TPC-C (`W=4`, `24c`, real WAL, 3s)**: Phase 0 `2,479.3 TPS` (`New-Order TPM 69,000`) → Phase 1 `3,058.0 TPS` (`85,040`) → Phase 2 `3,214.0 TPS` (`89,640`) → **Phase 3 `3,284.7 TPS` (`+32.5%` vs Phase 0, `New-Order TPM 91,720`, `30,754.7 SQL QPS`)**.
  - **TPC-DS Subset (`scale=1`, 94/94 queries, 2 runs)**:
    - `1T`: Phase 0 `0.835s` (`586.9 MiB`) → Phase 1 `0.752s` (`472.7 MiB`) → Phase 2 `0.696s` (`479.6 MiB`) → **Phase 3 `0.714s` (`470.8 MiB`, `0.86×` sum / `0.92×` geomean / 80% win rate vs Phase 0)**.
    - `16T`: Phase 0 `0.733s` → Phase 2 `0.697s` → **Phase 3 `0.686s` (`0.91×` sum / `0.94×` geomean / 67% win rate vs Phase 0)**.
    - `32T`: Baseline `0.745s` → Phase 0 `0.748s` → Phase 1 `0.716s` → Phase 2 `0.717s` → **Phase 3 `0.698s` (`0.93×` sum / `0.95×` geomean vs Phase 0)**.
  - **OOC SQL Lane (`512M` / `1G`)**: Phase 0 → Phase 3 **`0.85×` / `0.86×` sum (`0.87×` geomean, `join_star_4way` `0.68×`–`0.70×`)**.
  - **True OOC Spill Lane (`ooc_spill`, 500k rows, 32T, `--require-spill`)**:
    - `32M/8M`: **5/5 OK, 5/5 spilled** (`385.38 MiB` spilled, `Max Op Peak 19.00 MiB`, `Peak RSS 436.0 MiB` vs `656.8 MiB` pre-fix, geomean `927.25 ms`, `0.59×` vs Phase 2).
    - `64M/8M`: **5/5 OK, 5/5 spilled** (`394.91 MiB` spilled, `Max Op Peak 19.00 MiB`, `Peak RSS 432.5 MiB`, geomean `954.87 ms`).
  - **Warm In-Process `sql_session` (`500k rows`)**: `1T` geomean `31.77 ms` → `32T` **`10.85 ms` (`2.93×`; `scan_filter_agg` `5.33×`, `sort_window_topk` `5.92×`, `join_star_4way` `3.73×`, `groupby_high_card_topk` `2.56×`, `groupby_high_card_full` `2.13×`)**.
  - **Unified OOC Pipeline (`TINYLAMB_GROUPED_ROUTE=cascades` + `TINYLAMB_ENABLE_GROUPED_PIPELINE=1`, 500k rows)**: `groupby_low_card` `204 ms (1T) / 20.2 ms (32T)` → **`32.6 ms (1T) / 2.38 ms (32T)` (`13.7×` scaling)**; `groupby_high_card_topk` `1,563 ms` (`4,228` spills) → **`38.5 ms (32T)` (`0` spills)**; `join_star_4way` `1,025 ms (1T) / 64.8 ms (32T)` → **`72.3 ms (1T) / 9.17 ms (32T)`**.
- **Governance & slimming verification**:
  - `scripts/check_layering.py`: `114 → 96` upward edges (`type->storage = 0`, `cloud/` & `tools/` registered in DAG).
  - `scripts/check_ooc_invariants.py`: `99 → 82` allowlisted occurrences across 34 entries (`QueryMemoryCharge::Add` + case-sensitive `BUDGET_VOCAB`).
  - `scripts/check_perf_antipatterns.py --strict-stale`: `236 → 41` allowlisted occurrences across 22 entries (`quadratic_reserve = 0`, `raw_hardware_concurrency = 0`).
  - `scripts/check_code_budget.py --strict-stale`: 37 ADR-0006 frozen files locked at `126,271` lines (`-442` lines in Phase 3).
  - `scripts/check_docs_links.py` (`292` md files, `0` broken links) and `scripts/check_tlaplus.py` (`11` modules, `63` configs): exit 0.
  - 36 unreferenced Lean/decision bridge headers removed, `executor/detail/function_eval.cpp` slimmed `9,291 → 4,508` LOC, `libtinylamb_sql.a` reduced `-45.4 MiB` (`-33.2%`) via `tinylamb_fuzz_lib` split.
  - Full `ctest -LE scale -j 32` (`7,423` tests): 0 functional failures (`SqlAggregateFuzzer` + `SqlJoinFuzzer` 19/19, `SqlOocFuzzer` 24/24 shards + fault sweeps, `python_*` 37/37).

## 2026-11-18 — TPC-H SF=1 full 22-query suite baseline (value-corrected)

- This section is the current `query_sum_q1_q22` regression-gate baseline.
  It supersedes the pre-C3 figure in the 2026-10-31 snapshot below: that
  figure returned 54 wrong Q16 group counts and was explicitly disallowed
  by the history as a valid full-suite score, so `scripts/bench_gate.py`
  must not harvest it as the CI baseline.
- Source: gate04/gate05 in `benchmark/comparison/README-tpch.md` (twin runs
  over all 22 queries, identical answer bags, every median within the 2x
  limit; C3/C4 produce correct Q16 values). Sum of the 22 per-query medians:
  gate04 220.03 ms, gate05 220.05 ms.

  - **Query sum (Q1-Q22):** **0.22004 s** median of the two gate runs.
    Includes planning and result draining; it is a median-of-medians suite
    total, not a cold-I/O measurement. This is the gate baseline; raw
    observations retained in older sections are not.

## 2026-11-16 — Out-of-Core P2 SpillStore & OOC Components (`ooca-v2.md` §6 P2, ADRs 0005/0006)

- **Changes verified:**
  - Nameless/unlinked temp files (`OpenUnlinkedTempFile`, `O_TMPFILE` / `mkstemp` + `unlink`) in `common/platform/file_io.{hpp,cpp}`.
  - Block-multiplexed `SpillStore` (`common/spill/spill_store.{hpp,cpp}`): constant open FDs (1 FD for 10,000+ segments), 64 KiB blocks, free-block reuse + empty truncate, `AdviseDontNeed`, `TINYLAMB_TEMP_LIMIT_BYTES` -> `kNoSpace`, G6 rollback on injected I/O errors.
  - Arbitrary-length row codec (`type/row_block_codec.{hpp,cpp}`) and `DataChunk` codec (`executor/detail/ooc/chunk_codec.{hpp,cpp}`).
  - P2 OOC primitives (`executor/detail/ooc/`): `SpillableStore`, `ExternalSorter` (in-memory fast path, bounded Top-N max-heap, multi-pass K-way merge), and `RecursivePartitioner` (MSB radix partitioning, dynamic budget-bounded fanout `4 <= F <= 64`, `< 20%` shrink / `max_depth` skew detection -> `skew_fallback`).
- **Verification (`RelWithDebInfo`):**
  - `python3 scripts/check_layering.py`: exit 0 (`allowlisted=99`).
  - `python3 scripts/check_ooc_invariants.py`: exit 0 (`42 allowlisted occurrences across 16 entries`; snapshot at this revision, not the current baseline).
  - P2 unit tests (`PlatformUnlinkedTempFileTest`, `SpillStoreTest`, `RowBlockCodecTest`, `ChunkCodecTest`, `SpillableStoreTest`, `OocPrimitivesSorterTest`, `RecursivePartitionerTest`): `20/20` passed (`0.12 sec`).
  - `OocScaleBaselineTest.G2ExternalSortOneGiBUnderOneMiBBudget`: `1,048,576` rows (> 1 GiB spilled) sorted under strict `1 MiB` working budget with multi-pass merge (`>= 2` passes) and `<= 64 MiB` RSS delta: passed (`5.11 sec`).

## 2026-11-16 — Out-of-Core P1 Unified Budget, Reclaim & Coordinator (`ooca-v2.md` §6 P1, ADRs 0003/0004/0012)

- **Changes verified:**
  - `StatusCode::kMemoryLimitExceeded` (`16`) -> PostgreSQL `53200`, `StatusCode::kNoSpace` -> `53100` (`common/constants.hpp`).
  - `ProcessMemoryBudget` pool floors (`25% storage / 0% columnar / 25% query / 5% tx` of `M_t = 0.80 M`), RSS warn threshold `0.875 M`, emergency non-failing reservation (`PageManager` & `TlcsFile` fallback), and `ReclaimStage` ordered callbacks (`kColumnar` -> `kCleanStorage` -> `kSpillableQuery`) (`common/memory_budget.*`, `common/incarnation.hpp`, `page/page_manager.*`, `table/tlcs_file.*`, `table/lstable_bridge.*`).
  - WAL ring buffer (`recovery/logger.*`) and `LSTableStore` (`table/lstable_bridge.*`) wired into `MemoryPoolKind::kTx` / `MemoryPoolKind::kColumnar`.
  - `QueryMemoryCoordinator` + `QueryMemoryGrant` + `ActiveConsumerGuard` + `LocalBatchCache` + `ComputeEffectiveDop` (`common/query_grant.*`).
- **Verification (`RelWithDebInfo`):**
  - `python3 scripts/check_layering.py`: exit 0 (`95 upward edge(s)... allowlisted=95`).
  - `python3 scripts/check_ooc_invariants.py`: exit 0 (`42 allowlisted occurrences across 16 entries`; snapshot at this revision, not the current baseline).
  - Full `ctest --test-dir build --output-on-failure -j$(nproc)`: `100% tests passed out of 4045` (3 skipped pre-existing tests; `40.56 sec` wall time), including `QueryGrantTest.*` (4/4).
  - `OocScaleBaselineTest` (`ctest -L scale` & `TINYLAMB_MEMORY_LIMIT_BYTES=1073741824 ./build/ooc_scale_baseline_test`): 3/3 passed (`0.28s`), verifying `(RSS - tracked) <= 0.075 M` under both `M = 16 GiB` and `M = 1 GiB`.
  - `./build/tinylamb_ooc_baseline_measure` (50k-row self-join): `After 50k load: RSS=78.33 MiB, tracked_total=14.80 MiB (storage=6.80 MiB, tx=8.00 MiB), unaccounted=63.53 MiB`; `Peak after query: RSS=92.89 MiB, total_peak=24.26 MiB, unaccounted=75.24 MiB <= 76.8 MiB (0.075 * 1 GiB)`; `Memory: tracked=19670096B peak_tracked=25437264B rss=97406976B unaccounted_rss=77736880B pools(storage=7133000B, columnar=2989000B, query=1159488B, tx=8388608B)`.

## 2026-11-16 — Out-of-Core P0 Baseline (`ooca-v2.md` §6 P0)

- **Baseline revision:** `HEAD=118d8f1` + staged & unstaged working tree with P0 instrumentation (`benchmark/ooc_baseline_measure.cpp`, `common/memory_budget.*`, `scripts/check_ooc_invariants.py`, `add_scale_test`).
- **Static structure footprint (`sizeof` and 1 TB extrapolation at `kPageSize = 32 KiB` -> `33,554,432` pages, `500,000` TLCS blocks):**
  - `Page` (incl. `RowPage` shell): **416 B/page** → **13.00 GiB** at 1 TB (permanent in `PageManager::blocks_` even after `EvictBatch`) → **exceeds 1% of M** (P5 target).
  - `RowPage`: **296 B/page** → **9.25 GiB** at 1 TB.
  - `TlcsFile::BlockDirEntry` (**40 B**) + 16 × `TlcsFile::ColumnMeta` (**152 B × 16 = 2,432 B**): **2,472 B/block** → **1.15 GiB** for 500k blocks → **exceeds 1% of M** (P4 target).
  - `LsmTreeState`: **224 B/tree**; `LsmTreeState::MemEntry`: **80 B**; `LsmSortedRun::Entry`: **80 B** → **0.75 GiB** per 10M entries (+ heap key/value payloads) → **exceeds 1% of M** (P5 target).
  - `LogRecord`: **168 B/record** → **0.16 GiB** per 1M rows in `staged_records_` (+ heap row payloads) → (P6a target).
  - `CompiledPlan`: **200 B/plan** (does not scale with `N`, holds `retained_tables`/`retained_stats` metadata references).
- **Live 50k-row self-join & `EvictColdPagesForTest` observation (`tinylamb_ooc_baseline_measure`):**
  - Startup RSS: **27.11 MiB**.
  - After 50k INSERT load: `RSS = 77.69 MiB`, `tracked_total = 6.80 MiB (storage = 6.80 MiB)`, `unaccounted_rss = 70.89 MiB`.
  - After `SELECT a.g, SUM(a.v1), COUNT(*) FROM t a JOIN t b ON a.k = b.k GROUP BY a.g ORDER BY a.g`: `peak_tracked = 13.41 MiB`, `RSS = 92.07 MiB`, `unaccounted_rss = 85.27 MiB` (exceeds `0.075 * 1 GiB = 76.8 MiB`, identifying untracked runtime/child allocations to close in P1).
  - Uncommitted eviction check (`PreCommit`前の `EvictColdPagesForTest(0)`): `ResidentBytes 6.80 -> 6.80 MiB`, `EvictedPageCount = 0` (**cannot evict uncommitted dirty pages**, confirming P6b ADR 0007 target).
  - Post-commit eviction check: `ResidentBytes 6.80 -> 0.04 MiB`, `EvictedPageCount = 101`, `RSS = 92.08 MiB`.
- **OOC lint baseline (`scripts/check_ooc_invariants.py`):** 45 allowlisted legacy/infra calls across 17 entries (`forced_reserve` = 16 across 8 files; `grant_blind_rows` = 3; `read_all_rows` = 23).
- **Scale test suite (`ctest -L scale`):** `OocScaleBaselineTest` (2/2 pass). P3–P6 scale-invariance tests (multi-pass sort, skewed join/agg, large window, 10x DB scan, 10x bulk Tx) remain gated behind P1–P6 implementation per `ooca-v2.md` §6.

## 2026-11-06 — TPC-C-derived W=1: Tinylamb / PostgreSQL / MySQL

- **Completed:** nine selected measurements, 10 clients, 5-second warmup plus
  30 seconds, three trials per engine; all post-trial invariants pass.
  Exact values/types of all nine initial tables match before every trial.
  W=1 is the TPC-C warehouse count; TPC-H SF=1 is a separate scale.
  DuckDB/Oracle are excluded from this explicitly three-engine profile.
- **Common current C++ generator and executable:** 45/43/4/4/4 request mix,
  no think/keying time, retries or stored procedures. Tiny/PG Simple Query,
  MySQL official C API 8.4.11 COM_QUERY; binary collation for names.
  The generator batches some SQL. Identity with older frozen clients was not
  established, so older/current TPS differences are not attributed to DB fixes.
- **Fixed profile:** previously validated Tinylamb C8, PostgreSQL 18.6,
  MySQL 8.4.13; server CPUs 0–15, data buffers 512 MiB, synchronous commit.
  Tiny query budget 256 MiB, PG work_mem 64 MiB; total memory scopes differ.
  Restore the same W=1 snapshot before each trial, including its recorded
  small prior preflight modifications.
- **Median successful TPS [min–max]:** Tiny **1,712.30 [1,701.93–1,825.40]**,
  PG **1,373.27 [1,343.87–1,454.60]**, MySQL **4,376.43 [4,347.30–4,650.57]**.
  New-Order TPS: Tiny **993.43**, PG **617.23**, MySQL **1,981.73**.
  MySQL total successful TPS is 2.56x Tiny / 3.19x PG in this profile.
- **Unexpected abort rates:** Tiny **41.23%**, PG **.46%**, MySQL **1.21%**.
  Intentional New-Order rollback: .34%/.42%/.45% of all measured requests.
  Rates pool counts across selected trials; percentiles use successful work.
  Aborts change the committed mix, so total TPS alone does not establish
  equal-work capacity. Output engine_aborts includes client affected-row
  checks. PG/MySQL aborts concentrate in Delivery; the representative cause
  is a queue DELETE affecting zero rows. The shared driver does not add
  FOR UPDATE/SKIP LOCKED to the queue SELECT/DELETE sequence.
- **Successful p50 (Tiny/PG/MySQL ms):** Order-Status .604/.181/.177,
  Delivery 8.820/3.248/3.996, Stock-Level 1.689/.727/.629.
  All five types' TPS/p50/p95/p99 and all trial values are retained.
  Not an audited tpmC score or completed PG1.5x optimization qualification.
- **Monitoring and adoption:** first series and its two repeats remain
  reference-only after discovering the monitor omitted other benchmark jobs.
  Repeat the whole matrix with expanded process monitoring. Its Tiny trial3
  and PG trial3 recorded another TPC client, so repeat only those conditions
  with identical binary/fixture/profile hashes. The audited final selection
  consists of seven original plus two replacement timings. One-second samples
  detect no competing build/test/profiler/known benchmark in selected trials.
  No selection by TPS/latency. Normal apps and unrelated idle DBs remain;
  CPU/I/O exclusivity is not claimed.
- **Validation/limits:** 60 Python comparison tests pass; C++ transport probes
  pass against all three DBs (types, affected rows, commit/rollback and error
  recovery); include lint exits0. Independent client target builds without
  DB engine dependencies. Existing unrelated LStable/storage compilation
  errors prevent claiming a full current-source engine build/regression;
  this measures the validated C8 server. Balance/order-count checks are not
  a complete TPC-C serial oracle. Both figures visually checked.
- **Artifacts:** Historical 2026-11-06 report archived/removed,
  primary matrix, selection audit, CSV and plots (historical artifacts removed: `benchmark/comparison/results/2026-11-06-tpcc-three-quiet/`),
  two final replacements (historical artifacts removed: `benchmark/comparison/results/2026-11-06-tpcc-three-quiet-repeat1/`).
  Earlier final/repeat1 directories are preserved as provisional records.
  Owned containers/servers and scratch DBs removed after measurement.

## 2026-11-05 — DuckDB 2.0.0 added: five-engine comparison

- **Coverage:** 395 OLAP measurements (19 microqueries × 3 sales sizes × 5,
  plus 22 TPC-H-derived queries × 5), 495 OLTP/HTAP trials
  (11 workloads × 1/4/16 clients × 3 trials × 5). All result comparisons and
  post-trial invariants pass. Independent audit checks complete conditions,
  no duplicates, all 9 warm samples, fixtures, indexes and frozen harness hashes.
- **Profile:** frozen Tinylamb C8, PostgreSQL 18.6, MySQL 8.4.13,
  Oracle Free 23.26.3.0.0 and DuckDB 2.0.0. Fresh measurements for all five;
  CPUs 0,1, common secondary keys, sales 10k/100k/1m, TPC-H-derived SF=.01.
  OLTP .5-s warmup + 2-s window × 3: initial screening, not close-margin or
  tail-target qualification. Existing PG 1.5x optimization goal remains open.
- **DuckDB:** official Quack whole-session CONNECT over localhost HTTP,
  persistent database, server threads=2 and one thread per client-side instance.
  Pin Python package 2.0.0; capture engine and Quack/httpfs extension hashes.
  Default WAL durability, snapshot isolation/OCC, no automatic retries.
  ART/zone maps/compression differ from other engines' storage layouts.
  Tiny/PG buffers 1,088 MiB; MySQL actual 1,536 MiB; DuckDB memory_limit
  requested 1,088 MiB. These budgets do not cover identical memory categories.
- **Observed:** DuckDB is faster than Tiny on 16/19 million-row microqueries
  and PG on 17/19. Join: Tiny 20.353 ms / PG 22.454 / DuckDB 2.301.
  Group-100: Tiny 19.012 / PG 20.370 / DuckDB 2.687 ms.
  Top-100: Tiny .054 / PG .041 / DuckDB 2.184 ms.
  TPC-H-derived sum of per-query medians: Tiny 75.008, PG 68.128,
  MySQL 261.387, Oracle 60.083, DuckDB 52.174 ms; not a suite wall time or
  audited TPC score. DuckDB wins 7/22 against Tiny and 8/22 against PG.
- **Errors:** measured/warmup SQL failures Tiny 1,107/291, DuckDB 317/84,
  PG/MySQL/Oracle zero. All trials remain valid; TPS includes successful work
  only. SELECT-1 one-client p50: Tiny .0065 ms, PG .0092, DuckDB .5159;
  Quack-path timings must not be presented as embedded DuckDB API timings.
- **Finalization failure, preserved explicitly:** every measurement was saved
  before an unsupported duckdb_database_size() metadata query failed.
  Initial environment and raw records remain unchanged. A SHA-256 sidecar
  plus the complete termination log supports recovery and independent audit.
  End-of-run Oracle SGA/segments and DuckDB file-size fields are unavailable;
  no substitute values were taken from another run. Offline summary generation
  uses the frozen runtime summarizer. The current harness uses PRAGMA
  database_size; a separate five-engine/100-row smoke passes finalization.
- **Validation:** 51 comparison tests pass, include-layer lint exits 0;
  four five-engine figures visually checked. No engine source changes.
  DuckDB TPC-C, SF=1, embedded/direct and no-secondary profiles are unmeasured.
  Owned servers/containers/data cleaned; official images/extensions cached.
- **Artifacts:** Historical 2026-11-05 report removed,
  raw records, plans, runtime scripts, audit and recovery (historical artifacts removed: `benchmark/comparison/results/2026-11-05-duckdb-5engine-indexed/`).

## 2026-10-31 — Oracle AI Database Free added: four-engine, two-core comparison

- **Completed:** 316 OLAP measurements (19 queries × 3 sales sizes × 4 engines,
  plus 22 TPC-H-derived queries × 4) and 396 OLTP/HTAP trials
  (11 workloads × 3 connection counts × 3 trials × 4).
  All OLAP result values/order match PostgreSQL; every OLTP trial passes the
  account/churn/snapshot checks. Audit confirms no missing/duplicate conditions.
- **Products:** frozen Tinylamb C4, PostgreSQL 18.6, MySQL 8.4.13,
  Oracle AI Database 26ai Free **23.26.3.0.0 Full** from the official registry,
  pinned digest `sha256:f988b0c04c4c386cd306a2a914c0d7a9702d83acc31b064a28ad8eb6278a8fba`.
  Oracle Free Use distribution; 2-core / 2-GB DB RAM / 12-GB user-data limits.
- **Separate profile:** every server on CPUs 0,1 (two physical cores), common
  secondary keys; sales 10k/100k/1m, accounts capped at 10k, TPC-H-derived SF=.01.
  This does not replace the existing 8-/16-core PG optimization baseline.
  Tiny/PG data buffers 1,088 MiB; MySQL requested 1,088 but reports **1,536 MiB**;
  Oracle actual buffer cache **1,088 → 1,008 MiB**, managed inside its SGA.
  Memory budgets and driver/network paths are explicitly not identical.
- **Sampling:** OLAP first execution separate, then 9 warm repetitions;
  OLTP 1/4/16 connections, .5-s warmup + **2-s** window, 3 trials.
  The short write windows have large min/max ranges and do not establish
  close margins or tail-performance targets. No build/test/profiler overlaps
  accepted measurements. Oracle runs WAIT/IMMEDIATE synchronous commit,
  FORCE LOGGING YES, explicitly verified NOARCHIVELOG.
- **TPC-H-derived sum of per-query medians:** Tiny **74.464 ms**, PG **68.407 ms**,
  MySQL **262.573 ms**, Oracle **59.653 ms**. This is neither a measured suite
  total nor an audited TPC score. Oracle is faster than Tiny on 12/22 queries;
  Tiny is faster on 12/19 largest-scale microbenchmarks. No universal ranking.
- **Errors:** PG/MySQL/Oracle zero SQL failures. Tiny has **2,304 measured +
  528 warmup** write-intent conflicts, across 30 error-bearing trials;
  all remain valid by post-trial invariants. Successful TPS excludes failures.
  Zero result mismatches/validation failures across all products.
- **Artifacts:** Historical 2026-10-31 report removed,
  all raw records, plans, frozen runtime scripts and audit (historical artifacts removed: `benchmark/comparison/results/2026-10-31-oracle-2core-indexed-final/`).
  Four-engine tables/plots generated and visually checked; harness **40 tests pass**.
  Comparison-owned containers/data removed; the official image remains cached.
  Earlier ARCHIVELOG/configuration preparation attempts are retained separately
  and excluded, never combined into the accepted profile.
- **Limits:** Oracle uses the official Python Thin driver and literal,
  non-prepared SQL; array DML is used only for loading. Oracle TPC-C, SF=1,
  no-secondary-index and prepared/bind profiles remain unmeasured.

## 2026-10-31 — C8 fixes stale-tail relocation and speeds up Delivery (1.5x goal remains open)

- A single-client Delivery repeatedly failed on order2370/district10. Error
  propagation previously replaced every storage status with generic Conflicts.
  Preserving the cause and adding phase context identifies **tail reservation**.
  Relocation started from the updated row and did not heal a conservative
  append hint lying before it; reaching the actual tail then failed its
  expected-tail guard. It also repeatedly walked the table's remaining pages.
- C8 starts relocation from the owner-visible append cursor, advances it only
  through guarded links, and retries a plain concurrent-successor conflict as
  INSERT already does. Reserve-before-delete, unpublished-tail ownership,
  index maintenance, abort undo and synchronous visibility remain intact.
  No page/WAL format changes. UPDATE now retains the lower status/message.
- A self-contained **65-row** restart regression fails before the fix with
  the same tail conflict, passes after it for commit and abort, validates
  old-snapshot reads, hidden pending tail and all 65 unique rows after reopen.
  The old 64-row prototype did not force growth (preallocated empty tail)
  and is explicitly excluded. The saved TPC-C failure also passes all 5
  preflights after C8; that working fixture has now advanced.
- Same W1/10-terminal client, CPU 0–15, buffers 512 MiB, sync settings,
  seed 20260819, gold fixture, warmup 5 s + 30 s ×3; all **6/6 trials valid**.
  No build/test/profiler/fuzzer overlaps. Delivery p50 **33.0719 →8.85851 ms**,
  p95 **80.4137 →11.8984**, p99 **95.5595 →16.0609** (C7→C8 Tiny).
  Delivery success TPS **23.4667 →65.3**, contemporaneous PG **45.2333**.
  The latency goal still fails: **nine of 20** transaction-type metrics ≥1.5x.

| Transaction | p50 Tiny / PG ms (ratio) | p95 Tiny / PG ms (ratio) | p99 Tiny / PG ms (ratio) |
| --- | ---: | ---: | ---: |
| order_status | 0.586769 / 0.178130 (3.294x) | 1.592920 / 0.244246 (6.522x) | 2.114310 / 0.349587 (6.048x) |
| stock_level | 1.699630 / 0.699015 (2.431x) | 3.955560 / 0.979610 (4.038x) | 5.681880 / 1.174960 (4.836x) |
| delivery | 8.858510 / 3.228840 (2.744x) | 11.898400 / 4.671770 (2.547x) | 16.060900 / 6.913860 (2.323x) |

- Total committed TPS trials: Tiny **1720.83 /1183.13 /1732.9**, PG
  **1340.5 /810.133 /1327.2**. Keep every trial and the I/O-state variation.
  Engine-abort rates Tiny **41.24–41.47%**, PG **.46–.51%** of attempts;
  successful latencies/TPS must be read with this failed work.
- Validation: all **4,194** CTest entries, failure0 /existing skips3;
  SQL oracle **602 s /776 inputs /657 new units**, mismatch/crash0,
  peak212 MiB; layering66 allowlisted, format/diff checks pass. Unchanged
  Python harness had40 passing checks. Source hashes match the frozen C8
  server `81f7650cf20e3a702a23eea10af4bc6a5e62a885d8c15b9ab9a9f72e711e83e1`.
- All trials/errors/invariants (historical artifacts removed: `benchmark/comparison/results/2026-10-31-pg15-tpcc-c8/`),
  all20 median ratios (historical artifacts removed: `benchmark/comparison/results/2026-10-30-pg15/tpcc-c8-targets.json`),
  validation and before/after regression logs (historical artifacts removed: `benchmark/comparison/results/2026-10-30-pg15/`).
- Next measured CPU lead: successful one-client Order-Status Callgrind
  (21,705 traced type2 statements, no SQL errors) attributes53.35% inclusive
  instructions to cache replay,25.39% to Projection construction.
  Generic CSE/rewrite/bytecode setup for simple columns is the next candidate;
  instruction counts and instrumented wall times are not benchmark scores.
  Original34 conditions and final full-suite regression remain unfinished.

## 2026-10-31 — PG 1.5x optimization, C7 TPC-C checkpoint (target not achieved)

- Common frozen TCP client, W=1, 10 terminals, seed 20260819, omitted
  think/keying time, synchronous commits, identical v2 fixture/CSV/indexes;
  CPUs 0–15, 512-MiB data buffers, warmup 5 s + 30 s × 3 paired trials.
  No builds/tests/profilers overlap accepted timings. Every trial passes
  all five preflights and post-trial invariants. This is not certified tpmC.
- C5 refines conservative index fallback with bounded, exact removed-key
  history under existing gates; unknown/affected/old/budget-revoked ranges
  retain full fallback. C6 avoids redundant point-range prefetch cursors.
  C7 uses one owned page image instead of per-row allocation in compaction.
  Existing visibility, durability, row-locking and on-disk formats are retained.
- Order-Status p95 falls from C4 **38.3791 ms** to C7 **1.72515 ms**;
  contemporaneous PG **.260948 ms**, still **6.611x**. p99 **7.457x**.
  Delivery p50 **33.0719 / 3.36056 ms = 9.841x**, p95 **17.270x**;
  Stock-Level p50 **1.78682 / .724392 ms = 2.467x**. Ten of twenty
  transaction-type metrics still miss the 1.5x goal. Do not treat this as
  completion of the optimization or a full-suite regression check.
- Tiny committed TPS trials **1603.77 / 1608.67 / 1606.63**, PG
  **1323.47 / 1333.97 / 1336.17**. Tiny engine-abort rates are
  **42.92–43.12%**, PG **.48–.54%** of attempts; successful latency/TPS
  must not conceal the different no-wait/locking behavior or failed work.
- All trials, errors and invariants (historical artifacts removed: `benchmark/comparison/results/2026-10-31-pg15-tpcc-c7/`),
  all 20 median ratios (historical artifacts removed: `benchmark/comparison/results/2026-10-30-pg15/tpcc-c7-targets.json`)
  (historical 2026-10-30 `postgresql_1_5_plan` removed).
  Frozen C7 SHA256: `09e138998180774c7dd552d96b3df007eb2843a1090af09b33a5508c85d3ed9e`.
  Targeted page/history tests 27 + 8 passed; full post-C7 QA: 4,192 CTest entries, failure 0, existing skips 3; SQL oracle 601 s / 788 runs / 676 new units, mismatch/crash 0; harness 40 pass, layering 66 allowlisted.

## 2026-10-31 — C7 full TPC-H SF=1, matched TCP comparison

- All 22 queries × 2 engines complete: **44/44 full-value/order-correct and
  stable** records, first execution separate from 9 warm repetitions.
  This completes the earlier interrupted C4 SF=1 run; it does not make the
  historical pre-C3 wrong Q16 value result valid.
- Frozen C7, CPUs 0–15, Tiny/PG buffers 4 GiB, Tiny query budget 2 GiB,
  PG work_mem 64 MiB / max_parallel_workers_per_gather 4 / JIT on;
  same DBGEN SF=1 input (6,001,215 lineitem rows), same bounded duplicate
  secondary-key recipe, PG VACUUM (ANALYZE), synchronous settings retained.
  Preparation waited at an explicit gate until all builds/tests/fuzzers/
  diagnostics exited. No overlapping measurement load from this task.
- Q02 **12.616 / PG 92.791 ms = .136x** (baseline Tiny 277.857 ms).
  Q16 **85.357 / 83.004 ms = 1.028x**, all **18,331** grouped values correct.
  **Six queries still take ≥1.5x PG time**. Sum of per-query medians:
  Tiny **5,544.945 ms**, PG **5,784.351 ms**; not an actual suite duration
  or certified TPC-H score, and not completion of the per-query target.

| Query | Tinylamb median ms | PostgreSQL median ms | Tiny / PG |
| --- | ---: | ---: | ---: |
| Q09 | 973.301 | 355.545 | 2.737 |
| Q11 | 79.353 | 35.325 | 2.246 |
| Q10 | 274.494 | 123.764 | 2.218 |
| Q04 | 126.329 | 57.665 | 2.191 |
| Q20 | 94.814 | 60.071 | 1.578 |
| Q19 | 28.754 | 19.124 | 1.504 |
| Q05 | 182.236 | 133.219 | 1.368 |
| Q13 | 444.206 | 367.044 | 1.210 |
| Q08 | 96.362 | 80.015 | 1.204 |
| Q03 | 122.584 | 111.589 | 1.099 |
| Q16 | 85.357 | 83.004 | 1.028 |
| Q14 | 59.389 | 60.016 | 0.990 |
| Q18 | 902.419 | 929.252 | 0.971 |
| Q01 | 167.873 | 200.785 | 0.836 |
| Q07 | 122.160 | 179.723 | 0.680 |
| Q21 | 1487.994 | 2321.780 | 0.641 |
| Q06 | 77.530 | 125.182 | 0.619 |
| Q22 | 61.185 | 110.325 | 0.555 |
| Q17 | 55.923 | 114.738 | 0.487 |
| Q15 | 38.982 | 85.475 | 0.456 |
| Q12 | 51.084 | 137.922 | 0.370 |
| Q02 | 12.616 | 92.791 | 0.136 |

All inputs/settings/SQL/plans/results (historical artifacts removed: `benchmark/comparison/results/2026-10-31-pg15-tpch-sf1-c7/`),
sorted ratios (historical artifacts removed: `benchmark/comparison/results/2026-10-30-pg15/tpch-sf1-c7-targets.json`).
Oracle Free SF=1 is not measured here; its four-engine SF=.01 comparison
uses a separate two-core profile above.

## 2026-10-30 — TPC-C W=1/10 terminals and TPC-H SF=1: current native benchmark snapshot

- **Scope:** current working-tree Tinylamb, the bundled C++ benchmarks calling
  `SqlEngine` directly. PostgreSQL/MySQL were not rerun here. This is separate
  from the TCP, SF=0.01 cross-engine results; neither audited `tpmC` nor a
  certified TPC-H score is claimed. No engine optimization was added for this run.
- **Environment:** AMD Ryzen 9 9950X3D, RelWithDebInfo, ext4/NVMe;
  process and children pinned to logical CPUs 0–15. No build, test or profiler
  ran concurrently with timings. Page pool/query budget: TPC-C 2 GiB/256 MiB,
  TPC-H 4 GiB/2 GiB. Checkpoint and ANALYZE defaults remain enabled; no
  optimization-disable, no-sync or skip-ANALYZE overrides. Host load and exact
  environment are in the saved command records. Raw-input/OS caches were not evicted.
- **Reproducibility:** both targets were rebuilt, then copied to frozen binaries;
  all C++ source and frozen binary hashes matched before/after. Raw logs, plans,
  commands, input hashes, source patch, build log and results are under
  `benchmark/comparison/results/2026-10-30-tpc-native/` (historical artifacts removed).

### TPC-C W=1, 10 terminals

- Standard 45/43/4/4/4 attempted mix, seed 20260819; warmup 5 s + measurement
  30 s, three fresh-process trials. Synchronous commit enabled, WAL sync interval
  1 ms, engine-default deadlock policy, think/keying time omitted.
  Each trial restores an independent copy of the freshly initialized W=1 fixture;
  all five transaction preflights and `sql_path_gate` passed.
- **Median committed throughput:** **1,087.700 TPS**,
  **9,398.433 SQL/s**,
  **30,016 New-Order/min**.
  TPS spans 891.233–1,352.067; retain this
  spread rather than interpreting the median as a stable lower bound.

| Trial | Committed TPS | SQL/s | New-Order/min | Engine aborts / attempts | User rollbacks | Delivery commits / attempts |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 891.233 | 7,651.600 | 24,624 | 912 / 27,759 (3.285%) | 110 | 191 / 1,094 |
| 2 | 1,087.700 | 9,398.433 | 30,016 | 1,058 / 33,823 (3.128%) | 134 | 265 / 1,316 |
| 3 | 1,352.067 | 11,624.067 | 37,414 | 1,333 / 42,072 (3.168%) | 177 | 298 / 1,624 |

| Transaction | Median committed txn/s | Median average latency ms (all attempts) | Engine aborts across 3 runs |
| --- | ---: | ---: | ---: |
| new_order | 500.267 | 12.711 | 23 |
| payment | 486.400 | 3.727 | 0 |
| order_status | 46.033 | 0.547 | 0 |
| delivery | 8.833 | 21.882 | 3,280 |
| stock_level | 46.167 | 1.494 | 0 |

- Engine-abort rate is 3.128–3.285% overall, but
  **Delivery alone aborts 79.86–82.54%**.
  Almost all engine aborts are Delivery; New-Order also hits index-undo
  reservation-drain timeouts (8/7/6 timeout-classified aborts in the three runs).
  Logs retain slow index-undo-drain warnings. These contention costs are a
  remaining problem, not a clean all-transactions-success result. Expected
  unused-item user rollbacks are listed separately from engine aborts.
- All measured native exits are **3**, the benchmark's engine-abort indicator;
  SQL-path failure would be exit 4. The driver initially stopped on exit 3;
  it then resumed from the saved first trial and ran only trials 2–3.
  No recorded trial was discarded or rerun to select a better value.
- Native latency above averages all attempts, including aborts. TPS counts
  committed work divided by the configured 30 s; a transaction started before
  the deadline may finish afterward and is still counted by this native client.
  It does not use the stricter completion-window rule of the TCP comparison client.
  `mix_clause_542=short_interval` in all three runs; these runs are not audited
  TPC-C and the preflight/SQL-path checks are not a full consistency oracle.

### TPC-H SF=1, all 22 queries

**2026-10-31 correction:** the later full-value PostgreSQL oracle found that
this pre-C3 engine returned 54 incorrect Q16 group counts at SF=1, despite
matching all 18,331 group keys/row counts. The historical Q16 timing and
8.24156 s suite total below are retained as raw observations, **not accepted
as a correct 22-query performance score**. C3 fixes the parallel scan's
omission of precompiled NOT IN filters; C4's paired Q16 check matches every
value. (Historical follow-up plan `docs/postgresql_1_5_plan_2026-10-30.md` was
removed during doc cleanup.)

- Fresh load from the pinned DBGEN commit
  `32f1c1b92d1664dba542e927d23d86ffa57aa253`, 6,001,215 lineitem rows;
  load **22.737 s**, initial ANALYZE **6.161 s**. The initial Q1–Q22 pass is
  excluded. Each of three measured processes restores the same post-initial
  fixture, runs ANALYZE and executes Q1–Q22 once in order.
- **Query sum (Q1-Q22):** **8.24156 s** median
  of the three suite totals (8.11185 / 8.24156 / 8.37876 s).
  This includes planning and result draining, excludes database open, ANALYZE,
  shutdown and input loading. It is the median of suite totals, not the sum
  of per-query medians, and is not a cold-I/O measurement.
- All 22 queries succeed in the initial and three measured passes (88 query
  executions); row counts match both across passes and the recorded SF=1
  2026-10-02 snapshot. This confirms row counts only; **no separate result-value
  oracle** was run at SF=1. No paired speedup claim is made against historical
  min-of-N measurements with different memory, CPU, statistics and code settings.
- Slowest median queries remain Q21 (1,611.540 ms), Q9 (1,203.880 ms),
  Q18 (1,010.580 ms), Q13 (555.001 ms) and Q10 (392.861 ms).

| Query | Median ms (3 runs) | Min–max ms | Rows |
| --- | ---: | ---: | ---: |
| Q01 | 222.408 | 222.239–279.411 | 4 |
| Q02 | 373.751 | 371.885–384.024 | 100 |
| Q03 | 224.815 | 200.785–226.187 | 10 |
| Q04 | 196.183 | 192.334–196.303 | 5 |
| Q05 | 291.126 | 279.185–293.530 | 5 |
| Q06 | 117.426 | 116.426–120.542 | 1 |
| Q07 | 225.977 | 220.311–242.258 | 4 |
| Q08 | 189.497 | 187.921–191.221 | 5 |
| Q09 | 1203.880 | 1200.680–1226.420 | 175 |
| Q10 | 392.861 | 391.751–398.341 | 20 |
| Q11 | 184.366 | 181.970–187.490 | 741 |
| Q12 | 151.973 | 149.779–154.550 | 2 |
| Q13 | 555.001 | 550.961–565.446 | 42 |
| Q14 | 158.937 | 157.595–159.746 | 1 |
| Q15 | 142.465 | 140.046–143.594 | 1 |
| Q16 | 186.020 | 180.175–198.030 | 18,331 |
| Q17 | 157.091 | 153.489–181.274 | 1 |
| Q18 | 1010.580 | 955.246–1062.610 | 100 |
| Q19 | 159.825 | 157.181–165.126 | 1 |
| Q20 | 230.901 | 226.849–296.565 | 164 |
| Q21 | 1611.540 | 1606.280–1618.550 | 100 |
| Q22 | 206.978 | 194.671–209.594 | 7 |


## 2026-10-10 — TPC-H SF=1: bulk raw-count fusion (one map probe replaces the join bucket walk, Q13), single-pread page reads (the 32 KiB body copy per page read removed, suite-wide scan floor), hoisted per-group maps in the fast grouped emit (Q11), morsel-parallel membership fills (Q22) — −5.3% (min-of-8) clean, all rows and all 19,689 value lines identical; the ~20% target was NOT reached — eleventh consecutive TPC-H session. TPC-C untouched (owned by the concurrent txn session, on round 15).

- **Measurement headline:** interleaved paired passes, gold-restore per
  pass, `TINYLAMB_CHECKPOINT_SECONDS=0 TINYLAMB_SKIP_ANALYZE=1`, taskset
  16-31, both sides the SAME snapshot binary with three env hatches
  flipping the levers (`BASE_DISABLE=TINYLAMB_DISABLE_BULK_COUNT=1
  TINYLAMB_DISABLE_FAST_PAGE_READ=1 TINYLAMB_DISABLE_PARALLEL_MEMBERSHIP=1`;
  the emit hoist has no hatch). Set ab3 (min-of-8, quiet machine, load
  3-7, the measuring session running nothing else): **3,485.7 → 3,300.8
  ms, −5.3%**, rows identical in all 16 passes. Full value check: **all
  19,689 output lines identical** (CLI on gold copies, floats rounded to
  4 decimals; the base-vs-base control is also 0 diff lines). An earlier
  set (ab2, min-of-6) measured only −1.6% under the SMT-overlap trap
  below — ab3 is the number of record. Change-certain anchors: Q22
  137.2 → 108.1 ms (−21.2%) and Q13 −5.3% reproduced across sets;
  consistent wins Q2 −22.1%, Q19 −15.1%, Q12 −14.8%, Q15 −12.5%,
  Q18 −12.3%, Q14 −9.5%, Q20 −8.0%, Q17 −7.8%, Q11 −5.9%, Q10 −4.8%;
  Q5 +8.0%/Q4 +6.2% sit on untouched paths inside the round-to-round
  spread.
- **Bulk raw-count fusion (Q13)** (`executor/detail/planning_heuristics.cpp`,
  hatch `TINYLAMB_DISABLE_BULK_COUNT=1`). Once every residual is hoisted
  off the pair path (the 10-09 build-residual hoist) and the group key is
  one probe-side INT64/DATE column, a count-only fusion needs no per-pair
  work at all: each surviving bucket entry contributes exactly +1, so the
  build now produces a `FlatIntKeyMap<BulkCountValue>` (duplicate count +
  the most recently inserted row per key — the row the bucket chain's
  head would have filled a new group's representative from) and the probe
  collapses to one read-only `Find`, one group-map probe and one integer
  add per outer row. The per-pair scratch fills, flat-map probes and
  build-row dereferences disappear; `FlatIntKeyMap::Find` (probe without
  insert) was added for this. Clean interleaved Q13-only alternations: on
  460-481 ms vs off 483-524 ms (−5~12%). The remaining Q13 wall is the
  hoisted residual eval (1.5M × NOT LIKE over the build), the 906K-entry
  build itself, and the 150K representative Row copies.
- **Single-pread page reads** (historical implementation: retired `PagePool` in
  `page/page_pool.cpp` + `Page::DecodeDiskInPlace` in page.cpp/page.hpp; hatch
  `TINYLAMB_DISABLE_FAST_PAGE_READ=1` is a retired historical hatch. At the time, `ReadFrom` pread the page into a
  stack buffer and `DecodeDisk` then copied the 32 KiB body into the page
  object — one extra full body copy per page read, sitting next to the
  syscall in scan profiles. The fast path preads straight into the `Page`
  object and fixes the big-endian header scalars up in place. Layout
  contract: the members occupy the same leading offsets as the serialized
  header except that `type` is a full u64 on disk while the member is 1
  byte + 7 padding bytes, and `StoredChecksum` hashes bytes [0,24) ∪
  [32,40) ∪ raw body — so the in-place fixup must restore the exact
  write-time image (native-endian scalars, zeroed padding).
  **The first version hardcoded a 4-byte memset after `type`, but
  `sizeof(enum PageType) == 1`, so bytes [37,40) kept the BE type's high
  half and every clean page read failed its checksum —
  `the checkpoint persistency tests` caught it on the first run.** The
  memset length is now derived from the `type`/`checksum` member
  addresses. On the changed tree: page_pool 43/43, recovery_extra 20/20,
  recovery_manager 85/85, differential 15/15.
- **Hoisted per-group maps in the fast grouped emit**
  (`executor/relational.cpp`, no hatch). The fast emit loop built an
  `AggregateResultMap` (bucket allocation) and a finished-values vector
  per group; with Q11's 31,587 groups that dominated `project_ms`. Both
  are hoisted and re-filled per group (the map keys are the same
  aggregate nodes every iteration, so `insert_or_assign` reuses the
  buckets); the evaluator, the nodes and the three-valued semantics are
  unchanged. Q11 −5.9%.
- **Morsel-parallel membership fills** (`executor/detail/scan_filter.cpp`,
  hatch `TINYLAMB_DISABLE_PARALLEL_MEMBERSHIP=1`). The 10-09 direct-scan
  membership fill boxed one Row per member on one thread — Q22's 1.5M-row
  orders build cost ~90 ms of the filter phase. The fill now splits
  `BuildScanMorsels` chunks across up to 16 workers that collect raw int
  payloads, then merges into the pre-reserved `FlatIntSet` under the same
  distinct-bound guard, so the stale-stats fallback decision stays
  identical to the serial path (overflow verdict included). Fires only
  for the trivial single-table no-WHERE single-column shape at ≥65,536
  estimated rows and ≥4 morsels. Q22 −21.2%.
- **Measurement trap (cost half the session's signal):** running test
  suites (taskset 0-15) while benchmark passes (taskset 16-31) are in
  flight is NOT safe on this box — logical CPUs 16-23 are the SMT
  siblings of physical cores 0-7, so "disjoint" tasksets share physical
  cores and the load-average gate cannot see the overlap. ab2 measured
  −1.6% under exactly this overlap while single probes swung 3× (Q13 "on"
  1,317 ms polluted vs ~470 ms clean). Rule: during rounds the measuring
  session runs NOTHING — not even tests on the other cores. Also:
  rebuilding the benchmark binary mid-harness invalidates the set (ab1
  was discarded for this).
- **Where the remaining time is (after-state, ab3 after-side):** Q13
  (419 ms — orders scan ~95 ms + hoisted residual eval + 906K-entry build
  + 150K representative Row copies); Q9 (394 ms — SIP loads are the
  page-read/decode floor, then four small materializing joins); Q8/Q3/
  Q10/Q20's materializing join chains re-box the SIP-pruned fact stream
  2-7× while the typed fold proves the same volume aggregates at ~6
  ns/row — streaming/fusing the chain or late materialization is the
  structural lever; Q21 (225 ms — lineitem still scanned twice: the fused
  sibling aggregate and l1 share the SIP domain but not the scan); the
  ~70 ms grouped-emit machinery remainder in Q11/Q22. These are the same
  structural levers the 10-08/10-09 entries named; this session's
  micro-levers did not reach them, and 11 sessions of micro-levers have
  now yielded ~-70% cumulative without landing the 20% single-session
  target.

Reproduce (same binary both sides, hatches flip the levers):

```bash
BENCH_BASE=~/develop/tpchopt-1010/build/tinylamb_tpch_benchmark \
BENCH_AFTER=~/develop/tpchopt-1010/build/tinylamb_tpch_benchmark \
BASE_DISABLE="TINYLAMB_DISABLE_BULK_COUNT=1 TINYLAMB_DISABLE_FAST_PAGE_READ=1 TINYLAMB_DISABLE_PARALLEL_MEMBERSHIP=1" \
~/develop/tpch-perf-1010/harness.sh 8 tag
```

## 2026-10-09 — TPC-H SF=1: transitive key-filter propagation through join-key equality classes (Q9 partsupp 800K→63K, −31%), direct-scan membership fill (Q22 −45%), HAVING uncorrelated-subquery fold (Q11 −13%), build-side residual hoist + raw-count count-only fusions (Q13; hoist −45 ms paired) — two paired sets −11.3% (min-of-8) / −12.2% (min-of-6) pooled, all rows and all values identical; the ~20% target was NOT reached — tenth consecutive TPC-H session. TPC-C untouched (owned by the concurrent txn session).

- **Measurement headline:** interleaved paired passes, gold-restore per
  pass, `TINYLAMB_CHECKPOINT_SECONDS=0 TINYLAMB_SKIP_ANALYZE=1`,
  taskset 16-31, both sides the SAME snapshot binary with five env hatches
  flipping the levers (`BASE_DISABLE=TINYLAMB_DISABLE_TRANSITIVE_KEY_FILTER=1
  TINYLAMB_DISABLE_BUILD_RESIDUAL_HOIST=1 TINYLAMB_DISABLE_HAVING_FOLD=1
  TINYLAMB_DISABLE_ARENA_MEMBERSHIP=1 TINYLAMB_DISABLE_COUNT_STAR_FUSION=1`).
  Set ab4 (min-of-8, window load 2.6–7.2): **3,688.7 → 3,271.3 ms,
  −11.3%**; set ab5 (min-of-6, load 3.7–10.5, adds the raw-count fusion):
  **3,882.8 → 3,409.0 ms, −12.2%**; USER-time medians agree (ab5 11.39 →
  10.36 s, −9.0%). Change-certain anchors: Q9 586.0 → 401.5 (−31.5%) and
  Q22 270.7 → 148.8 (−45.0%) reproduced in both sets; consistent wins
  Q10/Q11/Q12/Q14/Q15/Q17/Q19 (−12…−18%), Q18 −8%, Q20/Q21/Q4/Q2 −5…−20%.
  The machine was co-tenant-loaded (sibling tinylamb txn session + an
  LSTable health sweep, load 30–70) for most of the session; only the
  quiet windows are recorded here.
- **Transitive key-filter propagation (the Q9 headline)**
  (`executor/detail/planning_heuristics.cpp`, BuildInput; hatch
  `TINYLAMB_DISABLE_TRANSITIVE_KEY_FILTER=1`). The SIP key-filter driver
  loop only considered *directly loaded* join partners, so a relation whose
  only filter source loads later went unpruned: Q9's partsupp (loaded 4th
  by size) has `ps_partkey = l_partkey` / `ps_suppkey = l_suppkey`, both
  referencing lineitem which loads 5th — it materialized all 800K rows
  (165 ms load) and then paid a 122 ms fused-join build over them. The fix
  builds a union-find over (relation, column) nodes from resolved
  two-source integer equality predicates — every such predicate is applied
  by the greedy join loop, so a class's columns are value-identical in the
  final result and pruning a not-yet-loaded member to a loaded member's
  domain only removes rows no surviving row could match; ambiguous
  pairings (a name resolving in both relations) never enter the classes.
  When no direct partner is loaded, the virtual-driver pass walks the
  partner column's class for a loaded member and applies the same
  soundness rules (type match, projection mapping, near-full-domain skip).
  Driver *selection* adds a coverage heuristic — distinct keys over the
  observed min/max span — because Q9's supplier (10K rows, full suppkey
  span, coverage 1.0) otherwise beat part (11K LIKE-filtered rows,
  coverage 0.056, prunes 95%) on the old "fewer driver rows" tiebreak.
  partsupp 800,000 → 63,184 rows; statement `scan_rows` 2,121,210 →
  1,384,394; the fused join's build moved to orders (222K).
- **Direct-scan membership fill (Q22)** (`executor/detail/scan_filter.cpp`,
  `TryCompilePrebuiltMembership`; hatch
  `TINYLAMB_DISABLE_ARENA_MEMBERSHIP=1`, name kept from the first
  attempt). A trivial uncorrelated membership subquery — one base-table
  source, no WHERE, one bare INT64/DATE column — executed the whole
  relational pipeline (Row boxing per member) inside filter compile:
  Q22's `c_custkey NOT IN (SELECT o_custkey FROM orders)` paid ~190 ms of
  filter phase for 1.5M members. The peel now reads the column straight
  through `BeginFullScan` with a one-column projection into the FlatIntSet.
  The set cannot grow, so the reserve upper-bounds the distinct keys:
  ANALYZE row count, with a running guard (`Size() >= reserve`) that
  rebuilds generically on the stale-stats case. An earlier variant looked
  the column up in the typed-fill `base_relation_arenas` instead — dead:
  single-consumer tables never get a published arena (the reusability
  gate), and building one for them re-runs the 2026-10-04 cross-query
  cache negative. Q22 270.7 → 148.8 ms; **FlatIntSet without a covering
  `Reserve` SEGVs in `Insert`** (build-once, no growth) — the fallback
  path must keep its `Reserve(members->TotalRows())`.
- **HAVING uncorrelated-subquery fold (Q11)**
  (`executor/relational.cpp`, grouped emit; hatch
  `TINYLAMB_DISABLE_HAVING_FOLD=1`). The scan-filter fold never reached
  HAVING, so every group re-probed its uncorrelated scalar through the
  cache: Q11's `HAVING sum(...) > (SELECT sum(...)) * 0.0001` = 31,587
  groups × AST-with-subquery walk (`project_ms` 84 ms). The fold runs once
  before the per-group emit under the same contract as
  `FoldRowIndependentSubqueries` (uncorrelated volatile-free nodes are
  statement-invariant; raising nodes keep their original form). Q11
  181.2 → 157.4 ms. The remaining ~70 ms of `project_ms` is the group-emit
  machinery itself (accumulator finish + scope + select-list eval per
  group) — the next structural lever there.
- **Build-side residual hoist (Q13)**
  (`planning_heuristics.cpp`, TryFusedGroupedJoin; hatch
  `TINYLAMB_DISABLE_BUILD_RESIDUAL_HOIST=1`). A residual conjunct loading
  only right-side cells (Q13's `o_comment NOT LIKE ...` under customer
  LEFT JOIN orders) is row-invariant on the probe side; the fused join now
  evaluates it once per build row into a keep-vector and drops failing
  rows from the build pointer list (throw-safe gate
  `ExpressionCannotThrowForPlanner`; compiled kFilter residuals cannot
  reference outer scope). **The first version pre-filtered via
  `TryParallelFilterRows` and was net-negative (+58 ms on Q13's join_ms):
  the filtered relation re-copies ~906K surviving rows, the same trap the
  2026-10-06 build-prefilter entry recorded.** The pointer-list version
  (no copy) measured −45 ms paired (496/510 → 452/462 ms, same window).
  Pooled effect on Q13 stayed inside window noise (ab5 showed Q13 +5.1%,
  its base/after mins landing in different load pockets; the paired
  isolation above is the reliable signal).
- **Raw-count count-only fusions** (`planning_heuristics.cpp`, hatch
  `TINYLAMB_DISABLE_COUNT_STAR_FUSION=1`). A fusion whose aggregates are
  all `COUNT(*)` — or all `COUNT(bare not-null column)` (kNotNull /
  kPrimaryKey constraint, no FILTER/ORDER BY inside the aggregate) —
  accumulates one `int64_t` per group instead of driving the accumulator
  machinery: no per-pair `Value(1)` boxing, no per-group state
  construction, integer-add merge. The two shapes differ on unmatched LEFT
  rows: COUNT(*) counts the null-extended row (+1), COUNT(not-null column)
  counts nothing (+0). Verified value-identical on Q13 (full result diff
  vs all-hatches-off base).
- **Correctness:** all 22 queries row-identical in every pass of all
  three paired sets (ab3, ab4, ab5). Full value-level check: all 22
  queries through the `tinylamb` CLI on gold copies, after vs
  all-hatches-off base — **19,689 output lines identical after rounding
  floats to 4 decimals** (the raw diff is the known last-ULP sum-order
  jitter of parallel sums). Suites on the merged tree: differential 15/15,
  query 178/178, relational_extra 3/3, sql_engine_tpch 8/8,
  sql_subquery_shapes_coverage 11/11, executor_feature 91/91,
  join_reduction 12/12, expression_eval_coverage 8/8. clang-format
  applied to the three touched files.
- **Concurrent-session protocol:** the txn/recovery lane
  (recovery/, transaction/, query/sql_engine.cpp, benchmark/tpcc_*) was
  owned by a sibling session throughout (its round-14 TPC-C work + a
  main-tree `relational.cpp` one-liner at 05:35 and a mid-flight
  `Row::Count()` rename touching `scan_filter.cpp`/`type/row.hpp` at
  08:33/08:48). All work ran in an rsync snapshot
  (`~/develop/tpchopt-1009`, clang RelWithDebInfo); merge-back re-applied
  my hunks onto the sibling's latest scan_filter.cpp / relational.cpp
  (both files compile and pass the suites above in the snapshot with the
  sibling's current `type/row.hpp`).
- **Where the remaining time is (after-state):** Q13 (428 ms — orders scan
  ~95 ms + fused pair loop ~210 ms at ~230 ns/pair + derived
  materialization ~29 ms); Q9 (401 ms — lineitem 889K and orders 222K SIP
  loads are the page-read/decode floor, then four small materializing
  joins ~30 ms each); Q11/Q22 (~70 ms `project_ms` each = the grouped
  emit machinery); Q21 (280 ms — the EXISTS/NOT EXISTS pair still builds
  lineitem twice; the canonical-layout sibling share from the 2026-10-08
  note remains unbuilt).

Reproduce (same binary both sides, hatches flip the levers):

```bash
BENCH_BASE=~/develop/tpchopt-1009/build/tinylamb_tpch_benchmark \
BENCH_AFTER=~/develop/tpchopt-1009/build/tinylamb_tpch_benchmark \
~/develop/tpch-perf-1009/harness.sh 6 tag   # BASE_DISABLE carries the 5 hatches
```

## 2026-10-08 — TPC-H SF=1: correlation-domain pruning for multi-source correlated builds (Q2 −80%+), single-LIKE pair-loop specialization, flat membership sets, fused-join single-int group keys (three paired sets −14.3% / −9.9% / −6.7% min-of-N pooled under a loaded machine; the ~20% target was NOT reached — ninth consecutive TPC-H session)

- **Q2 lever (the headline): correlation-domain pruning for MULTI-source
  correlated builds** (`executor/detail/subquery_runtime.cpp`). The shape
  `ps_supplycost = (SELECT min(ps_supplycost) FROM partsupp, supplier,
  nation, region WHERE p_partkey = ps_partkey AND ...)` builds its
  `CorrelatedIndex` through `BuildInput`, which re-executed the whole
  4-table join once per statement — ~800K partsupp rows materialized inside
  the filter phase (Q2 filter_ms ≈ 348 ms; callgrind showed memset+memcpy
  dominating the statement). The multi-source build branch now: (1) erases
  any `table_key_filters` entries owned by the subquery statement, (2) finds
  the first correlation equality (`local col = outer col`, local resolving
  in exactly one base-table source via alias-qualified schema peek), and
  (3) when the outer relation is registered (`ScopedCorrelatedOuter` — the
  same soundness contract the single-source domain filter uses), extracts
  the outer key domain with the existing `CorrelationDomainFilter` and
  stashes it as a `TableKeyFilter` (owner = the subquery statement) so
  `BuildInput`'s own scan of the correlation table rejects foreign keys
  pre-decode: 800K → ~16K rows. The cache entry records
  `outer_filter_relation/serial`, so a probe from any other context rebuilds
  (same reuse guard the single-source path applies); self-joined correlation
  tables are not stashed (one column's domain cannot prune both sides); the
  shared `TINYLAMB_DISABLE_CORRELATED_DOMAIN_FILTER=1` hatch disables the
  new path too (the stash routes through the same filter builder). Q2 wall
  398.8 / 387.3 / 370.6 → 81.8 / 68.7 / 50.3 ms (min-of-5/5/4 across the
  three sets; filter_ms 348 → 16 ms single pass) — ≈ −8 points of the suite
  and the change-certain anchor.
- **Single-`col [NOT] LIKE 'const'` pair-loop specialization**
  (`executor/detail/planning_heuristics.cpp`): a 3-instruction residual
  program (kLoadColumn / kLoadConstant / kBinaryVarchar(kLike|kNotLike),
  constant collation zero) classifies into a direct predicate — the fused
  join's pair loop reads the cell and calls the segment matcher, skipping
  the interpreter round-trip and `TryEvaluateBinary`'s dispatch chain. NULL
  or collated cells fall back to the program paths, mirroring the fast
  slot's refusal contract (the canonical verdict for those inputs is
  unchanged). Q13 join_ms 301 → 258 ms isolated; Q13 in-suite
  −3.1 / −3.8 / −11.8% across the sets.
- **Flat membership sets** (`executor/detail/scan_filter.{hpp,cpp}` +
  `FlatIntSet` in `executor/detail/flat_int_key_map.hpp`): the
  `col [NOT] IN (uncorrelated subquery)` prebuild now backs its member set
  with an open-addressing build-once int table (no tombstones, no growth)
  instead of `unordered_set<Value>` — the peel is restricted to INT64/DATE
  domains whose type and unsigned tag the probe statically pins, so the raw
  int payload is the exact key (DATE day counts included). Q22's 950K-row
  orders build and Q20's 800K partsupp build drop the per-element node
  allocation; the runtime per-row membership build (`uncorrelated_membership
  _by_node`) is untouched and still node-based.
- **Fused-join single-int group keys** (`planning_heuristics.cpp`): when the
  fusion groups by exactly one plain INT64 (non-unsigned) or DATE column
  (Q13's `c_custkey`), per-worker accumulation probes a per-worker
  `FlatIntKeyMap<size_t>` with the raw cell instead of hashing a canonical
  Value vector per pair. NULL keys keep the generic map (which groups
  NULLs), the two key spaces are disjoint, only the group insert pays the
  canonical-key construction, and the stored group key row matches the
  generic form so the post-join merge dedups unchanged.
- **Measurement:** interleaved paired passes on the gold SF=1 fixture
  (`~/develop/tpch-perf-1008/harness.sh`, fresh gold copy per pass,
  `TINYLAMB_CHECKPOINT_SECONDS=0 TINYLAMB_SKIP_ANALYZE=1`, taskset 16-31),
  base = pristine pre-session tree binary, after = this stack, alternating
  pass order, min-of-N per query. The machine never went quiet: the
  sibling session's libfuzzer campaign (load 7–16) ran through set 1
  (min-of-4: **3,870.6 → 3,315.6 ms, −14.3%**), then its ctest sweep +
  `ironlamb-tpch-bench --sf1` through sets 2–3 (min-of-4: 4,290.3 →
  4,000.8, −6.7%; min-of-5: 4,172.0 → 3,759.8, **−9.9%**). Rows identical
  on all 22 queries in every pass of all three sets. Reliable per-query
  signal: Q2 −79.5/−82.3/−86.4% (all three sets) and Q13
  −3.1/−3.8/−11.8%; the swing regressions (Q15 +30.3%, Q20 +11.1%,
  Q18 +9.6% in set 3; Q1 +17.4% in set 2) sit on untouched code paths and
  inside the co-tenant window spread — single-table queries moved −13/+30%
  between sets with no code change touching them.
- **Values:** all 22 queries byte-identical to the pre-session binary after
  rounding floats to 4 decimals (19,689 output lines; the raw diff shows
  only the known Q9 last-ULP sum-order jitter, reproduced base-vs-base on
  fresh copies).
- **Tests:** executor 198/198, query 178/178, differential 15/15,
  sql_engine_tpch 8/8, sql_subquery_shapes 10/10, flat_int_key_map 3/3,
  expression_eval coverage+sweep 8/3, join_reduction 12/12,
  late_materialization 2/2, analytical_features 29/29 — on the merged
  tree; clang-tidy clean on subquery_runtime.cpp; clang-format applied.
- **Concurrent-session protocol:** the recovery lane (recovery/,
  index/) was owned by a sibling session throughout (recovery_manager.cpp
  edited at session start; fuzzer campaign validation). `subquery_runtime.
  {cpp,hpp}` and `flat_int_key_map.hpp` were ALSO edited mid-session by the
  sibling (sibling-EXISTS build sharing + a `Prefetch` empty-map guard):
  merged 3-way with `git merge-file` (their regions taken verbatim — all
  three conflicts sat inside their exists-sharing restructure), plus the
  header they added fields to taken wholesale. Merged tree builds warning-
  clean and passes the suites above; one merge artifact
  (`index->int_rows.end()` left next to their `exist_rows.begin()`) was
  caught by the main-tree build and fixed before merge-back.
- **Where the remaining time is:** Q9 (~526 ms; 4-hop materializing join
  chain ahead of the fused grouped join — scan 247 + join 198 + the
  unattributed materialization; the known derived-table flattening hatch is
  1.7× slower pending bridge join-order quality) is the next structural
  lever; Q13's residual loop is now ~220 ns/pair (fill + direct LIKE +
  flat-key accumulate — mostly floor); Q22's filter still pays the
  membership-build execution (~orders scan + flat set) inside the filter
  phase; Q18/Q21's fused paths are within noise of their 10-07 state.

Historical session command (note: `harness.sh`, the session-local binaries, and `/tmp` fixtures are not committed in this repository; to run the current binary standalone, build `tinylamb_tpch_benchmark` and invoke `./build/tinylamb_tpch_benchmark <db-prefix> --scale-factor 1 --data-dir <dir>`):

```bash
BENCH_BASE=.../tpch-perf-1008/bin-base/tinylamb_tpch_benchmark \
BENCH_AFTER=.../tpch-perf-1008/tinylamb_tpch_benchmark.after2 \
~/develop/tpch-perf-1008/harness.sh 4 tag
```

## 2026-10-07 — TPC-H SF=1: relational route becomes the grouped-route default
(route-agnostic audit completed) + fused grouped join LEFT-join row-loss fix +
uncorrelated membership peel + VARCHAR/DATE compare fast interpreter (suite
−6.0% min-of-4 pooled, all 22 rows identical; the ~20% target was NOT reached
— eighth consecutive TPC-H session; a correlated-scalar pre-aggregation peel
was built, measured net-negative for Q2 as shipped, and left opt-in)

- **Route flip (the headline lever).** The 2026-10-06 route decision record
  left the flip "unblocked but pending a route-agnostic test audit". This
  session ran the audit: the full ctest suite (3802 tests) under
  `TINYLAMB_GROUPED_ROUTE=relational` came back 3797/3799, with the two
  failures decomposed below. The default in `query/sql_engine.cpp` now
  prefers the relational route; `TINYLAMB_GROUPED_ROUTE=cascades` restores
  the old Cascades-first order. Quiet-machine directional passes:
  Cascades-first 5,538 ms vs relational 4,911 ms (−11.3%, single cold passes,
  taskset 16-31). The two shape-pin tests that previously skipped under the
  hatch env (`CascadesRulesCoverageTest.GroupedSqlSelectsHashAndStreamAlternatives`,
  `SqlEngineCoverageTest.NullableUniqueDoesNotProveGroupDependency`) now skip
  unless the cascades hatch is set — under the flip their EXPLAIN pins only
  hold there.
- **Route-attributable audit failure, root-fixed:**
  `SqlJoinFuzzer.SeededJoinsMatchMirror` seed 4 lost one null-extended row
  through `LEFT JOIN ... ON f.k = d.k AND d.tag = 'yy'` when every bucket
  pair for an outer row was residual-rejected. Root cause: all three
  `TryFusedGroupedJoin` probe loops (integer/composite/string keys) set
  `matched = true` on bucket entry, BEFORE the residual verdict — a
  residual-rejected pair is not a match, so `unmatched_left` never fired and
  the outer row silently vanished from fused aggregates (`COUNT(*)` lost the
  row; row-level SELECT was correct because the plain LEFT join path was
  fine). `process_pair` now returns whether the pair accumulated, and
  `matched` ORs that in. The same fusion runs under the old default (it is
  shared code), so the fix benefits both routes.
- **Prebuilt membership peel** (`executor/detail/scan_filter.cpp`,
  `TINYLAMB_DISABLE_PREBUILT_MEMBERSHIP=1` restores the old path):
  `col [NOT] IN (uncorrelated single-column subquery)` compiles, at
  filter-compile time, to one immutable `unordered_set<Value>` built through
  the runtime's own uncorrelated-execution cache — the conjunct leaves the
  residual entirely (matching the 3VL exactly: NULL members, NULL probes,
  and the decisive empty set). Compile-time env plumbing
  (`FilterCompileEnv`) reaches the LoadSource, FilterRelation and
  FinishQuery filter sites. Q22 wall 341 → 252 ms (quiet single pass);
  min-of-4 pooled −4.8%. Honest decomposition: the previous "serial
  contextual filter" cost was mostly the orders membership BUILD (same
  execution either way), not per-row dispatch — the runtime already only
  probed the ~19K rows that survived the leading simple compares, so the
  parallel-filter win is modest, not the −100–150 ms the 2026-10-06 entry
  estimated.
- **kBinaryVarchar / kBinaryDate in the boxing-free interpreter**
  (`expression/bytecode.cpp`): `FastSlot` carries a string_view (collated
  strings never enter it; they stay canonical), and the two opcodes delegate
  to the same `TryEvaluateBinary` the canonical VM calls, so compare/LIKE
  semantics are instruction-for-instruction identical. Differential runs
  both evaluators on every compiled cell as before.
- **Negative result (measured, kept opt-in):
  `PrebuiltScalarComparePredicate`** (`TINYLAMB_ENABLE_PREBUILT_SCALAR=1`
  enables): `col op (correlated scalar min/max/count/sum/avg subquery)` with
  exactly one INT64/DATE correlation equality peels to a key->value map by
  executing the subquery rewritten as GROUP BY correlation column. The peel
  is semantically correct (executor tests pin the three-valued edge cases)
  and kills the per-key correlated applies (Q2 probes 561 → 0), but the
  grouped rewrite re-pays the 4-table join the correlated index had already
  materialized once, so Q2 measured +170 ms net as shipped (589 vs ~420 ms)
  — the correlated-apply machinery beats one extra full grouped execution
  until the build can share the statement's own join. Default OFF.
- **Measurement:** interleaved paired passes on the gold SF=1 fixture
  (`~/develop/tpch-perf-1006/harness.sh`, fresh gold copy per pass,
  `TINYLAMB_CHECKPOINT_SECONDS=0 TINYLAMB_SKIP_ANALYZE=1`, taskset 16-31),
  base = pre-session binary (Cascades default), after = this stack,
  alternating pass order, min-of-4 per query under co-tenant load 3–20:
  **3,997.9 → 3,757.2 ms (−6.0%)**, all 22 row counts identical in all 8
  passes. Reliable per-query wins: Q3 −43.5%, Q19 −24.1%, Q16 −19.1%,
  Q8 −14.4%, Q20 −13.3%, Q12 −8.8%, Q14 −9.4%, Q4 −10.2%, Q22 −4.8%;
  Q7/Q11/Q15 "+9–10%" swings sit inside their ±40% round-to-round spread
  (co-tenant noise). A quiet single cold pass of the merged tree totals
  3,987 ms vs the base binary's 5,538 ms — the min-of-N protocol erases the
  base's cold-page-in penalty and is the number of record.
- **Not this session's failures:** `RecoveryExtraTest.
  PartialLoserUndoThenAnchorRestoreKeepsIndexConsistent` fails identically
  without the route hatch (pre-existing on the working tree; the concurrent
  session owns the recovery lane and was editing recovery_manager.cpp
  during this session), and `SqlStatementSweepTest.ErrorTable`'s
  `TRUNCATE TABLE tiny` expectation went stale when the concurrent session's
  TRUNCATE support landed (the statement no longer raises). Both are outside
  this session's files.
- **Concurrent-session protocol note:** the tree was edited throughout by a
  second session (MERGE INTO in query/, recovery/page fixes). All executor /
  expression work ran in an rsync snapshot (`~/develop/tpchopt-1007`,
  clang, RelWithDebInfo) and merged back file-by-file after mtime checks;
  `query/sql_engine.cpp` was re-applied as a hunk, not copied. A GCC-only
  designated-initializer order warning in transaction_manager.cpp was fixed
  in the snapshot only (clang does not flag it; left for the owning lane).

Historical session command (note: `harness.sh` and the session-local binaries are not committed in this repository):

```bash
BENCH_BASE=.../pre-session/tinylamb_tpch_benchmark \
BENCH_AFTER=.../tpchopt-1007/build/tinylamb_tpch_benchmark \
~/develop/tpch-perf-1006/harness.sh 4 tag
# cascades escape hatch for the old default:
TINYLAMB_GROUPED_ROUTE=cascades <benchmark> ...
```


Measurements of tinylamb's bundled TPC-C and TPC-H drivers. These are
engineering numbers, not audited TPC results (no think/keying time, no
auditor, no 2-hour TPC-C window, no TPC-H power/throughput mix).

## 2026-10-06 (2nd session) — TPC-H SF=1: row-independent subquery fold at filter-compile time + typed byte-prefix `substr(...) IN` peel + same-table-only cache snapshot (suite −13.2% min-of-8 pooled, per-query rows identical in all 22 passes; Q22 −44% reproduced in all four A/B sets; the ~20% target was NOT reached — seventh consecutive TPC-H session; a fused-join build-residual prefilter was measured and reverted)

- **Changes (all default-on in `executor/detail/scan_filter.cpp`, each with
  an env hatch; measured as one paired set):**
  1. **`FoldRowIndependentSubqueries`** (`TINYLAMB_DISABLE_SUBQUERY_FOLD=1`
     restores the old path): `LoadSource` and `FilterRelation` fold every
     uncorrelated, volatile-free scalar and EXISTS subquery in scan
     predicates to the constant one probe returns, before
     `CompileScanFilter`. The value is row-invariant by the same contract
     the per-row caches rely on (`uncorrelated_scalar_by_node` /
     `uncorrelated_membership_by_node`); a node whose evaluation raises
     keeps its original form, so per-row error behavior — including
     conjunct-tolerant suppression — is unchanged. Correlated nodes never
     fold (`ContainsOnlyUncorrelatedQueries` gate). Q22's
     `c_acctbal > (SELECT avg(c_acctbal) ...)` becomes a typed double
     compare; its 61,128 per-row scalar probes drop to ~19K membership
     probes. Q2's `ps_supplycost = (SELECT min(...))` stays per-row (its
     subquery references outer `p_partkey` — correlated, correctly not
     folded).
  2. **`PrefixInPredicate`** (`TINYLAMB_DISABLE_PREFIX_IN=1`):
     `substr(col, 1, k) IN (c1..cn)` compiles to a byte-prefix membership
     test in the simple-predicate family (evaluated by `MatchScanFilter`,
     `MatchScanFilterWorker`, and inside OR branches). Soundness: every
     prefix must be plain ASCII — a leading multi-byte code point can then
     never match, and behind an ASCII first byte one code point is one
     byte, so the byte-prefix verdict equals the AST code-point substr
     verdict for every input, NULL and short strings included. Start
     offsets ≠ 1, non-int constants, mixed prefix lengths, and multi-byte
     prefixes stay on the residual path. Q22's 7-country filter leaves the
     residual entirely (filter_ms 349 → 241 ms).
  3. **Cached-relation snapshot narrowed to same-table re-entrancy** (no
     hatch; pure guard narrowing): the cache-hit filter path snapshotted
     the whole cached relation whenever any residual contained a query;
     only queries that re-enter `LoadSource` *for the same cache_key*
     break a spill-file read position. `ContainsReentrantQueryIn` checks
     `CountStatementTables` of each subquery against `source.table`, so an
     uncorrelated membership probe over *another* table (Q22's
     `c_custkey NOT IN (SELECT o_custkey FROM orders)`) no longer forces a
     150K-row copy per scan (filter_ms 241 → 200 ms, Q22 −15 ms).
- **Negative result (measured, reverted):** pushing build-only fused-join
  ON-residuals into a pre-build filter (`TryFusedGroupedJoin`). The
  mechanics worked (`[fusion] build prefilter: 1 conjuncts, 915657 ->
  905814 rows`) but Q13's `o_comment NOT LIKE '%special%requests%'`
  passes ~99% of orders, so the extra full shard-copy pass cost ~+190 ms
  against ~90 ms of per-pair residual it removed. Q13's real lever is a
  cheaper per-pair predicate (kLike in the boxing-free VM) or an
  earlier-pruning ON plan, not relocation.
- **Measurement:** interleaved paired passes on the gold SF=1 fixture
  (`~/develop/tpch-perf-1006`, fresh gold copy per pass,
  `TINYLAMB_CHECKPOINT_SECONDS=0 TINYLAMB_SKIP_ANALYZE=1`, taskset 16-31),
  same binary both sides with the env hatches flipping the levers,
  alternating pass order per round. Four A/B sets (3+3+3+2 rounds, 11
  rounds per side) under co-tenant load 4–40 (the second session's TPC-C
  soak was running throughout): set deltas −6.8 / −3.6 / −13.8 / −10.3%
  tracking window load; pooled **min-of-8 per query: 4,285.7 → 3,718.5 ms
  (−13.2%)**, all 22 queries improved, row counts identical in all 22
  passes. The change-certain anchor is Q22: −39.2 / −37.0 / −44.1 / −44.0%
  across the four sets (416 → 233 ms, ≈ −4 points of the suite);
  single-round deltas on untouched queries (Q13 −0.2%, Q7 +0.5%, Q5 −0.2%
  in the quiet-window set) bound the window bias — the headline −13%
  includes a favorable-window component the pooled mins cannot fully
  remove. Single-query sanity along the way: Q22 411.7 → 281 → 263 ms as
  the three levers landed (TPCH_PROFILE: filter_ms 441 → 349 → 241 → 200).
- **Tests:** executor 195/195 (4 new: scalar fold, membership+EXISTS fold,
  correlated-stays-per-row, prefix-IN peel vs substr verdicts incl.
  multi-byte/NULL/short), differential 15/15, sql_engine_tpch 8/8, query
  175/175.
- **Where the remaining time is (updated):**
  - **Q22 (233 ms)**: filter_ms ~200 of it — the residual NOT-IN
    membership probes (19K rows) still pay contextual `TryEvaluate`
    dispatch per row, and the whole filter stays serial because the
    residual bytecode cannot compile kQueryExp. The sketched-but-unbuilt
    lever is a prebuilt-cache worker mode: fold/prebuild all row-side
    caches at compile time, make the hit-path counters atomic, and let
    `TryParallelFilterRows` run the contextual `MatchScanFilter` in
    workers with per-row defer on raise (est. −100–150 ms here, and it
    would generalize to Q2/Q17-class filters).
  - **Q2 (~340 ms)**: 561 correlated-apply executions of the 4-table min
    subquery, ~0.5 ms each behind per-key string-keyed cache probes. The
    structural fix is the classic min-correlated-subquery →
    pre-aggregated semi-join rewrite (planner project, executor lane).
  - **Q13 (~430 ms)**: 915K per-pair ON-residual LIKE evaluations in the
    fused LEFT join (99% pass rate) — per-pair cost is VM dispatch, not
    the LIKE matcher (already a memcmp/memchr segment scan).
  - **Q9 (~490 ms)**: unchanged diagnosis — 4-hop materializing join
    chain ahead of the fused grouped join.

Historical session command (base = the same binary with both hatches set; note: `harness.sh` is not committed in this repository):

```bash
BENCH_BASE=.../build/tinylamb_tpch_benchmark \
BENCH_AFTER=.../build/tinylamb_tpch_benchmark \
BASE_DISABLE="TINYLAMB_DISABLE_SUBQUERY_FOLD=1 TINYLAMB_DISABLE_PREFIX_IN=1" \
~/develop/tpch-perf-1006/harness.sh 3 tag
```

## 2026-10-06 — OR-branch common-equijoin edges in the relational planner (TPC-DS relational route 48.0s → 7.26s, back at parity with the Cascades default 7.07s; TPC-H route A/B on the same gold DB: relational 12.9s vs default 20.8s with Q3 4.0s → 0.26s and Q19 3.9s → 0.31s)

- **Change:** `SynthesizeDisjunctEqualityPredicates`
  (`executor/detail/planning_heuristics.cpp`) turns every `col = col`
  equality implied by ALL branches of a deterministic disjunction into a
  synthetic two-source equi-join predicate. The disjunction implies the
  equality, so the pairs feed the greedy connectivity graph, the runtime
  key-filter (SIP) loop and the per-step `EqualityKeys` hash extraction
  soundly; the original disjunction stays as residual and re-verifies every
  matched pair. TPC-DS q13 (`ss_hdemo_sk = hd_demo_sk` /
  `cd_demo_sk = ss_cdemo_sk` shared by all 3 OR branches) stops degrading to
  nested loops under `TINYLAMB_GROUPED_ROUTE=relational`.
- **Measurement:** TPC-DS SF=1 in-process fixture, single runs (co-tenant
  load), `TINYLAMB_SKIP_ANALYZE=1 TINYLAMB_CHECKPOINT_SECONDS=0`, all 94
  queries row-count identical on both routes and consistent with history.
  TPC-H SF=1 on the same gold DB (loaded 2026-10-06 from the pinned
  `/tmp/tpch-gold/sf1.db.tpch-data` .tbl dump), both routes sequential —
  not interleaved pairs, so treat deltas as directional; per-query rows
  matched across routes on all 22 queries.
- **Route decision record:** with q13 no longer a relational-route blocker,
  the grouped-route default (Cascades-first) is TPC-H-unfavorable (−38%
  suite) while TPC-DS is at parity. Flipping the default needs a full ctest
  pass under `TINYLAMB_GROUPED_ROUTE=relational` plus a per-query audit of
  where the Cascades route still wins (2026-10-06 ctest-under-hatch note).

## 2026-10-05 — TPC-H SF=1: parallel relation-filter lowered to 32K rows (+ deterministic chunk rotation), page-read zero-scan pre-check (suite −3.0% min-of-4; the ~20% target was NOT reached — sixth consecutive TPC-H session; entry records two landed executor/page fixes plus a recalibrated map of where the remaining wall time sits)

- **Changes (both default-on, measured as one paired set):**
  1. `TryParallelFilterRows` (executor/detail/scan_filter.cpp): the
     relation-filter path refused to parallelize below **262,144 rows** and
     scaled workers at rows/65,536, so every base relation in the
     32K–262K band (part 200K, customer 150K — the LHS of most TPC-H
     joins/filters) ran its post-cache filter **serially**. Threshold →
     32,768, workers → rows/8,192. The per-chunk atomic counter also handed
     chunks to whichever worker grabbed them, so filter output row order
     changed run to run; chunks are now **static rotation** (worker w takes
     chunks w, w+W, …), the same determinism fix the parallel table scan
     got in 2026-10-01 — shard contents become a pure function of the
     input, which FP-sensitive aggregates read as exact bits.
  2. Historical `PagePool::ReadFrom` in the retired `page/page_pool.cpp` paid a full
     256 KiB `all_of` zero-scan before decode (fresh-sparse-region
     detection). A page whose 48-byte header holds any non-zero byte cannot
     be all-zero, and every readable page carries a non-zero magic there —
     the full scan now runs only for the (rare) zero-header case.
     Classification semantics unchanged (torn/corrupt/free-page paths
     identical).
- **Measurement:** interleaved paired passes on the gold SF=1 fixture
  (`~/develop/tpch-perf-1005`, fresh dir copy per pass,
  `TINYLAMB_CHECKPOINT_SECONDS=0 TINYLAMB_SKIP_ANALYZE=1`, taskset 16-31,
  both binaries built back-to-back from one tree differing only in the two
  hunks). min-of-4 per query, load mostly 2–17: suite total
  **4,763 → 4,619 ms (−3.0%)**, all 22 row counts identical in all 8 passes.
  Per-query: Q13 −12.1% (495→439 ms), Q19 −8.9%, Q22 −7.9%, Q20 −7.8%,
  Q8 −7.2%, Q11 −6.9%, Q16 −5.3%, Q14 −5.1%, Q18 −4.0%, Q21 −3.2%;
  single-table scans (Q1/Q6/Q15/Q17) within ±6% noise, as expected — they
  never touch the relation-filter path. Tests on the merged tree:
  differential 15/15, executor 191/191, page_pool 42/42, sql_engine_tpch
  8/8, query 175/175.
- **Where the remaining time actually is (phase-level, this session's
  profiling):**
  - **Q22/Q2 are Drain-bound, not prepare-bound.** Q22 wall ≈ 674 ms of
    which `SqlEngine::Execute` is ~85 ms and `QueryResult::Drain()` (the
    actual parallel execution) is ~590 ms; a second execution in the same
    process replans in 0.1 ms via the compiled-plan cache but still pays
    the full Drain. The benchmark runs each query once per process, so
    plan-cache wins are invisible to it by construction.
  - **Q22's customer filter is still serial**: its WHERE carries scalar/
    membership subqueries, `CompileWorkerFilter` returns incomplete
    programs, and the whole 150K-row pipeline falls back to the contextual
    per-row evaluator (61K uncorrelated memo hits are cheap; the AST walk
    around them is not). The next targeted lever is eager constant-folding
    of *uncorrelated* subqueries at scan-filter compile time (sound: same
    statement, same snapshot ⇒ one value), which would also make the filter
    worker-parallelizable. Est. −1.5–2.5% suite.
  - **Page-in is a per-pass tax**: every pass is a fresh process with a
    cold pool, so every touched page pays pread → stack buffer → `all_of`
    (now skipped) → `DecodeDisk` body copy → CRC. The body copy is the next
    chunk (pread directly into `Page::body` kills one 256 KiB memcpy per
    page); CRC verification stays (correctness contract).
  - **Every pass also replays ~1.2 GB of retained WAL at open** (recycle
    floor pinned by the oldest dirty-page recLSN) — excluded from per-query
    times but it inflates every pass and every user-time pairing by
    seconds. Recovery/txn lane.
- **Traps hit this session (all cost real time; recorded so the next
  session skips them):**
  - **The machine's clock jumped mid-session** (ninja: "manifest still
    dirty … system time is not set"; file mtimes in the future). An
    incremental rebuild across the jump silently linked a **stale
    benchmark object**, and a "clean" A/B then compared an instrumented
    binary against a non-instrumented one, reporting −36.9% — an artifact
    of min(cold,warm) extraction vs a single cold run. Rule: after any
    clock anomaly, `touch` the touched sources and verify the artifact
    (e.g. TPCH_PROFILE line count per pass) before believing an A/B.
  - **Do not hand-inject objects into `.a` archives** (ar r + relink) in a
    tree another session is editing: the SEGV that results
    (ExecutionRuntime field at offset 0x7d) costs an hour. Use a properly
    configured scratch build dir; copying `build/` across paths does NOT
    reconfigure (CMakeCache holds absolute paths).
  - Whole-process perf profiles of one-query runs are dominated by
    WAL-replay-at-open; phase slicing needs `perf report --time a,b`
    (relative seconds, comma) — and the driver must skip close
    (checkpoint flush) or the slice catches the checkpoint instead of the
    query.
- TPC-C was not touched this session (a concurrent session owns the
  page/txn lane; this session's page_pool.cpp hunk is confined to the
  read path and predates no conflict).

Historical session command (note: `harness.sh` and the session-local binaries are not committed in this repository):

```bash
BENCH_BASE=.../bin-base2/tinylamb_tpch_benchmark \
BENCH_AFTER=.../bin-after2/tinylamb_tpch_benchmark \
~/develop/tpch-perf-1005/harness.sh 4 tag
```

## 2026-10-02 20:45 JST — TPC-H SF=1 verification snapshot

- Current uncommitted working tree after the full unit/integration test run.
  AMD Ryzen 9 9950X3D, 32 logical CPUs; Clang, RelWithDebInfo, system
  allocator, LTO off. No CPU affinity or cache eviction; host 1-minute load
  was 3.57–4.29 during the three measured runs.
- Fresh database loaded from the existing SF=1 DBGEN fixture
  (`/tmp/tltpch.tpch-data`, pinned DBGEN commit
  `32f1c1b92d1664dba542e927d23d86ffa57aa253`): 6,001,215 lineitem rows.
  Initial load **26.917 s**, ANALYZE **6.919 s**; initial Q1–Q22 run excluded
  from the three-run summary.
- Each measured round is a fresh process using `--reuse-database`, with
  ANALYZE enabled. The **sum of Q1–Q22 elapsed times** was
  **13.493 / 13.846 / 13.816 s**; median **13.816 s**.
  These query times include planning and result draining, but exclude
  database open, ANALYZE and shutdown. This is a snapshot, not a paired
  performance comparison against the earlier optimization measurements.
- All 22 queries succeeded in all four runs; per-query row counts matched
  across runs (row-count consistency, not a separate result-value oracle).
- Raw plans, timings, host load, binary SHA-256, tracked working-tree diff,
  metadata and machine-readable results are saved locally under
  `build/benchmarks/tpch-20261002-2045/` (ignored build output).

Reproduce by first loading a fresh SF=1 database at `<db-prefix>` (omit `--reuse-database` on the initial load; the original session used DBGEN data in `/tmp/tltpch.tpch-data`, DB prefix `/tmp/tinylamb-tpch-20261002-2045`, and local ignored logs under `build/benchmarks/tpch-20261002-2045/`):

```bash
cmake --build build -j8 --target tinylamb_tpch_benchmark
./build/tinylamb_tpch_benchmark /tmp/tinylamb-tpch-20261002-2045 \
  --scale-factor 1 --data-dir /tmp/tltpch.tpch-data --reuse-database
```

| Query | Median ms (3 runs) | Rows |
| --- | ---: | ---: |
| Q1 | 293.028 | 4 |
| Q2 | 436.416 | 100 |
| Q3 | 1911.420 | 10 |
| Q4 | 286.934 | 5 |
| Q5 | 424.216 | 5 |
| Q6 | 162.705 | 1 |
| Q7 | 632.148 | 4 |
| Q8 | 403.152 | 5 |
| Q9 | 2317.390 | 175 |
| Q10 | 490.316 | 20 |
| Q11 | 265.983 | 741 |
| Q12 | 276.324 | 2 |
| Q13 | 682.931 | 42 |
| Q14 | 318.427 | 1 |
| Q15 | 201.044 | 1 |
| Q16 | 264.699 | 18,331 |
| Q17 | 239.530 | 1 |
| Q18 | 946.042 | 100 |
| Q19 | 293.181 | 1 |
| Q20 | 284.258 | 164 |
| Q21 | 1919.710 | 100 |
| Q22 | 698.606 | 7 |

## 2026-10-02 — TPC-DS SF=1 (94q): grouping-set branches stop re-executing CTE bodies (snapshot A/B −14% suite under co-tenant load; q5 −66%, q82 582→37 ms, q80 487→148 ms)

- **Root cause:** the visitor's GROUPING SETS / ROLLUP / CUBE expansion
  (`grouping_sets_to_union`) copies the whole statement — WITH clauses
  included — onto every UNION ALL branch. Relational-route execution re-ran
  each CTE body once per branch (`ExecuteQuery` re-executes a branch's own
  WITH entries over the inherited `ctes` map), and the head copy re-ran them
  once more. q5 evidence: `scan_rows=474,472` ≈ 4 body passes (3 CTE bodies
  ≈ 118k rows); ROLLUP arity A/B showed near-linear cost (1 branch 0.15 s →
  3 branches 0.50 s user).
- **Fix:** branches drop their WITH copies (`SelectStatement::ClearWithQueries`,
  both the plain and the window×grouping-sets expansion); the owning
  statement keeps the declarations and branch references resolve through the
  inherited CTE map. The UNION ALL fold clears the head copy too
  (`head.ClearWithQueries()`). Post-fix q5 `scan_rows=118,618` = one body
  pass; cold single-run 940→283 ms, warm min-of-2 133 ms.
- **A/B (same-minute snapshots, with/without the fix, co-tenant 1-min load
  20-35):** all 94 queries identical row counts; suite total 10,701→9,201 ms
  (−14%). Per-query wins: q5 562→191, q82 582→37, q80 487→148, q78 326→210,
  q47 306→222, q77 122→50 ms. The swing regressions (q16 +171, q67 +118,
  q23a +97 ms) are load noise; rows match.
- **Regression:**
  `SqlGroupingSetsTest.CteBodyExecutesOncePerGroupingSetExpansion` pins the
  results and a `scan_rows <= 8` bound (one pass over the fixture).

## 2026-10-02 — TPC-C W=2/32cl: ring-read undo (abort without pre-undo group-commit flush), detector backstop 25 ms, delete-undo space reservation, logger full-park wakeup fix

- **tpc (paired, alternating, taskset 0-15, tmpfs, 60 s):** two pairing
  sessions. Session A: base 3,833 / 3,370 / 2,949 vs new 3,328 / 2,905
  (a third "new" round fail-stopped mid-run — that fail-stop was the
  pre-existing delete-undo kNoSpace bug, fixed in this round). Session B
  (with the fix on both sides): base 3,139 / 3,850 / 2,304 vs new
  2,681 / 2,885 / 3,087. Alternating pair deltas flip sign (+34% to
  −25%); co-tenant load 10-20 and the 5 s write-intent escape hatch
  (24-48 gauge firings per round × 5 s across 32 clients) put the noise
  floor far above any effect, so tps shows no significant delta in either
  direction. The round's wins are mechanism-level and pinned by tests
  (the abort path provably performs no durability wait; abort survives
  the delete-undo collision that used to kill the engine).
- **Mechanism evidence:** `RuntimeAbortUndoDoesNotWaitForWalFlush` (60 s
  sync interval, DurableLSN provably unmoved across an abort),
  `PendingDeleteReservesSpaceForAbortUndo` (fails on the pre-fix binary,
  verified), `LoggerTest.TryCopyBuffered*`, dead-WAL abort contract in
  `AbortSurvivesUnreadableTailAndDeadWal`.
- **Fail-stop postmortem (found by the benchmark, fixed same round):**
  delivery hit the 5 s write-intent escape hatch → abort → the undo
  re-insert failed kNoSpace (a concurrent new_order insert had consumed
  the bytes the delete freed inside the intent window; the intent only
  locked the SLOT, not the BYTES) → `fail_stop_`. A restart would replay
  the identical undo against the same full page and fail the open. Fix:
  holes keep their row size and RowPage::Insert admission reserves
  intent-locked holes' bytes for the deleter's undo.

## 2026-10-02 (2nd session) — TPC-H SF=1: boxing-free bytecode interpreter + fused-probe shape specialization (min-of-12 wall −5.2%, user −4.1%; quiet-window reversed-order pairs −1.1/−6.2/−6.4% user; per-query min Q21 −7.1%, Q18 −5.1%, Q19 −4.6%, Q20 −4.2%; the ~20% target was NOT reached — fifth consecutive TPC-H session)

- **Status:** four changes landed (all default-on, semantics-guarded).
  Suite-level the result is −4 to −5% on robust estimators and a wash on
  naive ones; per-query it is a real −4..−7% on the Q18/Q19/Q20/Q21 block
  and noise (±3-8%) everywhere else. A controlled Q1 A/B (base vs a binary
  with the fold-path changes removed) showed parity within noise, and the
  queries that "regressed" in min-of-N are untouched code paths — the
  +3-8% cluster is co-tenant noise, not a real loss. All row counts
  identical on all 22 queries across 26 rounds.
- **Changes:**
  1. **Boxing-free interpreter** (`BytecodeProgram::TryEvaluateRowFast`,
     expression/bytecode.cpp): runs compiled programs straight on row
     cells (16 B stack slots, one final Value) for shapes the compiler
     flags `FastInterpretable` — columns/constants, int64+double
     arithmetic, comparisons, unary, EXTRACT date parts. Semantics mirror
     the canonical VM instruction-for-instruction, including the trap the
     differential suite caught on first run: **kDivide always divides in
     double** (the canonical kDivide-numeric shortcut precedes any integer
     kernel), so `INT64_MIN / -1` is a large finite double, not an
     overflow error. `TryEvaluateRowAuto` = fast with canonical fallback;
     differential_test now runs the fast interpreter against the canonical
     VM on every compiled cell of every suite.
  2. **Fused grouped-join probe specialization** (`TryFusedGroupedJoin`):
     per-program shape classification (single-`kLoadColumn` → direct cell
     read; fast-shaped → boxing-free interpreter; else canonical), plus a
     **scratch-mask pair fill** — the pair loop copies only the cells the
     residual/key/child programs actually load (group representatives are
     re-filled completely on the rare new-group path; unmatched LEFT rows
     keep the full copy).
  3. **Scan-filter + semi-join residuals** via `TryEvaluateRowAuto`
     (`MatchScanFilter` main/branch paths, subquery-runtime EXISTS
     residual).
  4. **Typed fold** filter programs and aggregate children via
     `TryEvaluateRowAuto`.
- **Measurement:** interleaved paired rounds on the gold fixture
  (12 pairs = 26 rounds; bursts discarded: p2-base, p8-mod). The
  forward-order pairs are order-biased under co-tenant load (whoever runs
  in the load valley wins), so the decisive numbers are the
  **reversed-order quiet-window pairs** (load 5-10): user time
  49.61 vs 50.18 / 50.95 vs 54.29 / 51.75 vs 55.30 = −1.1 / −6.2 / −6.4%.
  Suite min-of-12: wall 13,157 → 12,467 ms (−5.2%), user 50.18 → 48.13 s
  (−4.1%). Per-query min-of-12: Q21 1921.8 → 1784.7 ms, Q18 907.1 → 860.6,
  Q19 346.8 → 330.9, Q20 292.7 → 280.4.
- **Where it did not move:** Q9's fused probe — `join_ms` medians
  (base ~870 ms vs mod ~855 ms) are inside noise; the pair-loop work
  engaged but its win is smaller than the environment can resolve. The
  Q21 profile says the remaining fat is the **scan decode floor**
  (scan_ms 1310 of 2130; 49.5 M cells decoded through Value boxing +
  byte-swapped serdes) — a raw-cell fill path (decode into the arena
  mirror directly, Rows only for cache publish) is the next structural
  lever, and it is invasive (table/ + executor/).
- **Isolation:** all work ran in an rsync snapshot
  (`~/develop/tpchopt-1002`) while the concurrent TPC-C session edited
  `executor/relational.cpp` mid-session (their CTE re-run fix and two
  cosmetic hunks landed at 04:39); the merge back took the main-tree
  relational.cpp plus three one-line `TryEvaluateRowAuto` call-site edits,
  leaving their hunks intact. Tests green on the merged tree: differential
  15/15, executor 191/191 + 50/50 + 16/16 + 98/98 + 27/13/8/17/10/1,
  sql_engine 21/21 + 7/7.

## 2026-10-01 — TPC-H SF=1: inner-join build/probe flip + int64-arena cached base relations (clean-round paired −2.0%, sum-of-mins −5.9% over 3 rounds; per-query Q9 −15%, Q18 −17%, Q7 −10%, Q21 −7%; the ~20% target was NOT reached — fourth consecutive session)
## 2026-10-01 (2nd session) — TPC-H SF=1: typed-fold constant/IN-list peel, fused-slot FlatIntKeyMap (+probe prefetch), block-reserved slim group state, allocation-free int-key hit path (clean-window wall −4.5%; paired user-time −5.1% (mod6, 3 pairs) and −6.0% (mod8, 3 clean of 4 pairs); the 10% target was NOT reached — machine never went quiet after ~08:30)

- **Status:** five micro-optimizations landed, one reverted. Verified
  numbers: base 11,126/11,222 ms (quiet window, 2 rounds) vs W1+W2 binary
  10,593/10,728 ms = **−4.5% wall** in the same window; later in the day the
  co-tenant farm never dropped below 1-min load ≈ 15 (TPC-DS test suite +
  ironlamb-tpch bursts at load 20-46), so suite wall became unusable and the
  protocol switched to interleaved paired **user time** (`/usr/bin/time %U`):
  mod6 vs base 48.93 s vs 51.54 s = **−5.1%** (3 pairs), mod8 vs base
  −3.6/−9.7/−4.6% = **−6.0%** (3 clean pairs of 4, one burst pair
  discarded). Row counts identical on all 22 queries on both sides of every
  round (24+ rounds).
- **Isolation:** the concurrent TPC-DS session was editing
  `executor/relational.cpp` at session start, so all work ran in an rsync
  snapshot (`~/develop/tpchopt-1001b`) and merged back two files:
  `executor/relational.cpp`, `executor/detail/flat_int_key_map.hpp`
  (planning_heuristics.cpp net-unchanged after a revert). One mid-session
  mishap: the first fused-probe-pipelining edit landed on the main tree by
  mistake; it was reverted there before merging.
- **Changes:**
  1. **Typed-fold constant-compare peel** (`PlanTypedAggregation`):
     `col op const` conjuncts are constant-folded (ExpressionRewriter with
     the NOT-of-ordered-double suppression) and peeled into positional
     compares for int64/date/double and byte-exact VARCHAR =/≠; also
     **constant IN-list peel** (`col IN (c1..cn)`, ≤64 plain same-type
     items) into `TypedInListCompare`. Removes per-row bytecode dispatch and
     re-enables the arena fast path (which requires `filter_programs.empty()`)
     for folds whose WHERE was all constant compares (Q1 −20%, Q14 −12%).
  2. **Fused-slot FlatIntKeyMap**: key/value/occupancy merged into one 24 B
     slot (one cache line per probe instead of three across parallel arrays)
     + `Prefetch()` + **×4 growth** (rehash total 1.33× final size instead of
     2×). callgrind: TryEmplace was 6.1% of the Q21 fold.
  3. **Block-reserved slim group state**: `ReserveSlimBlock()` grows the four
     SoA arrays 128 groups at a time instead of one tail-insert per group
     (callgrind: `vector::_M_fill_insert` family ≈ 7% of the fold). Capacity
     derives from the array sizes so the merge path's std::move adoption
     carries padding for free.
  4. **Int-key hit path with no Value construction** (`accumulate_row`):
     probes `RawIntSlot` with the raw cell and builds canonical keys only
     when a new group opens; group-slot prefetch hoisted above the filter
     programs; `AppendFillRow` arena buffers grow geometrically with a
     publish-time exact-length cut (keeps rows·stride == cells.size).
  5. **Generic grouped loop single-int-key map** swapped from
     `unordered_map<int64_t,size_t>` to `FlatIntKeyMap` (node chase per probe
     → one line).
  - **Reverted:** software-pipelined bucket prefetch in the fused grouped
    join probe — Q9 measured −6% *worse* paired; the probe's bucket walk was
    already hidden behind per-pair residual/accumulate bytecode, so the
    pipelining was pure overhead there (ParallelHashProbe keeps its own,
    which predates this session).
- **Bug caught by tests before merge:** the first VARCHAR equality peel was
  shadowed by the constant-int branch of `DecideTypedFilterCompare` (read
  `int_value` out of a string cell), which made `name != 'hello'` keep every
  row — `ExecutorTest.RelationalNumericAndVarcharBinaryOperators` caught it;
  branch order fixed, 191/191 executor tests green on the merged tree.
- **Measurement notes:** exec of the 269 MB RelWithDebInfo binaries failed
  intermittently (rc=126, `env: execvp failed`) under the co-tenant suite's
  memory pressure — round.sh now strips debug info (54 MB) and retries;
  user-time pairing held a stable signal (±2%) while wall swung ±40% under
  bursts.
- **Where the remaining time is** (callgrind on the post-change binary,
  Q21): the fused probe's per-pair bytecode (`process_pair`/`accumulate_into`
  — residual programs, group-key programs, child programs are still
  bytecode on the concatenated schema), the Row-copy side of the cache fill
  (`AppendFillRow` ~4%), and the structural columnar batch decode in
  FullScanIterator (per-cell Value boxing on non-arena scans).


## 2026-10-04 06:30 JST — TPC-H SF=1: cross-query scan cache investigated and reverted (3 architectures, all net-negative); uncorrelated-subquery probe reorder landed (mechanism-level, suite effect within noise); ~20% target NOT reached

- **Summary:** this session attacked the biggest structural line item the
  2026-10-03 entry left open — every statement re-decodes its base tables
  (`ExecutionRuntime` caches are per-query, so lineitem's 6M rows are
  re-decoded by all ~15 queries that touch them). Three cross-query cache
  architectures were built, measured, and reverted: none beats a 16-worker
  parallel decode. One probe-path fix landed behind an env gate
  (`TINYLAMB_LEGACY_SUBQUERY_PROBE=1` restores the old order). The ~20%
  target was not reached; this entry records the negative results and the
  sharpened map of where the suite's remaining wall time sits.
- **Environment hazard first:** the main working tree's uncommitted evening
  WIP (2026-10-03 20:07–23:23: `sql_engine.cpp`, `relational.cpp`,
  `subquery_runtime.*`, `parallel_scan.*`, `relational_factory.cpp`,
  `full_scan_plan.hpp`, `expression_eval.cpp`) returns **Q18 rows=0 and Q21
  rows=0 at SF=1 (correct: 100 each) and then segfaults before Q22**, while
  the tiny-fixture `ExecutesAllTwentyTwoQueries` still passes. A mid-suite
  segfault also corrupts the WAL tail (damage class 3 fail-closed on next
  open). All work here ran on an rsync snapshot of the verified 10-03 06:37
  state (`~/develop/tpchopt-1004`); do not benchmark the main tree until
  that WIP is fixed.
- **Diagnosis that drove the session:** per-query profiles
  (`TPCH_PROFILE ... planning_ms/scan_ms/join_ms`) show `planning_ms`
  double-counts the join-loop's embedded `InnerJoin` executions; Q9's 2.3 s
  is ≈1.0 s parallel scan (41M cells boxed through serdes) + ≈0.9 s join
  chain (four materializing hash joins feeding the fused grouped join) —
  not planner exploration. Suite-level: scan+filter ≈4.4 s of 11.8 s wall.
- **Architecture 1 — rows cache keyed (table, projection):** publishes are
  correctly gated off by runtime join filters (the stored result would be
  SIP-pruned), so almost nothing publishes (2 events/suite). Entries are
  fat (456 MB for orders 1.5M×3) and the publish refill + hit narrowing are
  serial full-row copies. Suite +8% user. Reverted.
- **Architecture 2 — arena mirror inside `TryParallelTableScan`:** dead on
  arrival: keyed scans (runtime filters handed to `BeginMorselScan`) reject
  rows inside the iterator, so a mirror taken in the worker loop captures
  only the SIP-pruned subset — not a table image. Reverted.
- **Architecture 3 — per-column stride-1 arenas published by the typed fold
  fill** (unfiltered by construction — the mirror precedes the fold's
  peeled compares; Find requires full column coverage with equal row
  counts; `AssembleColumnsArena` re-interleaves for streaming folds; null
  bitmaps must be pre-sized per column — two crash bugs found by the suite
  on the way). Works mechanically (all 22 row counts correct, 17 column
  publishes/round), but the ordered per-morsel publish drain + split costs
  the publisher +400–650 ms (Q1 331→968 ms, Q6 143→594 ms) while a hit
  saves only ~100–250 ms — and Q9/Q21's projected column sets are never
  published by any fold, so the heaviest queries can never hit. Suite
  13.4 s vs 11.78 s baseline. Reverted; lesson recorded in memory.
- **Landed — uncorrelated-subquery probe reorder** (`subquery_runtime.cpp`):
  the per-row probe checked `uncorrelated_results_by_fingerprint` first,
  hashing the long structural key every row (Q22: ~61K probes, filter_ms
  639 ms of its 656 ms wall). The address-keyed `uncorrelated_results` map
  is now consulted first under the existing `CacheEntryIsCurrent` guard,
  and `cache_fingerprints` stores a pointer into `fingerprint_memo`'s
  stable node storage so the guard short-circuits instead of memcmp-ing two
  long equal strings per probe. `TINYLAMB_LEGACY_SUBQUERY_PROBE=1` restores
  the old order for A/B.
- **Measurement:** same-binary interleaved pairs, gold 2026-10-01 SF=1
  fixture, `TINYLAMB_SKIP_ANALYZE=1 TINYLAMB_CHECKPOINT_SECONDS=0
  TINYLAMB_GROUPED_ROUTE=relational`, taskset 16-31, fresh process per
  round via `--reuse-database`. Only two pairs landed in quiet windows
  (load 2–4): user 40.81/39.90 vs 41.61/41.53 s (−1.8/−3.9%), suite wall
  11758/10828 vs 11748/11125 ms (−0.0/−2.7%); the day's remaining pairs ran
  under co-tenant load 10–25 and are discarded. Per-query min-of-2 for the
  affected queries is inside noise (Q22 633.5 legacy vs 634.9 new), so the
  honest claim is mechanism-level: strictly less work per probe, pinned by
  construction and by the counters, with a suite effect below the machine's
  ±3% noise floor. All 22 row counts identical in all 10 rounds, both gate
  settings. Tests on the final tree: sql_engine_tpch 6/6, differential
  15/15, executor 191/191, query 174/174.
- **Where the remaining time is (updated):** Q9 2.3 s (scan decode+boxing
  ~1.0 s; a 4-hop materializing join chain ~0.9 s ahead of the fused grouped
  join — a star-join fusion that streams the fact table once against all
  dimension builds, or at minimum a build/probe flip so the 480K-row
  intermediates never materialize, is the next structural lever); Q21 2.0 s
  (lineitem scanned twice with disjoint projections, so the per-query
  self-join cache misses both times — within-query column dedup would
  halve its scan); Q18 1.0 s, Q13/Q22 0.66 s each. Cross-statement scan
  caching as tried here cannot pay for itself; any future attempt needs a
  publisher whose amortization is guaranteed within the statement.

## 2026-10-10 — completeness pass baselines (JSON family + column DEFAULT + persistent views landed)

- **TPC-H SF=1** (gold copy at ~/base1010/tpch.db, taskset 16-31,
  TINYLAMB_SKIP_ANALYZE=1, single run, quiet-ish window): suite ≈10.9 s.
  Q9 2208 / Q21 2074 / Q18 1145 / Q7 724 / Q13 598 / Q10 469 / Q5 388 ms.
  All 22 row counts unchanged from the 10-09 records. Q21's profile confirms
  the round-12 sibling aggregate fusion stuck: scan_rows 7.5M (~1.25 lineitem
  scans), aggregate_input_rows 6.0M — the round-11 "shared EXISTS canonical
  layout" lever is obsolete.
- **TPC-DS SF=1** (94 queries, --runs 2, failed=0): TOTAL 3435.6 ms.
- Remaining structural levers unchanged: Q9's 4-hop materializing join chain
  (star-join fusion), Q18's 6M-row GROUP BY, scan-projection default flip
  behind the Q19 plan-feedback interaction.

## 2026-11-16 — Phase P3a verified (`TINYLAMB_EXEC_ENGINE=pipeline` default)

- **Pipeline engine & core OOC sinks shipped and enabled by default:**
  `PipelineLowering` (`executor/pipeline_lowering.{hpp,cpp}`),
  `TryLowerGroupedStatementToPipeline` (`query/grouped_pipeline_lowering.{hpp,cpp}`),
  `OocSortSink`, `OocDistinctSink`, `OocGroupAggSink` (`ARRAY_AGG`/`COUNT(DISTINCT)`
  skew sort fallback), `OocSemiProbeIntakeSink`, `OocHashBuildSink`, and
  `OocAdaptiveHashProbeSource` (Grace partitioning + recursive split + skew
  sort-merge fallback + dynamic filter & semi-reduction).
- **Verification (post-final-edit):**
  - `python3 scripts/check_layering.py`: exit 0 (`allowlisted=107`, 0 new entries)
  - `python3 scripts/check_ooc_invariants.py`: exit 0
  - Full `ctest --test-dir build --output-on-failure -j$(nproc)`: **4076/4076
    passed** (`100%`, 3 expected pre-existing skips, 40.49s real) including
    `PipelineP3aTest.*`, `PipelineP3aSqlTest.*` (G3/G4/G5/G7 + `EXPLAIN
    ANALYZE PIPELINE` with `legacy_source_ms=0` under 32 KiB spill),
    `OocScaleBaselineTest.G2ExternalSortOneGiBUnderOneMiBBudget`,
    `DynamicFilterJoinTest.*`, `HashSemiReductionSqlTest.*`, and
    `GoogleSqlComplianceFileTest.*`.

## 2026-11-16 — Phase P3b verified (remaining pipeline sinks/sources + PostgresServer streaming)

- **All remaining SQL/relational operators lowered to OOC sinks & streaming sources:**
  - `OocWindowSink` (`executor/detail/pipeline/ooc_window_sink.cpp`): buffered fast-path `<= B_op/2`, multi-spec `ExternalSorter` chaining `(partition_by, order_by, orig_seq)`, G4 `SkewCallStream` (`SpillSegmentWriter`/`SpillSegmentReader`) streaming ranking/navigation/prefix/sliding aggregates (`<= B_op`) and rejecting non-streaming unbounded skew collections with `kMemoryLimitExceeded`.
  - `OocGroupAggSink`: extended to `NeedsGroupContext` aggregates (`ARRAY_AGG`, `STRING_AGG`, inner `ORDER BY`, `HAVING`, `FILTER`, `PERCENTILE_CONT`) with `kTooBigData` guard ONLY on collection/order-dependent skew groups and generalized single-`COUNT(DISTINCT expr)` external sort deduplication.
  - `OocSetOpCoordinator`/`OocConcatSource`/`OocMergeAppendSource`, extended `OocDistinctSink` (`DISTINCT ON`), `IncrementalSortSource`, `IndexSkipScanSource`, `MinMaxIndexSource`, `OocBitmapScanSource`, `OocMultiIndexCoveringSource` (`executor/detail/pipeline/ooc_setop_incsort_sink.cpp`).
  - `OocMergeJoinSource`, `OocBandJoinSource`, `OocCrossJoinBuildSink`/`OocCrossJoinProbeSource`, `OocRecursiveCteSource` (backed by `WorkTableIndex` + `ExternalSorter` anti-join spill), `OocApplySource` (`SpillableStore` + byte-bounded LRU cache), `LateMaterializationJoin` & `ZigZagJoin` pipeline lowering (`executor/detail/pipeline/ooc_join_cte_sources.cpp`).
  - `PostgresServer` (`server/postgres_server.cpp`): removed `kMaxServerResultRows` and `64 MiB` whole-result string accumulation; added chunked outbound `EventPoller` (`kPollWritable`) streaming (`kClientStreamChunkBytes = 256 KiB`, `1 MiB` yield cap per turn) + `ServerBufferFloorBytes` D1 `kTx` floor accounting in `ProcessMemoryBudget` (`common/memory_budget.{hpp,cpp}`) and SQLSTATE `53200`/`53100` propagation.
- **Verification (post-final-edit):**
  - `python3 scripts/check_layering.py`: exit 0 (`allowlisted=111`, within existing wildcard debt)
  - `python3 scripts/check_ooc_invariants.py`: exit 0 (`42 allowlisted occurrences across 16 entries`)
  - Full `ctest --test-dir build --output-on-failure -j$(nproc)`: **4080/4080 executed tests passed** (`4083` total including `3` pre-existing skips, `41.80s` real), including `PipelineP3bTest.*` (`5/5`), `PostgresServerTest.*` (`48/48` including `StreamsLargeResultBeyondOldRowAndBufferCapsOverSlowClient` over `1,050,000` rows / `>64 MiB` slow TCP client and `PropagatesResourceLimitSqlStates53200And53100`).

## 2026-11-16 — Phase P4 verified (Columnar layer: TLCS v2 paged directory, reclaimable resident stores, LSTableStore kColumnar caps)

- **`LSTableStore` `kColumnar` caps & accounting (`table/lstable_bridge.cpp`):**
  - Bounded `EffectiveBuildByteLimit`, `dictionary_summary_budget`, and `code_index_budget` by `min(ColumnarPoolLimit(), EffectivePoolMaxBytes(kColumnar))` so D1 floors prevent columnar builds from squeezing query/storage pools.
  - Charged `flat_page_to_block` (falling back to sparse `page_to_block` on pressure), dictionaries, summaries, FOR-16 codes, and integer Bloom filters against `store->memory_charge` (`MemoryPoolKind::kColumnar`), gracefully stripping optional metadata or rejecting capacity on limit pressure.
- **TLCS v2 Paged Directory & Reclaimable Resident Stores (`table/tlcs_file.{hpp,cpp}`, `table/full_scan_iterator.cpp`, `docs/page_format.md`, `docs/lock_order.md`):**
  - Bumped `TlcsFile::kFormatVersion` from `1` to `2` (`ADR 0011`, explicitly rejecting v1 headers with `Status::kCorrupt`), interleaved CRC-checked `128`-block `DirGroup` batches serialized incrementally during `WriteTlcsTempFile` (eliminating `PendingTlcsCommit::blocks` bulk staging) and patched stub PIDs in `FinalizeTlcsFile`.
  - Replaced unbounded `TlcsFile::blocks_` eager loading with compact `O(N / 128)` `DirGroupMeta` summaries + bounded-LRU `dir_cache_` (with eager directory preload capped by `min(4 MiB, EffectivePoolMaxBytes(kColumnar) / 32)` and disabled under `AlwaysSpillEnabled()`).
  - Protected `resident_mmap_`/`resident_store_` via `resident_mu_`, attached `store->memory_charge` on resident & projected stores, and extended `TlcsFile::EvictDecodedCacheForReclaim` to evict `cache_map_`, `dir_cache_`, `eager_dir_groups_`, AND `resident_store_` under `ReclaimStage::kColumnar` without breaking active scans.
- **Verification (post-final-edit):**
  - `python3 scripts/check_layering.py`: exit `0` (`allowlisted=111`, 0 new entries)
  - `python3 scripts/check_ooc_invariants.py`: exit `0` (`42 allowlisted occurrences across 16 entries`)
  - Filtered `ctest --test-dir build --output-on-failure -j$(nproc) -R 'TlcsFile|FullScanIterator|OocScaleBaseline|RelationalRegressionTest'`: **261/261 passed** (`100%`, `20.34s` real), including new tests `TlcsFileTest.RejectsVersionOneHeaderPerAdr0011`, `TlcsFileTest.PagedDirectoryModeAndReclaimDropResidentAndEagerCaches`, and `TlcsFileTest.BuildLSTableStoreRespectsEffectiveColumnarPoolCap`.

## 2026-11-16 — Phase P5 verified (Compact page directory, bounded PageManager memory, disk-backed LSM SSTables, v4 checkpoint, compact recovery bitmap)

- **Compact non-resident page directory & bounded resident pool (`page/page_lsm_store.{hpp,cpp}`, `page/page_ref.{hpp,cpp}`, `page/page_manager.{hpp,cpp}`):**
  - Replaced retained non-resident `Page` shells (`416 B/page`) in `PageManager::blocks_` with two-level 256-slot sparse `EvictedPageTable` (`EvictedPageDesc` = `16 B` holding `{disk_offset, disk_length, file_gen}`) and coalesced `BoundedFreeIdSet` (`kMaxRanges = 65536`), removing evicted `Page` objects cleanly while preserving concurrent-fault safety via `PageRef` `std::shared_ptr<Page>` ownership (`PageUnlock` releases after unlock).
  - Bounded `EffectiveBufferPoolLimit()` with `min(StoragePoolLimit(), EffectivePoolMaxBytes(kStorage))`, accounted `EvictedPageTable` directory bytes in `MemoryPoolKind::kStorage`, and supported parallel cold faults across `.blocks.<gen>` rotations via `ManagedBlockFile`.
- **Bounded LSM write buffer, disk SSTables, v4 checkpoint & compact recovery (`page/page_lsm_store.{hpp,cpp}`, `page/page_manager.{hpp,cpp}`, `recovery/recovery_manager.cpp`, `database/database.cpp`, `scripts/clean_root_artifacts.py`, `docs/page_format.md`, `docs/lock_order.md`):**
  - Replaced fixed `1024`-entry flush thresholds and RAM `LsmSortedRun::entries` with global `total_lsm_mem_bytes_` spilling heaviest trees to CRC-32C-protected ~32 KiB SSTable blocks in `<db>.lsm.<gen>` + streaming `LsmRunCursor` K-way heap merge compaction and `MemoryPoolKind::kStorage`-bounded `LsmBlockCache` LRU (evicted first in `ReclaimStage::kCleanStorage`).
  - Bumped `kFuzzyCheckpointVersion` to `4` (`ADR 0011`, rejecting older versions with `Status::kCorrupt`), streaming `<= 256`-page cursor batches without materializing snapshot vectors.
  - Replaced Pass-1 `std::unordered_set<txn_id_t>` in `RecoveryManager::RecoverFrom` with a chunked `CompactTxnBitmap` (`8 KiB` per `65,536` TXNs) tracked in `MemoryPoolKind::kStorage`.
- **Verification (post-final-edit):**
  - `python3 scripts/check_layering.py`: exit `0` (`allowlisted=111`, 0 new entries).
  - `python3 scripts/check_ooc_invariants.py`: exit `0` (`42 allowlisted occurrences across 16 entries`).
  - Filtered `ctest --test-dir build --output-on-failure -j$(nproc) -R 'PageManager|RecoveryManager|CheckpointManager|DatabaseExtra|CatalogTest|LsmIndex|TlcsFile|Tpcc'`: **107/107 passed** (`100%`, `0.94s` real), including `PageManagerTest.CompactNonResidentDirectoryAndRejectsV3Checkpoint`, `PageManagerTest.OutOfCoreDatasetBeyond5xPoolWithLsmCompactionAndRestart`, `RecoveryManagerTest.RecoveryTxnBitmapHandlesSpacedAndAbortedTransactions`, and `35/35` TPC-C tests.

## 2026-11-16 — Phase P6a verified (WAL re-read mode for staged_records_, spillable write_set_, bounded read_set_)

- **WAL re-read mode (`transaction/transaction.{hpp,cpp}`, `transaction/transaction_manager.{hpp,cpp}`, `recovery/recovery_manager.{hpp,cpp}`, `page/page_manager.{hpp,cpp}`, `docs/recovery_invariants.md`, `ADR 0008`):**
  - Replaced unbounded `Transaction::staged_records_` accumulation with `MemoryPoolKind::kTx` tracking up to `min(4 MiB, EffectivePoolMaxBytes(kTx)/4)`; transactions exceeding the threshold drop `staged_records_` into WAL re-read mode (`wal_reread_mode_`).
  - Added streaming `PageManager::{Begin,Apply...Record,Finish}Transaction{Commit,Abort}` shared by both staged and WAL re-read paths, `RecoveryManager::ReadWalRecordForward` (with segment pre-roll padding skips), backward `prev_lsn` chain unwinding via `Logger::TryCopyBuffered` / `RecoveryManager::ReadLog` on runtime abort, forward WAL scan across `[FirstLSN(), commit_start)` on commit, and WAL-backed `FindPendingLsmWriteViaWal` / `ForEachPendingLsmWriteViaWal`.
  - Exposed `wal_reread_activations` and `wal_reread_bytes` in `TransactionRuntimeStats` and updated `docs/recovery_invariants.md`.
- **Spillable `TransactionWriteSet` & bounded `read_set_` (`transaction/transaction.{hpp,cpp}`, `transaction/transaction_manager.{hpp,cpp}`):**
  - Kept the 64-entry inline sorted vector fast path, added `MemoryPoolKind::kTx`-tracked hash storage up to `4096` entries (or tight pool budget), and spilled overflowing write sets into a shared `TransactionManager` `SpillStore` (`1` unlinked FD across concurrent transactions), routing `HasWriteSet` to exact `TransactionManager::HoldsWriteIntent` checks and streaming `CommitVersions` / `AbortVersions` in 512-entry `SpillSegmentReader` batches (`16 KiB` buffer).
  - Bounded `Transaction::read_set_` to `1024` diagnostic sample entries while preserving total count reporting.
- **Verification (post-final-edit):**
  - `python3 scripts/check_layering.py`: exit `0` (`allowlisted=111`, 0 new entries).
  - `python3 scripts/check_ooc_invariants.py`: exit `0` (`42 allowlisted occurrences across 16 entries`).
  - Filtered `ctest --test-dir build --output-on-failure -j$(nproc) -R 'TransactionP6a|TransactionTest|TransactionCoverage|RecoveryManager|PageManager|Tpcc'`: **156/156 passed** (`100%`, `5.14s` real), including new tests `TransactionP6aTest.WalRereadModeCommitsAndAbortsBeyond4MiBAndSurvivesCrash`, `TransactionP6aTest.WalRereadPreservesPendingLsmScanUnderForeignOverwrite`, `TransactionP6aTest.SpillableWriteSetHandlesManyIntentsOnCommitAndAbort`, and `TransactionP6aTest.DiagnosticReadSetRemainsBounded`.

---

## Phase P6b & Final Gate Verification (2026-11-16)

- **P6b-1 — Uncommitted Dirty Page Overlay Spill (`page/page_lsm_store.hpp`, `page/page_manager.{hpp,cpp}`, `page/row_page.{hpp,cpp}`, `page/page_manager_test.cpp`):**
  - Added `EvictedPageDesc::kUncommittedOnlyDiskOffset` and `HasCommittedDiskBlock()`, enabling cold dirty uncommitted pages (both updated committed pages and uncommitted newly allocated pages) to spill overlays under tight `kStorage` memory budgets and reload or discard cleanly on commit, abort, and crash recovery.
- **P6b-2 — Cold MVCC Version Payload Spill (`transaction/transaction_manager.{hpp,cpp}`, `transaction/transaction_test.cpp`):**
  - Replaced inline `std::optional<std::string>` payloads in `CommittedVersion` and `PendingVersion` with `VersionPayload`, enforced `MemoryPoolKind::kTx` tracking up to `EffectiveVersionSpillThresholdBytes()` (`min(4 MiB, EffectivePoolMaxBytes(kTx)/4)`), added two-tier cold payload eviction (`SpillColdVersionPayloadsLockedSweep`) into `256 KiB` `SpillStore` segments with `Crc32cOf` integrity verification in lock-free `ReadSpilledVersionPayload`, and exposed `TransactionRuntimeStats::{version_spills,version_spill_bytes,version_payload_resident_bytes}`.
- **P6b-3 — Bounded Foreign Key Verification & DML Pending Buffers (`executor/foreign_key.{hpp,cpp}`, `executor/{delete,update,insert}.cpp`, `query/sql_engine_statements.cpp`, `query/foreign_key_test.cpp`):**
  - Converted `ForeignKeyCounts` into a `ProcessMemoryCharge(kQuery)`-budgeted structure spilling via `ExternalSorter` + 1-/2-level `16 KiB` block `SpillStore` indexes (`Contains`, `IncrementKey`, `DecrementKey`, `RebuildWithDeltas`).
  - Replaced unbounded `DeleteExecutor::pending` and `Update::pending` vectors with `SpillableRowPositionList` / `SpillablePendingUpdateList`, and replaced `O(|pending| * |child|)` nested child scans with `FindReferencedParentKey` (`ExternalSorter` sort-merge + anti-join for spilled ignore sets).
- **P6b-4 — Statement Timeout & WAL/GC Retention Warnings (`transaction/transaction.{hpp,cpp}`, `transaction/transaction_manager.{hpp,cpp}`, `recovery/checkpoint_manager.{hpp,cpp}`, `table/full_scan_iterator.{hpp,cpp}`, `index/index_scan_iterator.{hpp,cpp}`, `executor/{pipeline_lowering,aggregation,cross_join,insert,update,delete,foreign_key}.cpp`, `query/sql_engine.cpp`, `docs/recovery_invariants.md`):**
  - Enforced `TINYLAMB_STATEMENT_TIMEOUT_MS` across execution pipelines, scan iterators, join/agg operators, DML loops, and FK count builds via `Transaction::CheckStatementTimeout` / `ScopedThreadStatementDeadline`.
  - Added rate-limited `LOG(WARN)` alerts in `CheckpointManager::WriteCheckpoint` (`TINYLAMB_WAL_RETENTION_WARN_BYTES`, default `64 MiB`) and `TransactionManager::MaybeWarnGcPin` (with cold-VM `last == 0` guard fix).
- **Full-Suite Fixes Discovered Under Verification:**
  - `recovery/logger.cpp`: `Logger::AddLog` now zeroes pre-roll ring-buffer gaps `[lsn, next_lsn)` across segment rolls so `WalkWalRecordsForward` / `PreRollPaddingEnd` do not read stale ring bytes from previous laps.
  - `page/page_manager.{hpp,cpp}`: Replaced `O(N)` full-map traversals in `LsmTreeState::EstimateCommittedMemBytesLocked()` and `EstimateTotalMemoryBytesLocked()` (called from `AccountTreeMemoryLocked` per LSM mutation) with `O(1)` incremental byte counters (`committed_mem_bytes`, `memtable_bytes`, `immutable_mem_bytes`, `runs_bytes`), resolving the `QueueTableTest.PointRangeOnKeyPrefixResolvesHeapRows` 60s timeout (`>60s` -> `2.15s` isolated, `3.48s` full parallel CTest).
- **Final Verification (post-final-edit):**
  - Build: `cmake --build build -j` + `cmake --build build -j --target tinylamb_ooc_baseline_measure` -> exit `0`.
  - `python3 scripts/check_layering.py`: exit `0` (`allowlisted=111`, 0 new violations).
  - `python3 scripts/check_ooc_invariants.py`: exit `0` (`42 allowlisted occurrences across 16 entries`).
  - `ctest --test-dir build --output-on-failure -j$(nproc)`: **4099/4099 executed tests passed** (`4102` registered, `3` pre-existing skipped: `#2818 SqlSessionFuzzer.RepeatSeedForNondeterministicBugs`, `#3447 SqlEngineCoverageTest.NullableUniqueDoesNotProveGroupDependency`, `#3664 CascadesRulesCoverageTest.GroupedSqlSelectsHashAndStreamAlternatives`, `0` failures, `41.90s` real).
  - `ctest --test-dir build -L scale --output-on-failure -j$(nproc)`: **4/4 passed** (`5.21s` real), including `OocScaleBaselineTest.G2ExternalSortOneGiBUnderOneMiBBudget` (`5.12s`) and `OocScaleBaselineTest.P1MemoryAccountingGateUnder16GiBAnd1GiB` (`0.17s`).
  - `./build/tinylamb_ooc_baseline_measure`: Startup `RSS=28.15 MiB`; after 50k load `RSS=77.85 MiB`, `tracked_total=17.65 MiB` (`storage=6.80 MiB`, `columnar=0.00 MiB`, `query=0.00 MiB`, `tx=10.85 MiB`), `unaccounted=60.20 MiB`; query peak `RSS=92.36 MiB`, `total_peak=24.88 MiB`, `unaccounted=74.15 MiB`; `EvictColdPagesForTest(0)` evicted `101` pages (`ResidentBytes 6.80 -> 0.00 MiB`). Note on scope: multi-GiB external-dataset runs (TPC-H SF=100 via external `dbgen`, ClickBench 100M) remain outside offline CTest execution.

---

## Phase 3 Consolidation & Layering Final Verification (2026-12-15, `eb5c70b3`)

- **Scope (`d33f7691` -> `eb5c70b3`, branch `roadmap-p0-p3`, Waves 7–10):**
  - Retired `fused_grouped_join.cpp`, `typed_stream_aggregate*.cpp`, all `*_rewrites.cpp`, legacy Volcano operators (`hash_join.cpp`, `aggregation.cpp`, and 23 sibling ops), `expression/pax_jit*`, `table/memtable/`, `table/sorted_run/`, the standalone `PaxChunk` container, `executor/detail/columnar_table.*`, default-OFF experimental modules (`polar_adaptive_router`, `vectorized_chunk_compactor`, `dynamic_flat_filter`, `join_memory_planner`, `TINYLAMB_ENABLE_PREBUILT_SCALAR`), and the unused B+Tree `IndexReservation` subsystem.
  - Remaining frozen `executor/relational_*.cpp` (4 files, `5,309` LOC total): `relational_factory.cpp` (744), `relational_projection.cpp` (3,205), `relational_derived.cpp` (894), `relational_set_ops.cpp` (466) (plus `executor/relational.cpp` 3,479 and `executor/detail/relational_sort_limit.cpp` 1,199).
  - Production C++ LOC (raw `wc -l`, `.clang-format` untouched, 0 added `clang-format off`): strict 15-dir `296,349` (479 files; `+main.cpp` `297,039`, 480 files); memo regex (excl. `common/test_util.hpp`) `296,203` (`+main.cpp` `296,893`); non-blank strict `281,865` (`+main.cpp` `282,522`).
  - `PaxChunk::Scheme`: 11 dense schemes (`0..10`, `kPaxSchemeCount == 11`).
  - `scripts/check_layering.py` (`BLD-09`, 15 files moved in `7159f035`): `13` upward edges (`index->table=3, relational->executor=3, table->expression=7; allowlisted=13`).
- **Verification (at `eb5c70b3`):**
  - Build (`all`, `tinylamb_tpcds_benchmark`, `tinylamb_tpcc_benchmark`, `tinylamb_expression_jit_benchmark`, `sql_ooc_fuzz`): exit `0`, `0` warnings.
  - `ctest --test-dir build --output-on-failure -LE scale -j$(nproc)`: `6,492/6,492` passed (`0` failed, `118` skipped, `287.29s` real).
  - Strict lints (`check_layering.py`, `check_ooc_invariants.py --strict-stale`, `check_perf_antipatterns.py --strict-stale`, `check_code_budget.py --strict-stale`, `check_docs_links.py`, `check_tlaplus.py`): all exit `0`; `scripts/*_test.py`: `106/106` OK.
- **Benchmarks (`scripts/roadmap_bench.py`, `koguma.c.googlers.com`, 48 CPUs, `dirty=False`):**
  - `sql_session` (200k rows, `cli_explain`, `d33f7691` -> `eb5c70b3`): sum ratio `0.93x` (1T) / `1.00x` (4T) / `0.93x` (16T); geomean `7.81 -> 9.47 ms` (1T, `1.21x`), `3.27 -> 3.85 ms` (4T, `1.18x`), `1.90 -> 1.96 ms` (16T, `1.03x`); 1T->16T speedup `4.11x -> 4.84x`. `sort_window_topk` improved `27.91 -> 3.47 ms` (1T) / `6.02 -> 0.97 ms` (16T); `scan_filter_agg` (`0.89 -> 2.48 ms` 1T), `groupby_low_card` (`1.52 -> 4.31 ms` 1T), and `groupby_high_card_topk` (`6.48 -> 19.18 ms` 1T) reflect retiring `typed_stream_aggregate*`.
  - `ooc_spill` (100k rows, `16M/2M`, 16T, 5/5 spilled): geomean `179.16 -> 166.71 ms` (`0.93x`), total `978.08 -> 922.91 ms` (`0.94x`), Peak RSS `225.8 -> 222.4 MiB` (`0.98x`), spill `97.85 -> 99.18 MiB` (`1.01x`).
  - `tpcds` subset (`scale=1`, `runs=1` cold, 94/94 OK, 0 row-count diffs vs `d33f7691`): total `13.883 -> 14.525 s` (1T, `1.05x`, median `1.00x`), `13.293 -> 13.924 s` (4T, `1.05x`, median `1.02x`), `13.895 -> 14.169 s` (16T, `1.02x`, median `0.99x`). Pure `exec_ms` sum (`d33f7691` -> `eb5c70b3` `runs=2`): `513.4 -> 1,233.6 ms` (1T; Wave 7 `1,033.1 ms`, Wave 8 `1,196.7 ms`), `431.5 -> 912.5 ms` (4T), `432.6 -> 918.1 ms` (16T), concentrated in queries routed to `RelationalPlan` / `ROLLUP` (`q4`, `q22`, `q23a`, `q67`, `q2`, `q11`, `q74`, `q5`).
  - `tpcds` subset (`scale=1`, `runs=2` warm, 94/94 OK, 0 row-count diffs vs `wave8c`): total `4.074 -> 4.042 s` (1T, `0.99x`), `3.841 -> 3.669 s` (4T, `0.96x`, 65/94 wins), `3.752 -> 3.713 s` (16T, `0.99x`).
  - `tpcc` (`W=1`, 3s, `d33f7691` -> `eb5c70b3`): 1C `13.7 -> 12.7 TPS` (`0.93x`, 0 aborts), 4C `490.0 -> 611.7 TPS` (`1.25x`, aborts `20 -> 16`).
