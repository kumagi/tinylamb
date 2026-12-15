# Working on Lean proofs

- **Module placement (7 categories + `flock/`)**: Place every proof in the matching
  domain directory so the import graph stays acyclic (base → dependent:
  `Algebra -> Optimizer -> {Execution, JitSimd} -> Storage`, `Algebra -> Transactions`;
  `TextMatch` and `flock` standalone):
  - `TinylambOpt/Algebra/` — SQL 3-valued logic, IEEE-754 float identities, bag algebra,
    aggregate monoids, key grouping, nullable sums
  - `TinylambOpt/Optimizer/` — Logical Cascades & SQL rewrites, join preaggregation,
    decorrelation, ROLLUP/filter pushdown, plan cache invalidation
  - `TinylambOpt/Execution/` — Vectorized joins, aggregation, sort/radix/TopN, window
    frames, subqueries, OOC spill/replay, PGWire framing
  - `TinylambOpt/JitSimd/` — Branchless LLVM JIT, SSA if-conversion, SIMD kernels,
    checked overflow guards, reciprocal div/mod, IR validation
  - `TinylambOpt/TextMatch/` — LIKE matchers (segment-chain, Shift-And, underscore,
    JIT literal) and Thompson/bitset/tagged regex engines
  - `TinylambOpt/Storage/` — Zone maps, BlockKleene, RLE/Bloom skipping, TLCS
    compression codecs (`Storage/Compression/`), PAX chunk codecs & compressed JIT
    (`Storage/PaxChunk/`), extent coalescing, Gregorian calendars
  - `TinylambOpt/Transactions/` — MVCC pinning & GC wakeup, deadlock detection, WAL
    recovery, S3 durability (`Transactions/S3Durability/`), and core RDBMS correctness
    invariants (`Transactions/Correctness/`)
  - `flock/` — Distributed read-only MPP (`cloud/flock/`) wire & barrier protocols
- **Documentation & comments**: Write Lean module docstrings (`/-! ... -/` immediately
  after imports), declaration docstrings, and proof comments in English. State the
  claim, its relevant assumptions, and what SQL/engine optimization or invariant it
  justifies. Keep existing Japanese README prose in Japanese.
- **Self-contained modules, zero duplicates**: Keep a specification and its proof
  together in one module rather than splitting `Goals`/`Proofs` trees or creating
  hash-named shared-pair shards. Before adding a helper, search existing modules in the
  same category or `TinylambOpt/Algebra/` with `git grep` / `rg`. Do not duplicate a
  statement across files; publish one canonical name in the common module.
- **Kernel soundness & TCB policy**:
  - Zero `sorry`, `admit`, user `axiom`, or `unsafe`.
  - Zero `native_decide`: use kernel-checked constructive proofs (`simp`, `omega`,
    `decide`). `CheckProofs.lean` audits **both** `TinylambOpt.*` and `flock.*` and
    strictly rejects `sorryAx`, custom axioms, and `_native.native_decide.ax_*`.
  - `bv_decide` is reserved for finite `BitVec 64` machine-arithmetic kernels and is
    capped in `CheckProofs.lean`.
- **Elaborator limits**: Never add `set_option maxHeartbeats 0` or blanket `maxRecDepth`
  overrides. Every proof should build under default limits; if a specific declaration
  genuinely needs extra budget, scope a finite bound (`set_option maxHeartbeats <N> in`)
  to that single declaration with a brief comment.
- **Full coverage**: Every `.lean` module under `TinylambOpt/` must be imported by
  `TinylambOpt.lean`, and every module under `flock/` must be imported by
  `CheckProofs.lean`.
- **Verification**: Run `bash scripts/verify_lean_goals.sh` from `lean/` (builds
  `TinylambOpt`, `demo`, `CheckProofs`, `flock`; runs `lake exe demo`; runs
  `CheckProofs.lean` axiom gate; checks 100% import coverage & static hygiene; runs
  script unit tests).
