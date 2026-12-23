# `tlaplus/` — formal TLA+ models & TLC configurations

Ignored by `scripts/check_layering.py`; governed directly by `scripts/check_tlaplus.py`
and `docs/AGENTS.md` / `tlaplus/README.md`.

## Structure & invariants

- Specifications (`*.tla`): storage & WAL recovery (`TxSpill.tla`, `WalV9.tla`),
  MVCC & OOL blob GC (`MvccGc.tla`, `OolBlobGc.tla`), LambIR hash publication
  (`LambHashBuild.tla`), M12 async JIT tier-up (`JitAsyncTierUp.tla`),
  distributed Flock shuffle
  (`FlockExchange.tla`), and Primary+S3 models (`S3Wal.tla`, `ReplyBarrier.tla`,
  `ObjectGc.tla`, `GcRegistry.tla`, `BranchGc.tla`, `GcHandover.tla`,
  `RestoreCutover.tla`, `PageEvict.tla`, `BranchTxn.tla`, `ManifestGc.tla`).
- Model configurations (`cfg/*.cfg`): every config must declare `SPECIFICATION`
  (or `INIT`/`NEXT`) and `INVARIANTS`/`PROPERTIES` whose symbols match `==`
  definitions in its module, be mapped by `module_for()` in `run.sh`, and appear
  in both `EXPECT` (`pass` or `fail`) and `ORDER` in `run.sh`.
- Negative regression discipline: every `*_design*.cfg` must hold all listed
  invariants, and every `*_bug_*.cfg` must disable one rule and list its target
  broken invariant or temporal property in `EXPECT_INV` (`run.sh`).

## Verification

- Static consistency check: `python3 scripts/check_tlaplus.py` and
  `python3 -m unittest -v scripts.check_tlaplus_test`.
- Full TLC state-space check (requires `tla2tools.jar`): `./tlaplus/run.sh`.
