# Working on Lean proofs

- Write Lean module documentation, declaration docstrings, and proof comments
  in English. Put a module doc comment (`/-! ... -/`) immediately after the
  imports in each new or substantially updated Lean file (existing legacy and
  generated goal/wrapper files are grandfathered — do not mass-insert comments
  into untouched files). For a proof, state the claim, its relevant
  assumptions, and what it allows SQL execution to change while preserving the
  modeled result. For a helper, aggregation module, or audit, explain its role
  and the SQL behavior it supports. Keep existing Japanese README prose in
  Japanese.
- Start with [the reusable lemma index](README.md#既存の補題を探す) and search
  for lemmas about the same model before proving a new helper. First try the
  generated index: `python3 scripts/lemma_search.py "<signature-or-name>"`
  (it lives in gitignored `.lake/lemma_index/`; when it warns that sources are
  newer, rebuild with `bash scripts/rebuild_lemma_index.sh`). Search by
  statement as well as by name: an existing helper may be hidden behind a
  different identifier (`foo2`, `gs_foo`, ...), so compare normalized
  statements rather than only identifier strings. Fall back to `rg` over
  `TinylambOpt/` when the index has no candidates.
- Share lemmas through a module for the model they depend on. The proofs of
  individual goals can import that module directly.
- Treat declarations as the same lemma when their statements match after
  whitespace normalization and masking of the declared name, regardless of the
  declaration name or the `private` modifier. This covers both exact copies
  (same statement and same proof) and same-statement/different-proof variants.
  Do not keep a renamed or private clone in a goal file: publish one public
  declaration in the model's common module, import it from every user, and
  delete the local definition. Keep exactly one canonical name per statement.
- For corpus-wide duplicate audits use `scripts/kernel_dup_scan.py` on top of
  the lemma index: it groups declarations by canonical kernel type (plus
  ppExpr body for defs), which absorbs notation variants, name resolution,
  and alpha-renaming that source-text scans cannot. Before running it,
  refresh the coverage inputs it subtracts (stale tracker data causes
  duplicate filings): `scripts/dump_source_decls.py . /tmp/decls_all.json`,
  then `curl -sS "$TRACKER/api/issues?status=all&archived=all&limit=all" -o
  /tmp/all_issues.json` and `scripts/build_tracker_coverage.py
  /tmp/all_issues.json /tmp`. See the script docstrings for caveats.
- Prefer kernel-checked constructive proofs (e.g. `simp`, `omega`, `decide`)
  over `native_decide` / `bv_decide` in new proofs. `CheckProofs.lean`
  currently permits `_native.*_decide.ax_*` axioms for existing finite
  bit-vector/enumerative proofs, so avoid introducing large new
  `native_decide` blocks when a small constructive proof works.
- Do not add `set_option maxHeartbeats 0` or extreme `maxRecDepth` overrides to
  new proofs: keep the default elaborator limits, or when a proof genuinely
  needs extra budget, scope a finite bound with `set_option maxHeartbeats <N> in`
  (or `maxRecDepth <N> in`) on the specific declaration and comment why.
  Existing legacy/generated research proof files that carry module-level
  `set_option maxHeartbeats 0` / `set_option maxRecDepth 10000` are
  grandfathered; these elaborator options do not weaken kernel soundness (every
  proof term is still type-checked by the kernel and audited by `CheckProofs`),
  but they suppress elaborator timeout diagnostics and should be tightened when
  a module is refactored.
- Run `lake build` from this directory and use `scripts/verify_lean_goals.sh`
  to check registered proofs and counterexamples.
