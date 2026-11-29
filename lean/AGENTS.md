# Working on Lean proofs

- Write Lean module documentation, declaration docstrings, and proof comments
  in English. Put a module doc comment immediately after the imports in each
  new or updated Lean file. For a proof, state the claim, its relevant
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
  and alpha-renaming that source-text scans cannot.
- Run `lake build` from this directory and use `scripts/verify_lean_goals.sh`
  to check registered proofs and counterexamples.
