# GoogleSQL compliance testdata

Vendored from [google/googlesql](https://github.com/google/googlesql)
`googlesql/compliance/testdata/*.test` (Apache-2.0).

Pin: `TINYLAMB_GOOGLESQL_VERSION` in CMakeLists.txt (currently `2026.7.2`).
Currently **278** upstream `*.test` files from that tag, plus locally authored
`optimizer_*.test` expectation suites (currently 14 files / 273 cases).

Re-fetch with:

```
python3 scripts/fetch_googlesql_compliance.py
```

The script pulls `googlesql/compliance/testdata/*.test` from that git tag.
It preserves local `optimizer_*.test` files.

Differential privacy / anonymization files are **not** copied. Every other
upstream `*.test` file outside the SKIP list in scripts/fetch_googlesql_compliance.py is included so tinylamb's SQL engine can grow against
the real golden corpus. Cases tinylamb cannot execute yet are expected to fail
the parameterized `googlesql_compliance_test` binary; they are not rewritten
to match local bugs.

The harness skips a case when:

- GoogleSQL is not built (`TINYLAMB_ENABLE_GOOGLESQL=OFF`),
- the SQL/name/features mention differential privacy or anonymization, or
- `CaseFeatureSupported()` rejects the case's `required_features` or `forbidden_features` tags.

## tinylamb optimizer expectations

Local optimizer cases can check result rows and stable plan fragments together
using repeatable `[plan_contains=...]` and `[plan_not_contains=...]` options.
When at least one plan assertion is present, `[mode=explain]` selects `EXPLAIN`
and `[mode=explain_analyze]` selects `EXPLAIN ANALYZE`; without a plan assertion,
the harness compares the query result and does not execute an explain command.
Fragment matching avoids brittle exact goldens for costs and timings.

`optimizer_arithmetic_high_expectations.test` ends with a clearly commented
section of typed-arithmetic cases: sign absorption (`-1 * col -> -col`),
repeated-addend folding (`col + col -> col * 2`), and add/multiply constant
reassociation on column operands. These rewrites live in the typed pass
(`RewriteTypedArithmetic`), which resolves column result types where the
schema-less expression rewriter cannot; the cases validate result rows and
stable plan fragments together end to end.
