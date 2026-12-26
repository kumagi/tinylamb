# `type/` — Layer 2 value/row/schema representation

`Value` tagged-union + `Row` + `Schema` + `Column`. Everything above
serializes through here; depends only on `common/`.

## Key files

- `value.{hpp,cpp}` (+ `common/value_type.hpp`, zero-dependency enum header
  moved from `type/` in Wave 10) — `ValueType{kNull/kInt64/kVarChar/kDouble/
  kDate/kArray/kBytes/kStruct/kNumeric/kTimestamp/kDatetime/kTime/kInterval}`
  (`kMaxValueType = kInterval`, `kValueTypeCount = 13`), inline 16B
  `TimestampValue` (`date.hpp`) and bounded `OwnedValuePayload` (including
  `Kind::kInterval = 3` for 24B `IntervalValue`) / `Value::IsVector()`,
  type-safe operators, `Serialize` / memcomparable encoding (index-key
  ordering; tags `12/13/14` for `kTimestamp/kDatetime/kTime`, `7` for
  `kInterval`), `CompareForOrderBy` (the ORDER BY total order).
- `numeric.{hpp,cpp}` — exact decimal `INT128` numeric representation and arithmetic.
- `vector.{hpp,cpp}` — vector embedding column (`SplitVectorBlock`, `"VSPL"` v2 container) used by `TlcsFile` and vector search.
- `collation.{hpp,cpp}` — **the comparison contract for ordering**:
  `Collation{kNone/kBinary/kCaseInsensitive}` decoded from `Value`'s tag
  (tag 3 is the unsigned marker, not a collation), `ResolveCollation`
  (either side folds, matching the `=` predicate),
  `ApplyCollation`/`ApplyKeyCollation` (ASCII-only fold, the one fold rule
  `expression::FoldCase` and `CanonicalDistinctValue` delegate to),
  `CompareVarCharForOrderBy` (fold + optional compliance ENUM ordering),
  `HasComplianceEnumRanks` / `RegisterComplianceEnumRanks` /
  `ScopedComplianceEnumRanks` / `MayBeComplianceEnumSpelling` /
  `VarCharBandMayContainComplianceEnum` / `AppendComplianceEnumSortKey`
  (compliance synthetic ENUM ordering is disabled by default in production so
  plain `VARCHAR` comparisons/sorts incur zero string-prefix checks; tests that
  exercise untagged synthetic ENUM ordering opt in explicitly),
  `CompareWithCollation`/`CompareUnderCollation`/`EqualUnderCollation`
  (peer equality with DISTINCT's NaN/-0.0 canonicalization; all recurse into
  `STRUCT`/`ARRAY`, where each nested text folds by its **own** tag so mixed
  tags still give a strict weak ordering that agrees with
  `CanonicalDistinctValue`, while a scalar pair folds when either side asks) and
  `SortKeyOrder` + `MakeSortKeyOrder` (NULL placement, direction, collation —
  what every sort-shaped operator resolves its keys through; `Observe` rejects
  mixed collations per field path, not only at top level; `Value::TryLess`, the
  order behind GREATEST/LEAST/MIN/MAX, does so for each part it reaches). No locale
  collation: a non-`binary` spec folds, non-ASCII keeps byte order.
- `row.{hpp,cpp}` — `Row{vector<Value>}`: `Serialize`/`Deserialize` (needs a
  `Schema`), `TryPeekInteger` (StatusOr<optional<int64_t>>; NULL/non-integer is
  nullopt, corruption is an error), `TryExtract` (checked projection),
  legacy throwing `Extract`/`operator+`
  (join concatenation).
- `schema.{hpp,cpp}`, `column.{hpp,cpp}` (`ValidateAndCoerceValue` stamps the
  declared collation over whatever tag a VARCHAR carries, top-level and nested;
  a container column without declared parts drops every nested collation;
  no legacy catalog decoder; the
  retired VARCHAR interval / text-domain / civil-kind bits fail closed, see
  `docs/value_storage.md`), `column_name.{hpp,cpp}` —
  `Schema{name, columns}` owns columns (deep copy; easy dangling diagnosis),
  `Offset(ColumnName)` lookup, `operator+` for join output. `ColumnName`
  handles qualified names (`users.id`).
- `constraint.{hpp,cpp}` (`kNotNull/kUnique/kPrimaryKey`), `function.hpp`
  (catalog function signatures), `date.*`, `interval.*`.
- `row_block_codec.{hpp,cpp}` — self-describing arbitrary-length `Row` / `Value`
  serialization (`EncodeSpillValue`/`DecodeSpillValue`, `EncodeSpillRow`/
  `DecodeSpillRow`, `EncodeRowBlock`, `WriteRowBlock`/`ReadRowBlock`, and
  `RowBlockCursor` / `RowBlockStreamReader`) used by the executor OOC sinks (`external_sorter`,
  `spillable_store`, `ooc_*_sink`, `chunk_codec`, `recursive_partitioner`) and
  by `update.cpp` / `foreign_key.cpp` (`RowPosition` persistence is handled
  separately via fixed-size encoding in `executor/detail/ooc/chunk_codec.cpp`).
  `SpillStore` itself stores raw byte blocks (no codec), and transaction
  write-set / MVCC version spills write raw bytes through `SpillStore` without
  this codec.

## Before reading code here

Flow is `Schema` define → `Row(Value…)` build → `RowPage` serialize →
`Schema` interpret. `Row::Deserialize` without the matching `Schema` is
meaningless. `Value` semantics is what `expression/differential_test.cpp`
pins across AST/Bytecode/JIT.

Note: `type/column.hpp -> page/row_position.hpp` (constants only) is an
allowlisted edge in `scripts/check_layering.py`.

Test: `./build/value_test`, `collation_test`, `row_test`, `schema_test`,
`constraint_test`, `row_block_codec_test`.
