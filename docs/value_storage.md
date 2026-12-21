# Value storage

Current implementation, checked against `type/value.{hpp,cpp}`, `type/column.cpp`,
`type/row_block_codec.cpp`, `type/vector.{hpp,cpp}`, and `page/row_position.hpp`
on 2026-12-21.

## In-memory model

`Value` is packed to at most 32 bytes (`static_assert(sizeof(Value) <= 32)`, two
`Value` objects per 64-byte cache line) via `Value::ValueStorage`. It carries a
`ValueType`, a scalar / `std::string_view` / inline `Numeric128` (128-bit raw
bits plus 1-byte scale) / inline 16-byte `TimestampValue` (`int64_t seconds`,
`int32_t nanos` in `[0, 999'999'999]`, 4 zero-padded reserved bytes) union, a
compact collation or unsigned tag packed into tail padding, and
`OwnedValuePayload`. VARCHAR and BYTES cells hold `std::string_view`; they do
not embed a `std::string`. The optional owner points to a reference-counted
string or immutable array/struct/interval payload (`ValuePayload::Kind::kInterval = 3`
stores the full 24-byte `IntervalValue` `{months, days, nanos}` so `sizeof(Value) <= 32`
holds without shrinking `int64_t` interval components). Copies
share owned payloads; mutation detaches shared strings. Scalar overwrite via
named setters releases owned payloads; `Row` stores `std::vector<Value>`,
`RowPosition` (`page/row_position.hpp`) is 16 bytes (`page_id` + `slot` +
padding), and `DataChunk` supports typed column storage, selection vectors and
NULL metadata.

A string view may be borrowed from a scan/arena or owned through the payload.
Borrowed views must not outlive their source. Retaining a row beyond a batch or
page lifetime requires the appropriate ownership/materialization path. Never
infer ownership merely from `ValueType::kVarChar` or move an owning string out
while another live view still depends on it.

## Hot-path contract

- Fixed-width comparison/arithmetic should not allocate.
- Scans and expressions should use views while their backing storage is alive.
- Joins and aggregates should prefer typed paths and avoid constructing strings
  in inner loops; fallback semantics must still match AST evaluation.
- Mutation must invalidate cached string hashes and preserve shared owners.
- NULL carries no readable scalar union member; check its tag first.

## Persistence

Object layout, pointers and reference counts are not the disk format.
`Value::Serialize` encodes a payload under its supplied type; row serialization
adds schema/null information. ARRAY payloads contain a count, element SQL type,
and per-element null/type/payload fields. `Row::DeserializeBounded` is the
bounded entry point for untrusted serialized rows. Persisted row values and
memcomparable index keys have different encodings and are not interchangeable.

Storage compatibility changes are allowed for the current development task.
Any new encoding still needs an explicit version/reader contract, malformed-input
checks and round-trip tests; do not silently reinterpret old bytes. Native
`Value` size and internal ownership choices are not a persistence guarantee.

## Native temporal types and transitional INTERVAL domain

`common/value_type.hpp` defines four native temporal tags (`kMaxValueType =
ValueType::kInterval`, `kValueTypeCount = 13`):

| `ValueType` | Tag | In-memory `Value` | `Value::Serialize` | Memcomparable |
|---|---:|---|---|---|
| `kTimestamp` | 9 | inline 16B `TimestampValue` (UTC) | 12B (BE `i64` sec + BE `u32` ns) | 13B (tag `12` + sign-flipped BE `i64` sec + BE `u32` ns) |
| `kDatetime` | 10 | inline 16B `TimestampValue` (civil) | 12B (BE `i64` sec + BE `u32` ns) | 13B (tag `13` + sign-flipped BE `i64` sec + BE `u32` ns) |
| `kTime` | 11 | inline 8B `int64_t` ns (`[0, 86400e9)`) | 8B (BE `i64` ns) | 9B (tag `14` + sign-flipped BE `i64` ns) |
| `kInterval` | 12 | `OwnedValuePayload` 24B `IntervalValue` | 24B (3 × BE `i64`: months, days, ns) | 25B (tag `7` + 3 × sign-flipped BE `i64`) |

Memcomparable tags `12`/`13`/`14` are distinct from `ValueType` ordinals
`9`/`10`/`11` (already used by vector, struct, and numeric keys). All four
native temporal types require semantic/collation tag `0`; `kTimestamp` and
`kDatetime` enforce `seconds` in `[kTimestampMinSeconds, kTimestampMaxSeconds]`
(matching `kDateMinDays..kDateMaxDays`) and `nanos` in `[0, 999'999'999]`, and
`kTime` enforces `[0, kTimeMaxNanos]`. Decoders fail closed with `kCorrupt` on
out-of-range values or non-zero collation tags. The row-block spill codec
(`type/row_block_codec.cpp`) encodes the same payload widths in host byte order
and charges `kInterval`'s payload overhead against `RowDecodeLimits`.

During the staged U3 migration, legacy `VARCHAR`-backed `TextDomain`,
`CivilKind`, `Column::interval_`, and `Value` semantic tag `4` remain accepted
alongside the native types (and memcomparable tag `7` still decodes to tagged
`VARCHAR` until upper-layer producers/consumers switch over and the legacy tags
are deleted). A VARCHAR-shaped spelling is never sufficient to infer INTERVAL
semantics. Explicit interval values retain field-wise
(months, days, nanoseconds) comparison, and have memcomparable key tag 7 with
three signed, sign-flipped big-endian 64-bit fields. Plain VARCHAR keeps byte
identity and byte ordering even for strings such as `2-0 0 0:0:0`.

Current `Column` encoding (`type/column.cpp` `operator<<`/`>>`) writes the full
8-bit `ValueType` (supporting `0..12`, up to `kMaxValueType = kInterval`) plus explicit
`flags` (`unsigned_`, `interval_`, `text_domain_`, `collation_`,
`numeric_kind_`), `integer_bits_`, `max_length_`, `numeric_precision_`,
`numeric_scale_`, `constraint_`, and `attr_flags` (`not_null_`,
`default_value_`, `is_vector_`, `is_bool_`, `civil_kind_` in bits 4–5, and bit
6 for recorded parts, bit 7 for the nested column format version). After the default value, a column with bit 6 set writes
a `u32` count and then its parts as columns of the same encoding: one unnamed
element for an ARRAY, the fields in order for a STRUCT, nested at most
`Column::kMaxNestingDepth` (32) deep. INSERT, UPDATE and MERGE coerce each
element or field to its part (`Column::ValidateAndCoerceValue`) and reject
other types. CREATE TABLE AS copies the parts of a selected column, and for an
ARRAY made from values reads them from the element type names the values carry
when the non-empty arrays agree (`Column::OfRuntimeSqlTypeName`). Columns
without bit 6 have no declared parts to coerce, for example a derived
STRUCT without field metadata. Bit 7 is required for ARRAY and STRUCT even
when bit 6 is clear, and forbidden for scalar columns. Reading an unversioned
nested column fails decoding. The scalar encoding is unchanged. Legacy catalog schemas are decoded
via `DecodeLegacyColumn`, where bit 3 marks INTERVAL, bits 0–2 hold `ValueType`,
bit 7 marks unsignedness (for INT64), bits 4–5 encode integer width
(0=64, 1=8, 2=16, 3=32), and bit 6 marks a declared text domain (with bit 4
distinguishing TIMESTAMP `0x50` from STRING `0x40`).

Both `Value::Serialize` (`EncodeValueTag` in `type/value.cpp`) and the row-block
spill codec (`EncodeValueImpl` in `type/row_block_codec.cpp`) share the same
1-byte self-describing `Value` / `ARRAY`-element tag layout:
- bits 0–2: `raw_type & 0x07U` (low 3 bits of `ValueType`)
- bits 3–5: semantic/collation tag `0..5` (`0=none`, `1=binary`, `2=CI`,
  `3=unsigned`, `4=interval`, `5=json` / `vector`)
- bit 6 (`0x40`): `(raw_type & 0x08U) << 3U` (bit 3 of `ValueType`, carrying
  `ValueType` `8..12` — `kNumeric` through `kInterval` — while staying
  byte-identical for types `0..7`; `13..15` remain rejected)
- bit 7 (`0x80`): reserved `0` (corrupt-stream guard in `DecodeValueTag`).
Old untagged values remain readable; older readers reject tagged encodings.
Recreate old interval tables that had only VARCHAR metadata; their previous
implicit string interpretation is no longer valid.

Schema-based row decoding restores the interval tag. Batch columns use boxed
values for intervals, and spill serialization retains semantic tags. Typed
VARCHAR scan filters and PAX builders decline interval schemas until they can
preserve that domain; ordinary row execution remains available.

## Split vector storage (`type/vector.{hpp,cpp}`)

Vector columns can persist a split BF16 representation (`"VSPL"` format v2) via
`SplitVectorBlock::WriteToFile` and `SplitVectorFileReader`. The format lays out
per-row `(page_id, slot)` keys, NULL/zero flags, norm bounds, error bounds, and
high-half BF16 values (`hi_stream`) before low-half residual bits (`lo_stream`),
allowing `SplitVectorFileReader::FilterRange` to evaluate coarse bounds from
`hi_stream` in memory and `pread` `lo_stream` only for boundary rows. Note that
`SplitVectorFileReader` currently lives in `type/` (`TYPE-11`) and loads
`row_keys_`, metadata vectors, and `hi_stream` into RAM on `Open()` without
`ProcessMemoryBudget` accounting.
