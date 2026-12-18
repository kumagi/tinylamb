# Value storage

Current implementation, checked against `type/value.{hpp,cpp}`, `type/column.cpp`,
`type/row_block_codec.cpp`, `type/vector.{hpp,cpp}`, and `page/row_position.hpp`
on 2026-12-14.

## In-memory model

`Value` is packed to at most 32 bytes (`static_assert(sizeof(Value) <= 32)`, two
`Value` objects per 64-byte cache line) via `Value::ValueStorage`. It carries a
`ValueType`, a scalar / `std::string_view` / inline `Numeric128` (128-bit raw
bits plus 1-byte scale) union, a compact collation or unsigned tag packed into
tail padding, and `OwnedValuePayload`. VARCHAR and BYTES cells hold
`std::string_view`; they do not embed a `std::string`. The optional owner
points to a reference-counted string or immutable array/struct payload. Copies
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

## Explicit INTERVAL domain (audit correction, 2026-11-11)

A VARCHAR-shaped spelling is never sufficient to infer INTERVAL semantics.
Explicit interval values use semantic tag 4, retain field-wise
(months, days, nanoseconds) comparison, and have memcomparable key tag 7 with
three signed, sign-flipped big-endian 64-bit fields. Plain VARCHAR keeps byte
identity and byte ordering even for strings such as `2-0 0 0:0:0`.

Current `Column` encoding (`type/column.cpp` `operator<<`/`>>`) writes the full
8-bit `ValueType` (supporting `kStruct = 7` and `kNumeric = 8`) plus explicit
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
  `ValueType::kNumeric = 8` while staying byte-identical for types `0..7`)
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
