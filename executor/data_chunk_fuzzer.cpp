/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0. */

// Byte-driven DataChunk/ColumnVector fuzzing: every bulk path
// (AppendGather, AppendFrom(source,row), AppendFrom, AppendRowFromColumns) must
// produce exactly the same observable state as the scalar reference: row
// values (null bits included), row positions, per-column zone maps
// (initialized / null count / value count / min / max) and the column
// aggregates (BIT_AND/OR/XOR, LOGICAL_AND/OR) against a scalar fold.

#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <optional>
#include <string>
#include <vector>

#include "expression/data_chunk.hpp"
#include "expression/zone_map.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

struct Cursor {
  const uint8_t* data{};
  size_t size{};
  size_t pos{0};
  uint8_t Next() { return pos < size ? data[pos++] : 0; }
  [[nodiscard]] bool Done() const { return pos >= size; }
};

Value MakeInt(Cursor& c) {
  switch (c.Next() % 8) {
    case 0:
      return {};  // NULL
    case 1:
      return Value(int64_t{0});
    case 2:
      return Value(int64_t{-1});
    case 3:
      return Value(std::numeric_limits<int64_t>::min());
    case 4:
      return Value(std::numeric_limits<int64_t>::max());
    case 5:
      return Value(int64_t{-2});
    case 6:
      return Value(static_cast<int64_t>(c.Next()) - 128);
    default:
      return Value(static_cast<int64_t>(c.Next()) << 40);
  }
}

Value MakeDouble(Cursor& c) {
  const uint8_t kind = c.Next() % 12;
  if (kind == 0) {
    return {};  // NULL
  }
  if (kind == 1) {
    return Value(std::numeric_limits<double>::quiet_NaN());
  }
  if (kind == 2) {
    return Value(std::numeric_limits<double>::infinity());
  }
  if (kind == 3) {
    return Value(-std::numeric_limits<double>::infinity());
  }
  if (kind == 4) {
    return Value(-0.0);
  }
  return Value(static_cast<double>(static_cast<int64_t>(c.Next()) - 128) / 4.0);
}

Value MakeString(Cursor& c) {
  if (c.Next() % 8 == 0) {
    return {};  // NULL
  }
  const size_t len = c.Next() % 5;
  std::string s;
  for (size_t i = 0; i < len; ++i) {
    s.push_back(static_cast<char>(1 + (c.Next() % 60)));
  }
  return Value(std::move(s));
}

bool SameOptionalValue(const std::optional<Value>& a,
                       const std::optional<Value>& b) {
  return a.has_value() == b.has_value() && (!a.has_value() || *a == *b);
}

void CheckChunkMatches(const DataChunk& a, const DataChunk& b,
                       const std::string& tag) {
  // Name the failing bulk path: a bare assert only points back at this
  // function's line, forcing every finding to be re-bisected across the
  // three caller paths by hand.
  const auto fail = [&](const std::string& detail) {
    std::cerr << "CheckChunkMatches[" << tag << "]: " << detail << "\n"
              << std::flush;
    std::abort();
  };
  if (a.Size() != b.Size()) {
    fail("row count " + std::to_string(a.Size()) +
         " != " + std::to_string(b.Size()));
  }
  if (a.ColumnCount() != b.ColumnCount()) {
    fail("column count " + std::to_string(a.ColumnCount()) +
         " != " + std::to_string(b.ColumnCount()));
  }
  for (size_t row = 0; row < a.Size(); ++row) {
    if (Row left = a.RowAt(row); !(left == b.RowAt(row))) {
      fail("row " + std::to_string(row) + " values differ");
    }
    if (a.PositionAt(row) != b.PositionAt(row)) {
      fail("row " + std::to_string(row) + " position differs");
    }
  }
  for (size_t col = 0; col < a.ColumnCount(); ++col) {
    const ZoneMap& za = a.ZoneMapAt(col);
    const ZoneMap& zb = b.ZoneMapAt(col);
    const std::string where = "zone map col " + std::to_string(col);
    if (za.Initialized() != zb.Initialized()) {
      fail(where + " initialized flag differs");
    }
    if (za.NullCount() != zb.NullCount()) {
      fail(where + " null count differs");
    }
    if (za.ValueCount() != zb.ValueCount()) {
      fail(where + " value count differs");
    }
    if (!SameOptionalValue(za.Minimum(), zb.Minimum())) {
      fail(where + " minimum differs");
    }
    if (!SameOptionalValue(za.Maximum(), zb.Maximum())) {
      fail(where + " maximum differs");
    }
    if (a.ColumnAt(col).Type() == ValueType::kInt64) {
      if (!(a.AggregateBitAnd(col) == b.AggregateBitAnd(col))) {
        fail("col " + std::to_string(col) + " BIT_AND differs");
      }
      if (!(a.AggregateBitOr(col) == b.AggregateBitOr(col))) {
        fail("col " + std::to_string(col) + " BIT_OR differs");
      }
      if (!(a.AggregateBitXor(col) == b.AggregateBitXor(col))) {
        fail("col " + std::to_string(col) + " BIT_XOR differs");
      }
      if (!(a.AggregateLogicalAnd(col) == b.AggregateLogicalAnd(col))) {
        fail("col " + std::to_string(col) + " LOGICAL_AND differs");
      }
      if (!(a.AggregateLogicalOr(col) == b.AggregateLogicalOr(col))) {
        fail("col " + std::to_string(col) + " LOGICAL_OR differs");
      }
    }
  }
}

}  // namespace

namespace {
inline void Try(const uint8_t* data, size_t size, bool verbose) {
  if (size < 8) {
    return;
  }
  Cursor c{.data = data, .size = size};
  const Schema schema("chunk_fuzz", {Column("i", ValueType::kInt64),
                                     Column("d", ValueType::kDouble),
                                     Column("s", ValueType::kVarChar)});
  const size_t rows = 1 + (c.Next() % 24);
  DataChunk source(schema);
  std::vector<Row> model;
  model.reserve(rows);
  for (size_t row = 0; row < rows && !c.Done(); ++row) {
    Row r({MakeInt(c), MakeDouble(c), MakeString(c)});
    source.Append(r, RowPosition{static_cast<page_id_t>(row),
                                 static_cast<slot_t>(row * 2)});
    model.push_back(std::move(r));
  }

  // (1) scalar Append reference build.
  DataChunk scalar(schema);
  for (size_t row = 0; row < model.size(); ++row) {
    scalar.Append(model[row], source.PositionAt(row));
  }
  for (size_t row = 0; row < model.size(); ++row) {
    // assert() compiles away under NDEBUG (RelWithDebInfo fuzz builds); this
    // reference check must abort like CheckChunkMatches does.
    if (!(scalar.RowAt(row) == model[row])) {
      std::cerr << "scalar reference mismatch at row " << row << "\n"
                << std::flush;
      std::abort();
    }
  }

  // (2) Append(source, i) path.
  DataChunk row_by_row(schema, 0);
  for (size_t i = 0; i < source.Size(); ++i) {
    row_by_row.AppendFrom(source, i);
  }
  CheckChunkMatches(scalar, row_by_row, "AppendFrom(source,row)");

  // (3) AppendGather with a random selection vector.
  std::vector<uint32_t> selection;
  const size_t gather = 1 + (c.Next() % 32);
  selection.reserve(gather);
  for (size_t i = 0; i < gather && !c.Done() && source.Size() > 0; ++i) {
    selection.push_back(c.Next() % static_cast<uint32_t>(source.Size()));
  }
  DataChunk gathered(schema, 0);
  gathered.AppendGather(source, selection.data(), selection.size());
  DataChunk gathered_ref(schema, 0);
  for (const uint32_t idx : selection) {
    gathered_ref.Append(source.RowAt(idx), source.PositionAt(idx));
  }
  CheckChunkMatches(gathered_ref, gathered, "AppendGather");

  // (3b) AppendRowFromColumns over the source's column vectors.
  std::vector<const ColumnVector*> column_sources;
  column_sources.reserve(source.ColumnCount());
  for (size_t col = 0; col < source.ColumnCount(); ++col) {
    column_sources.push_back(&source.ColumnAt(col));
  }
  DataChunk from_columns(schema, 0);
  for (size_t i = 0; i < source.Size(); ++i) {
    from_columns.AppendRowFromColumns(column_sources, i, source.PositionAt(i));
  }
  CheckChunkMatches(scalar, from_columns, "AppendRowFromColumns");

  // assert() compiles away under NDEBUG (RelWithDebInfo fuzz builds); every
  // oracle check below must abort like CheckChunkMatches does.
  const auto check = [](bool ok, const char* what) {
    if (!ok) {
      std::cerr << "data_chunk oracle mismatch: " << what << "\n" << std::flush;
      std::abort();
    }
  };

  // (4) ColumnVector::AppendFrom matches scalar appends.
  for (size_t col = 0; col < source.ColumnCount(); ++col) {
    ColumnVector from_col(schema.GetColumn(col).Type(), 0);
    ColumnVector scalar_col(schema.GetColumn(col).Type(), 0);
    for (size_t i = 0; i < source.Size(); ++i) {
      from_col.AppendFrom(source.ColumnAt(col), i);
      scalar_col.Append(source.ColumnAt(col).ValueAt(i));
    }
    check(from_col.Size() == scalar_col.Size(), "AppendFrom size");
    for (size_t i = 0; i < from_col.Size(); ++i) {
      check(from_col.IsNull(i) == scalar_col.IsNull(i), "AppendFrom nullness");
      check(from_col.ValueAt(i) == scalar_col.ValueAt(i), "AppendFrom value");
    }
  }

  // (5) int column aggregates equal the scalar fold; an all-NULL (or empty)
  // input must yield NULL, any non-NULL input a non-NULL result.
  uint64_t bit_and = ~uint64_t{0};
  uint64_t bit_or = 0;
  uint64_t bit_xor = 0;
  bool bool_and = true;
  bool bool_or = false;
  bool any_non_null = false;
  for (size_t i = 0; i < source.Size(); ++i) {
    const Value v = source.ColumnAt(0).ValueAt(i);
    if (v.IsNull()) {
      continue;  // SQL aggregates skip NULL inputs.
    }
    any_non_null = true;
    const auto bits = static_cast<uint64_t>(v.value.int_value);
    bit_and &= bits;
    bit_or |= bits;
    bit_xor ^= bits;
    bool_and = bool_and && v.Truthy();
    bool_or = bool_or || v.Truthy();
  }
  const Value agg_and = source.AggregateBitAnd(0);
  const Value agg_or = source.AggregateBitOr(0);
  const Value agg_xor = source.AggregateBitXor(0);
  const Value agg_land = source.AggregateLogicalAnd(0);
  const Value agg_lor = source.AggregateLogicalOr(0);
  check(agg_and.IsNull() == !any_non_null, "BIT_AND nullness");
  check(agg_or.IsNull() == !any_non_null, "BIT_OR nullness");
  check(agg_xor.IsNull() == !any_non_null, "BIT_XOR nullness");
  check(agg_land.IsNull() == !any_non_null, "LOGICAL_AND nullness");
  check(agg_lor.IsNull() == !any_non_null, "LOGICAL_OR nullness");
  if (any_non_null) {
    check(std::bit_cast<uint64_t>(agg_and.value.int_value) == bit_and,
          "BIT_AND value");
    check(std::bit_cast<uint64_t>(agg_or.value.int_value) == bit_or,
          "BIT_OR value");
    check(std::bit_cast<uint64_t>(agg_xor.value.int_value) == bit_xor,
          "BIT_XOR value");
    check(agg_land.Truthy() == bool_and, "LOGICAL_AND value");
    check(agg_lor.Truthy() == bool_or, "LOGICAL_OR value");
  }
  (void)verbose;
}

}  // namespace
}  // namespace tinylamb

extern "C" [[maybe_unused]] int LLVMFuzzerTestOneInput(const uint8_t* data,
                                                       size_t size) {
  tinylamb::Try(data, size, false);
  return 0;
}
