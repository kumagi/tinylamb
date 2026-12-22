/**
 * Copyright 2026 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <fuzzer/FuzzedDataProvider.h>
#ifdef __GLIBC__
#include <malloc.h>
#endif

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <system_error>
#include <unordered_map>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/set_operation.hpp"
#include "common/spill/spill_store.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/named_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/row_block_codec.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

class VectorSource final : public PipelineSource {
 public:
  VectorSource(std::vector<ValueType> types, std::vector<Row> rows)
      : types_(std::move(types)), rows_(std::move(rows)) {}

  Status Open(PipelineContext* /*ctx*/) override {
    idx_ = 0;
    return Status::kSuccess;
  }

  [[nodiscard]] bool IsTileNative() const noexcept override { return true; }

  StatusOr<bool> NextTile(PipelineContext* /*ctx*/, TileArena& arena,
                          TileView* out, size_t max_rows) override {
    out->Reset();
    if (idx_ >= rows_.size() || max_rows == 0) {
      return false;
    }
    const size_t take = std::min(max_rows, rows_.size() - idx_);
    DataChunk chunk;
    chunk.Initialize(types_, take);
    for (size_t i = 0; i < take; ++i) {
      chunk.Append(rows_[idx_ + i]);
    }
    RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, out));
    idx_ += take;
    return true;
  }

  [[nodiscard]] std::string Describe() const override { return "VectorSource"; }

 private:
  std::vector<ValueType> types_;
  std::vector<Row> rows_;
  size_t idx_{0};
};

std::string CanonicalRow(const Row& row) {
  std::ostringstream oss;
  for (size_t i = 0; i < row.values_.size(); ++i) {
    if (i > 0) {
      oss << '\x1f';
    }
    const Value& v = row[i];
    if (v.IsNull()) {
      oss << "NULL";
    } else if (v.type == ValueType::kDouble) {
      if (std::isnan(v.value.double_value)) {
        oss << "NaN";
      } else {
        double d = v.value.double_value == 0.0 ? 0.0 : v.value.double_value;
        oss << d;
      }
    } else {
      if (static_cast<int>(v.type) > static_cast<int>(ValueType::kBytes)) {
        (void)std::fprintf(stderr,
                           "BAD VALUE TYPE col=%zu/%zu type=%d int=%lld\n", i,
                           row.values_.size(), static_cast<int>(v.type),
                           static_cast<long long>(v.value.int_value));
        assert(false);
      }
      oss << static_cast<int>(v.type) << ':' << v.AsString();
    }
  }
  return oss.str();
}

std::vector<std::string> DrainSource(PipelineContext* ctx,
                                     const std::shared_ptr<PipelineSource>& src,
                                     bool sort_rows) {
  assert(src->Open(ctx) == Status::kSuccess);
  std::vector<std::string> out;
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  while (true) {
    tile.Reset();
    arena.Reset();
    auto res = src->NextTile(ctx, arena, &tile, 64);
    assert(res.HasValue());
    if (!res.Value()) {
      break;
    }
    for (uint32_t r = 0; r < tile.Size(); ++r) {
      out.push_back(CanonicalRow(tile.RowAt(r)));
    }
  }
  if (sort_rows) {
    std::sort(out.begin(), out.end());
  }
  return out;
}

std::unique_ptr<PipelineContext> MakeCtx(const std::filesystem::path& spill_dir,
                                         size_t grant_bytes,
                                         TransactionContext* txn = nullptr) {
  auto grant_res =
      QueryMemoryCoordinator::Global().AcquireGrant(grant_bytes, 0);
  assert(grant_res.HasValue());
  SpillStoreOptions opts;
  opts.temp_dir = spill_dir;
  opts.temp_dir_set = true;
  return std::make_unique<PipelineContext>(txn, grant_res.MoveValue(), 1, opts);
}

std::vector<Row> GenRows(FuzzedDataProvider& fdp, int count, int key_domain,
                         int payload_len) {
  std::vector<Row> rows;
  rows.reserve(static_cast<size_t>(count));
  for (int i = 0; i < count; ++i) {
    Value k = fdp.ConsumeIntegralInRange<int>(0, 7) == 0
                  ? Value()
                  : Value(fdp.ConsumeIntegralInRange<int64_t>(0, key_domain));
    Value v = fdp.ConsumeIntegralInRange<int>(0, 7) == 0
                  ? Value()
                  : Value(fdp.ConsumeIntegralInRange<int64_t>(-50, 50));
    Value s;
    if (fdp.ConsumeIntegralInRange<int>(0, 7) != 0) {
      std::string pad(static_cast<size_t>(payload_len),
                      static_cast<char>('a' + (i % 26)));
      pad += std::to_string(fdp.ConsumeIntegralInRange<int>(0, key_domain));
      s = Value(std::move(pad));
    }
    rows.emplace_back(std::vector<Value>{k, v, s});
  }
  return rows;
}

void FeedChunks(PipelineContext* ctx, PipelineSink* sink,
                const std::vector<ValueType>& types,
                const std::vector<Row>& rows, size_t batch_size) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  for (size_t i = 0; i < rows.size(); i += batch_size) {
    const size_t n = std::min(batch_size, rows.size() - i);
    DataChunk chunk;
    chunk.Initialize(types, n);
    for (size_t j = 0; j < n; ++j) {
      chunk.Append(rows[i + j]);
    }
    arena.Reset();
    TileView tile;
    assert(TileViewFromDataChunk(chunk, arena, &tile) == Status::kSuccess);
    assert(sink->ConsumeTile(ctx, 0, tile) == Status::kSuccess);
  }
}

size_t EstimateRowsBytes(const std::vector<Row>& rows) {
  size_t total = 0;
  for (const Row& r : rows) {
    total += EstimateRowMemoryBytes(r);
  }
  return total;
}

size_t EstimateSerializedBytes(const std::vector<std::string>& rows) {
  size_t total = 0;
  for (const std::string& s : rows) {
    total += s.size();
  }
  return total;
}

// ---------------------------------------------------------------------------
// Independent semantic reference models for every OOC sink (#38784).
// These check output semantics directly rather than relying solely on
// tight-budget vs generous-budget self-consistency.
// ---------------------------------------------------------------------------

void AssertRowsEqual(const char* label, const std::vector<std::string>& got,
                     const std::vector<std::string>& want) {
  if (got == want) {
    return;
  }
  (void)std::fprintf(stderr, "[%s] size got=%zu want=%zu\n", label, got.size(),
                     want.size());
  const size_t n = std::min<size_t>(std::max(got.size(), want.size()), 5);
  for (size_t i = 0; i < n; ++i) {
    (void)std::fprintf(stderr, "  [%zu] got=%s\n       want=%s\n", i,
                       i < got.size() ? got[i].c_str() : "<none>",
                       i < want.size() ? want[i].c_str() : "<none>");
  }
  assert(got == want);
}

int CompareSortValue(const Value& a, const Value& b, bool asc) {
  // Default SQL/GoogleSQL null order: ASC -> NULLS FIRST, DESC -> NULLS LAST.
  const bool nulls_first = asc;
  if (a.IsNull() && b.IsNull()) {
    return 0;
  }
  if (a.IsNull()) {
    return nulls_first ? -1 : 1;
  }
  if (b.IsNull()) {
    return nulls_first ? 1 : -1;
  }
  int cmp = 0;
  if (a.type == ValueType::kInt64 && b.type == ValueType::kInt64) {
    cmp = (a.value.int_value < b.value.int_value)
              ? -1
              : (a.value.int_value > b.value.int_value ? 1 : 0);
  } else if (a.type == ValueType::kVarChar && b.type == ValueType::kVarChar) {
    const int c = a.AsStringView().compare(b.AsStringView());
    cmp = (c < 0) ? -1 : (c > 0 ? 1 : 0);
  } else {
    cmp = (a < b) ? -1 : (b < a ? 1 : 0);
  }
  return asc ? cmp : -cmp;
}

std::vector<std::string> ModelSort(const std::vector<Row>& rows, bool asc0,
                                   bool asc1, std::optional<size_t> limit,
                                   size_t offset) {
  std::vector<const Row*> order;
  order.reserve(rows.size());
  for (const Row& r : rows) {
    order.push_back(&r);
  }
  std::stable_sort(
      order.begin(), order.end(), [asc0, asc1](const Row* a, const Row* b) {
        if (const int c0 = CompareSortValue((*a)[0], (*b)[0], asc0); c0 != 0) {
          return c0 < 0;
        }
        if (const int c1 = CompareSortValue((*a)[2], (*b)[2], asc1); c1 != 0) {
          return c1 < 0;
        }
        return CompareSortValue((*a)[1], (*b)[1], true) < 0;
      });
  std::vector<std::string> out;
  const size_t start = std::min(offset, order.size());
  const size_t end =
      limit.has_value() ? std::min(order.size(), start + *limit) : order.size();
  out.reserve(end - start);
  for (size_t i = start; i < end; ++i) {
    out.push_back(CanonicalRow(*order[i]));
  }
  return out;
}

std::vector<std::string> ModelDistinct(const std::vector<Row>& rows,
                                       bool full_row) {
  std::vector<std::string> out;
  if (full_row) {
    std::set<std::string> seen;
    for (const Row& r : rows) {
      seen.insert(CanonicalRow(r));
    }
    out.assign(seen.begin(), seen.end());
    return out;
  }
  // Key-column DISTINCT on (k, v): preserve the first-seen row for each key.
  std::set<std::pair<std::optional<int64_t>, std::optional<int64_t>>> seen_keys;
  for (const Row& r : rows) {
    const std::optional<int64_t> k =
        r[0].IsNull() ? std::nullopt : std::optional<int64_t>(r[0].AsInt64());
    const std::optional<int64_t> v =
        r[1].IsNull() ? std::nullopt : std::optional<int64_t>(r[1].AsInt64());
    if (seen_keys.emplace(k, v).second) {
      out.push_back(CanonicalRow(r));
    }
  }
  std::sort(out.begin(), out.end());
  return out;
}

std::vector<std::string> ModelGroupAgg(const std::vector<Row>& rows,
                                       bool with_distinct) {
  struct GroupState {
    int64_t count_star{0};
    int64_t sum_v{0};
    int64_t min_v{0};
    int64_t max_v{0};
    bool has_v{false};
    std::set<int64_t> distinct_v;
  };
  std::map<std::optional<int64_t>, GroupState> groups;
  for (const Row& r : rows) {
    const std::optional<int64_t> k =
        r[0].IsNull() ? std::nullopt : std::optional<int64_t>(r[0].AsInt64());
    GroupState& g = groups[k];
    ++g.count_star;
    if (!r[1].IsNull()) {
      const int64_t v = r[1].AsInt64();
      g.sum_v += v;
      if (!g.has_v) {
        g.min_v = v;
        g.max_v = v;
        g.has_v = true;
      } else {
        g.min_v = std::min(g.min_v, v);
        g.max_v = std::max(g.max_v, v);
      }
      if (with_distinct) {
        g.distinct_v.insert(v);
      }
    }
  }
  std::vector<std::string> out;
  out.reserve(groups.size());
  for (const auto& [k, g] : groups) {
    std::vector<Value> vals;
    vals.reserve(with_distinct ? 6 : 5);
    vals.push_back(k.has_value() ? Value(*k) : Value());
    vals.emplace_back(g.count_star);
    vals.push_back(g.has_v ? Value(g.sum_v) : Value());
    vals.push_back(g.has_v ? Value(g.min_v) : Value());
    vals.push_back(g.has_v ? Value(g.max_v) : Value());
    if (with_distinct) {
      vals.emplace_back(static_cast<int64_t>(g.distinct_v.size()));
    }
    out.push_back(CanonicalRow(Row(std::move(vals))));
  }
  std::sort(out.begin(), out.end());
  return out;
}

std::vector<std::string> ModelHashJoin(const std::vector<Row>& left_rows,
                                       const std::vector<Row>& right_rows,
                                       JoinKind kind, bool null_safe) {
  auto keys_match = [null_safe](const Value& l, const Value& r) -> bool {
    if (l.IsNull() || r.IsNull()) {
      return null_safe && l.IsNull() && r.IsNull();
    }
    return l.AsInt64() == r.AsInt64();
  };
  auto concat_rows = [](const Row* l, const Row* r) -> Row {
    std::vector<Value> vals;
    vals.reserve(6);
    for (size_t i = 0; i < 3; ++i) {
      vals.push_back(l != nullptr ? (*l)[i] : Value());
    }
    for (size_t i = 0; i < 3; ++i) {
      vals.push_back(r != nullptr ? (*r)[i] : Value());
    }
    return Row(std::move(vals));
  };

  std::vector<bool> right_matched(right_rows.size(), false);
  std::vector<std::string> out;
  for (const Row& l : left_rows) {
    bool l_matched = false;
    for (size_t ri = 0; ri < right_rows.size(); ++ri) {
      if (keys_match(l[0], right_rows[ri][0])) {
        l_matched = true;
        right_matched[ri] = true;
        if (kind == JoinKind::kInner || kind == JoinKind::kLeftOuter ||
            kind == JoinKind::kRightOuter || kind == JoinKind::kFullOuter) {
          out.push_back(CanonicalRow(concat_rows(&l, &right_rows[ri])));
        }
      }
    }
    if ((kind == JoinKind::kSemi && l_matched) ||
        (kind == JoinKind::kAnti && !l_matched)) {
      out.push_back(CanonicalRow(l));
    } else if ((kind == JoinKind::kLeftOuter || kind == JoinKind::kFullOuter) &&
               !l_matched) {
      out.push_back(CanonicalRow(concat_rows(&l, nullptr)));
    }
  }
  if (kind == JoinKind::kRightOuter || kind == JoinKind::kFullOuter) {
    for (size_t ri = 0; ri < right_rows.size(); ++ri) {
      if (!right_matched[ri]) {
        out.push_back(CanonicalRow(concat_rows(nullptr, &right_rows[ri])));
      }
    }
  }
  std::sort(out.begin(), out.end());
  return out;
}

std::vector<std::string> ModelSetOp(const std::vector<Row>& left_rows,
                                    const std::vector<Row>& right_rows,
                                    SetOperationKind kind) {
  std::map<std::string, size_t> left_counts;
  std::map<std::string, size_t> right_counts;
  for (const Row& r : left_rows) {
    ++left_counts[CanonicalRow(r)];
  }
  for (const Row& r : right_rows) {
    ++right_counts[CanonicalRow(r)];
  }
  std::vector<std::string> out;
  switch (kind) {
    case SetOperationKind::kUnion: {
      std::set<std::string> keys;
      for (const auto& [k, _] : left_counts) {
        keys.insert(k);
      }
      for (const auto& [k, _] : right_counts) {
        keys.insert(k);
      }
      out.assign(keys.begin(), keys.end());
      break;
    }
    case SetOperationKind::kIntersect: {
      for (const auto& [k, _] : left_counts) {
        if (right_counts.contains(k)) {
          out.push_back(k);
        }
      }
      break;
    }
    case SetOperationKind::kIntersectAll: {
      for (const auto& [k, lc] : left_counts) {
        if (auto it = right_counts.find(k); it != right_counts.end()) {
          const size_t n = std::min(lc, it->second);
          for (size_t i = 0; i < n; ++i) {
            out.push_back(k);
          }
        }
      }
      break;
    }
    case SetOperationKind::kExcept: {
      for (const auto& [k, _] : left_counts) {
        if (!right_counts.contains(k)) {
          out.push_back(k);
        }
      }
      break;
    }
    case SetOperationKind::kExceptAll: {
      for (const auto& [k, lc] : left_counts) {
        const size_t rc =
            right_counts.contains(k) ? right_counts.at(k) : size_t{0};
        if (lc > rc) {
          for (size_t i = 0; i < lc - rc; ++i) {
            out.push_back(k);
          }
        }
      }
      break;
    }
    default:
      break;
  }
  std::sort(out.begin(), out.end());
  return out;
}

std::vector<std::string> ModelWindow(const std::vector<Row>& rows) {
  std::map<std::optional<int64_t>, std::vector<const Row*>> parts;
  for (const Row& r : rows) {
    const std::optional<int64_t> k =
        r[0].IsNull() ? std::nullopt : std::optional<int64_t>(r[0].AsInt64());
    parts[k].push_back(&r);
  }
  std::vector<std::string> out;
  out.reserve(rows.size());
  for (auto& [_, part] : parts) {
    std::stable_sort(part.begin(), part.end(), [](const Row* a, const Row* b) {
      if (const int c0 = CompareSortValue((*a)[1], (*b)[1], true); c0 != 0) {
        return c0 < 0;
      }
      return CompareSortValue((*a)[2], (*b)[2], true) < 0;
    });
    int64_t part_sum = 0;
    bool part_has_v = false;
    for (const Row* r : part) {
      if (!(*r)[1].IsNull()) {
        part_sum += (*r)[1].AsInt64();
        part_has_v = true;
      }
    }
    const auto part_cnt = static_cast<int64_t>(part.size());
    for (size_t i = 0; i < part.size(); ++i) {
      const Row& r = *part[i];
      std::vector<Value> vals = {r[0],
                                 r[1],
                                 r[2],
                                 Value(static_cast<int64_t>(i + 1)),
                                 part_has_v ? Value(part_sum) : Value(),
                                 Value(part_cnt)};
      out.push_back(CanonicalRow(Row(std::move(vals))));
    }
  }
  std::sort(out.begin(), out.end());
  return out;
}

}  // namespace
}  // namespace tinylamb

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  using namespace tinylamb;
  if (size < 8) {
    return 0;
  }
  FuzzedDataProvider fdp(data, size);

  const std::filesystem::path dir = std::filesystem::temp_directory_path() /
                                    ("ooc_sinks_fuzz_" + RandomString(10));
  std::error_code ec;
  std::filesystem::create_directories(dir, ec);

  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});
  const std::vector<ValueType> types = {ValueType::kInt64, ValueType::kInt64,
                                        ValueType::kVarChar};

  const int op = fdp.ConsumeIntegralInRange<int>(0, 5);
  const int nrows = fdp.ConsumeIntegralInRange<int>(1, 300);
  const int key_domain = fdp.ConsumeIntegralInRange<int>(1, 20);
  const int payload_len = fdp.ConsumeIntegralInRange<int>(8, 180);
  const auto tight_budget =
      fdp.ConsumeIntegralInRange<size_t>(size_t{16} * 1024, size_t{64} * 1024);
  const auto batch_size = fdp.ConsumeIntegralInRange<size_t>(1, 32);

  std::vector<Row> rows = GenRows(fdp, nrows, key_domain, payload_len);

  const size_t query_used_before = ProcessMemoryBudget::Global().QueryUsed();
#ifdef __GLIBC__
  const size_t heap_before = mallinfo2().uordblks;
#endif

  if (op == 0) {
    // OocSortSink: compare generous in-memory vs tight-budget spilled!
    const bool asc0 = fdp.ConsumeBool();
    const bool asc1 = fdp.ConsumeBool();
    const bool has_limit = fdp.ConsumeBool();
    const std::optional<size_t> limit =
        has_limit
            ? std::optional<size_t>(fdp.ConsumeIntegralInRange<size_t>(0, 40))
            : std::nullopt;
    const size_t offset =
        has_limit ? fdp.ConsumeIntegralInRange<size_t>(0, 15) : 0;

    auto run_sort = [&](size_t grant_bytes, uint64_t* spilled_bytes = nullptr) {
      auto ctx = MakeCtx(dir, grant_bytes);
      std::vector<OocSortSink::KeySpec> keys;
      OocSortSink::KeySpec k0;
      k0.expression = ColumnValueExp("k");
      k0.ascending = asc0;
      k0.column_slot = 0;
      OocSortSink::KeySpec k1;
      k1.expression = ColumnValueExp("s");
      k1.ascending = asc1;
      k1.column_slot = 2;
      OocSortSink::KeySpec k2;
      k2.expression = ColumnValueExp("v");
      k2.ascending = true;
      k2.column_slot = 1;
      keys.push_back(k0);
      keys.push_back(k1);
      keys.push_back(k2);

      OocSortSink sink(keys, schema, limit, offset);
      assert(sink.Init(ctx.get(), 1) == Status::kSuccess);
      FeedChunks(ctx.get(), &sink, types, rows, batch_size);
      auto src = sink.Finalize(ctx.get());
      assert(src.HasValue());
      auto out = DrainSource(ctx.get(), src.Value(), /*sort_rows=*/false);
      src.Value().reset();
      const auto stats = ctx->spill_store.Stats();
      assert(stats.current_active_bytes == 0);
      if (spilled_bytes != nullptr) {
        *spilled_bytes = stats.bytes_written;
      }
      return out;
    };

    const auto model = ModelSort(rows, asc0, asc1, limit, offset);
    auto expected = run_sort(64ULL * 1024 * 1024);
    AssertRowsEqual("sort-model", expected, model);
    uint64_t tight_spilled_bytes = 0;
    auto actual = run_sort(tight_budget, &tight_spilled_bytes);
    AssertRowsEqual("sort-budget", actual, expected);
    if (!has_limit && EstimateRowsBytes(rows) > tight_budget * 4U) {
      assert(tight_spilled_bytes > 0);
    }
  } else if (op == 1) {
    // OocDistinctSink: full-row or key-col DISTINCT
    const bool full_row = fdp.ConsumeBool();
    std::vector<slot_t> key_cols =
        full_row ? std::vector<slot_t>{} : std::vector<slot_t>{0, 1};
    auto run_distinct = [&](size_t grant_bytes,
                            uint64_t* spilled_bytes = nullptr) {
      auto ctx = MakeCtx(dir, grant_bytes);
      OocDistinctSink sink(schema, key_cols);
      assert(sink.Init(ctx.get(), 1) == Status::kSuccess);
      FeedChunks(ctx.get(), &sink, types, rows, batch_size);
      auto src = sink.Finalize(ctx.get());
      assert(src.HasValue());
      auto out = DrainSource(ctx.get(), src.Value(), /*sort_rows=*/true);
      src.Value().reset();
      const auto stats = ctx->spill_store.Stats();
      assert(stats.current_active_bytes == 0);
      if (spilled_bytes != nullptr) {
        *spilled_bytes = stats.bytes_written;
      }
      return out;
    };
    const auto model = ModelDistinct(rows, full_row);
    auto expected = run_distinct(64ULL * 1024 * 1024);
    AssertRowsEqual("distinct-model", expected, model);
    uint64_t tight_spilled_bytes = 0;
    auto actual = run_distinct(tight_budget, &tight_spilled_bytes);
    AssertRowsEqual("distinct-budget", actual, expected);
    if (EstimateSerializedBytes(expected) > tight_budget * 4U) {
      assert(tight_spilled_bytes > 0);
    }
  } else if (op == 2) {
    // OocGroupAggSink: GROUP BY k, COUNT(*), SUM(v), MIN(v), MAX(v),
    // COUNT(DISTINCT v)
    const bool with_distinct = fdp.ConsumeBool();
    auto run_agg = [&](size_t grant_bytes, uint64_t* spilled_bytes = nullptr) {
      auto ctx = MakeCtx(dir, grant_bytes);
      std::vector<Expression> group_keys = {ColumnValueExp("k")};
      std::vector<Expression> aggs = {
          AggregateExpressionExp(AggregationType::kCount, Expression()),
          AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")),
          AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("v")),
          AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("v")),
      };
      std::vector<Column> out_cols = {
          Column("k", ValueType::kInt64),  Column("c", ValueType::kInt64),
          Column("s", ValueType::kInt64),  Column("mn", ValueType::kInt64),
          Column("mx", ValueType::kInt64),
      };
      if (with_distinct) {
        aggs.push_back(AggregateExpressionExp(AggregationType::kCount,
                                              ColumnValueExp("v"),
                                              /*distinct=*/true));
        out_cols.emplace_back("cd", ValueType::kInt64);
      }
      Schema out_schema("agg", std::move(out_cols));
      OocGroupAggSink sink(schema, std::move(group_keys), std::move(aggs),
                           out_schema);
      assert(sink.Init(ctx.get(), 1) == Status::kSuccess);
      FeedChunks(ctx.get(), &sink, types, rows, batch_size);
      auto src = sink.Finalize(ctx.get());
      assert(src.HasValue());
      auto out = DrainSource(ctx.get(), src.Value(), /*sort_rows=*/true);
      src.Value().reset();
      const auto stats = ctx->spill_store.Stats();
      assert(stats.current_active_bytes == 0);
      if (spilled_bytes != nullptr) {
        *spilled_bytes = stats.bytes_written;
      }
      return out;
    };
    const auto model = ModelGroupAgg(rows, with_distinct);
    auto expected = run_agg(64ULL * 1024 * 1024);
    AssertRowsEqual("agg-model", expected, model);
    uint64_t tight_spilled_bytes = 0;
    auto actual = run_agg(tight_budget, &tight_spilled_bytes);
    AssertRowsEqual("agg-budget", actual, expected);
    if (EstimateSerializedBytes(expected) > tight_budget * 4U) {
      assert(tight_spilled_bytes > 0);
    }
  } else if (op == 3) {
    // OocHashBuildSink + OocAdaptiveHashProbeSource across JoinKinds
    const int nright = fdp.ConsumeIntegralInRange<int>(1, 200);
    std::vector<Row> right_rows = GenRows(fdp, nright, key_domain, payload_len);
    const JoinKind kinds[] = {JoinKind::kInner,      JoinKind::kLeftOuter,
                              JoinKind::kRightOuter, JoinKind::kFullOuter,
                              JoinKind::kSemi,       JoinKind::kAnti};
    const JoinKind kind = kinds[fdp.ConsumeIntegralInRange<size_t>(0, 5)];
    const bool null_safe = fdp.ConsumeBool();
    const bool build_left = fdp.ConsumeBool();

    const auto& build_rows = build_left ? rows : right_rows;
    const auto& probe_rows = build_left ? right_rows : rows;
    auto run_join = [&](size_t grant_bytes, uint64_t* spilled_bytes = nullptr) {
      auto ctx = MakeCtx(dir, grant_bytes);
      OocHashJoinSpec spec;
      spec.left_cols = {0};
      spec.right_cols = {0};
      spec.left_schema = schema;
      spec.right_schema = schema;
      spec.kind = kind;
      spec.key_null_safe = {null_safe};
      spec.build_left = build_left;
      auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));

      OocHashBuildSink build_sink(jctx);
      assert(build_sink.Init(ctx.get(), 1) == Status::kSuccess);
      FeedChunks(ctx.get(), &build_sink, types, build_rows, batch_size);
      auto build_done = build_sink.Finalize(ctx.get());
      assert(build_done.HasValue());

      auto probe_src = std::make_shared<VectorSource>(types, probe_rows);
      auto join_src = std::make_shared<OocAdaptiveHashProbeSource>(
          jctx, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{});
      auto out = DrainSource(ctx.get(), join_src, /*sort_rows=*/true);
      join_src.reset();
      jctx.reset();
      const auto stats = ctx->spill_store.Stats();
      assert(stats.current_active_bytes == 0);
      if (spilled_bytes != nullptr) {
        *spilled_bytes = stats.bytes_written;
      }
      return out;
    };

    const auto model = ModelHashJoin(rows, right_rows, kind, null_safe);
    auto expected = run_join(64ULL * 1024 * 1024);
    AssertRowsEqual("join-model", expected, model);
    uint64_t tight_spilled_bytes = 0;
    auto actual = run_join(tight_budget, &tight_spilled_bytes);
    AssertRowsEqual("join-budget", actual, expected);
    if (EstimateRowsBytes(build_rows) > tight_budget * 4U) {
      assert(tight_spilled_bytes > 0);
    }
  } else if (op == 4) {
    // OocSetOpCoordinator: UNION, INTERSECT [ALL], EXCEPT [ALL]
    const int nright = fdp.ConsumeIntegralInRange<int>(1, 200);
    std::vector<Row> right_rows = GenRows(fdp, nright, key_domain, payload_len);
    const SetOperationKind kinds[] = {
        SetOperationKind::kUnion, SetOperationKind::kIntersect,
        SetOperationKind::kIntersectAll, SetOperationKind::kExcept,
        SetOperationKind::kExceptAll};
    const SetOperationKind kind =
        kinds[fdp.ConsumeIntegralInRange<size_t>(0, 4)];

    auto run_setop = [&](size_t grant_bytes,
                         uint64_t* spilled_bytes = nullptr) {
      auto ctx = MakeCtx(dir, grant_bytes);
      auto coord = std::make_shared<OocSetOpCoordinator>(
          kind, schema, std::vector<Schema>{schema, schema});
      OocSetOpInputSink s0(coord, 0, /*is_final=*/false, nullptr);
      OocSetOpInputSink s1(coord, 1, /*is_final=*/true, nullptr);
      assert(s0.Init(ctx.get(), 1) == Status::kSuccess);
      FeedChunks(ctx.get(), &s0, types, rows, batch_size);
      assert(s0.Finalize(ctx.get()).HasValue());
      assert(s1.Init(ctx.get(), 1) == Status::kSuccess);
      FeedChunks(ctx.get(), &s1, types, right_rows, batch_size);
      auto src = s1.Finalize(ctx.get());
      assert(src.HasValue());
      auto out = DrainSource(ctx.get(), src.Value(), /*sort_rows=*/true);
      src.Value().reset();
      coord.reset();
      const auto stats = ctx->spill_store.Stats();
      assert(stats.current_active_bytes == 0);
      if (spilled_bytes != nullptr) {
        *spilled_bytes = stats.bytes_written;
      }
      return out;
    };

    const auto model = ModelSetOp(rows, right_rows, kind);
    auto expected = run_setop(64ULL * 1024 * 1024);
    AssertRowsEqual("setop-model", expected, model);
    uint64_t tight_spilled_bytes = 0;
    auto actual = run_setop(tight_budget, &tight_spilled_bytes);
    AssertRowsEqual("setop-budget", actual, expected);
    if (EstimateSerializedBytes(expected) > tight_budget * 4U) {
      assert(tight_spilled_bytes > 0);
    }
  } else {
    // OocWindowSink: PARTITION BY k ORDER BY v ASC, s ASC with ROW_NUMBER,
    // SUM(v) OVER (PARTITION BY k), COUNT(*) OVER (PARTITION BY k).
    const Schema out_schema(
        "win",
        {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
         Column("s", ValueType::kVarChar), Column("rn", ValueType::kInt64),
         Column("sv", ValueType::kInt64), Column("cnt", ValueType::kInt64)});
    auto make_outputs = []() {
      std::vector<WindowOrderTerm> order_by = {
          {.expression = ColumnValueExp("v"), .ascending = true},
          {.expression = ColumnValueExp("s"), .ascending = true},
      };
      return std::vector<NamedExpression>{
          NamedExpression(
              "rn", WindowFunctionCallExp("ROW_NUMBER", {},
                                          {ColumnValueExp("k")}, order_by)),
          NamedExpression("sv",
                          WindowFunctionCallExp("SUM", {ColumnValueExp("v")},
                                                {ColumnValueExp("k")}, {})),
          NamedExpression("cnt",
                          WindowFunctionCallExp("COUNT", {ColumnValueExp("*")},
                                                {ColumnValueExp("k")}, {})),
      };
    };
    auto run_window = [&](size_t grant_bytes,
                          uint64_t* spilled_bytes = nullptr) {
      TransactionContext txn_ctx(Transaction{}, nullptr);
      auto ctx = MakeCtx(dir, grant_bytes, &txn_ctx);
      OocWindowSink sink(schema, out_schema, make_outputs(),
                         /*preserve_input_order=*/false,
                         /*spill_capable_plan=*/true);
      assert(sink.Init(ctx.get(), 1) == Status::kSuccess);
      FeedChunks(ctx.get(), &sink, types, rows, batch_size);
      auto src = sink.Finalize(ctx.get());
      assert(src.HasValue());
      auto out = DrainSource(ctx.get(), src.Value(), /*sort_rows=*/true);
      src.Value().reset();
      const auto stats = ctx->spill_store.Stats();
      assert(stats.current_active_bytes == 0);
      if (spilled_bytes != nullptr) {
        *spilled_bytes = stats.bytes_written;
      }
      return out;
    };

    const auto model = ModelWindow(rows);
    auto expected = run_window(64ULL * 1024 * 1024);
    AssertRowsEqual("window-model", expected, model);
    uint64_t tight_spilled_bytes = 0;
    auto actual = run_window(tight_budget, &tight_spilled_bytes);
    AssertRowsEqual("window-budget", actual, expected);
  }

  assert(ProcessMemoryBudget::Global().QueryUsed() == query_used_before);

#ifdef __GLIBC__
  const size_t heap_after = mallinfo2().uordblks;
  if (heap_after > heap_before) {
    // Real heap delta after full cleanup must not leak megabytes.
    assert(heap_after - heap_before < 32ULL * 1024 * 1024);
  }
#endif

  std::filesystem::remove_all(dir, ec);
  return 0;
}
