/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/join_ce.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <set>
#include <span>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "expression/binary_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "index/index.hpp"
#include "index/index_schema.hpp"
#include "index/lsm_index.hpp"
#include "page/page_lsm_store.hpp"
#include "page/page_manager.hpp"
#include "plan/cascades.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/ir/column_id.hpp"
#include "plan/output_statistics.hpp"
#include "table/stats/lp_bound.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace plan_detail {

inline constexpr uint64_t kFjBinSeed = 0x544C464A42494E39ULL;
inline constexpr size_t kMaxFjVars = 12;
inline constexpr size_t kMaxFjMcvBins = 8;
inline constexpr size_t kMaxFjRangeBins = 32;
inline constexpr size_t kMaxFjTotalBins = kMaxFjMcvBins + kMaxFjRangeBins;
inline constexpr size_t kMaxFjSampleStrideRows = 256;
inline constexpr size_t kMaxIbjsQueryProbes = 128;
inline constexpr size_t kMaxIbjsStepsPerKey = 64;
inline constexpr size_t kMaxIbjsIndexBytes = size_t{32} << 20;
inline constexpr size_t kMaxIbjsIndexRuns = 4;

int ResolveColInSchema(const Schema& sc, const ColumnName& cn) {
  const int off = cn.schema.empty() ? -1 : sc.Offset(cn);
  return off >= 0 ? off : sc.Offset(ColumnName("", cn.name));
}

bool IsMaskBitOn(std::span<const uint8_t> mask, uint64_t bit) noexcept {
  const size_t byte = static_cast<size_t>(bit >> 3U);
  return byte < mask.size() &&
         (mask[byte] & static_cast<uint8_t>(1U << (bit & 7U))) != 0;
}

bool IsConstTrue(const Expression& e) {
  return e != nullptr && e->Type() == TypeTag::kConstantValue &&
         !ContainsParameterSlot(e) && e->AsConstantValue().GetValue().Truthy();
}

bool IsNullOrNan(const Value& v) noexcept {
  return v.IsNull() ||
         (v.type == ValueType::kDouble && std::isnan(v.value.double_value));
}

std::optional<double> ValueToBinDouble(const Value& v) noexcept {
  if (v.IsNull()) {
    return std::nullopt;
  }
  switch (v.type) {
    case ValueType::kInt64:
      return v.IsUnsigned()
                 ? static_cast<double>(static_cast<uint64_t>(v.value.int_value))
                 : static_cast<double>(v.value.int_value);
    case ValueType::kDate:
    case ValueType::kTime:
      return static_cast<double>(v.value.int_value);
    case ValueType::kDouble:
      return std::isnan(v.value.double_value)
                 ? std::nullopt
                 : std::optional<double>(v.value.double_value);
    case ValueType::kTimestamp:
    case ValueType::kDatetime: {
      const TimestampValue ts = v.value.timestamp_value;
      return static_cast<double>(ts.seconds) * 1e9 +
             static_cast<double>(ts.nanos);
    }
    default:
      return std::nullopt;
  }
}

bool IsIntegralBinType(ValueType vt) noexcept {
  return vt == ValueType::kInt64 || vt == ValueType::kDate ||
         vt == ValueType::kTime;
}

struct JoinCeRelSnap {
  std::string alias;
  size_t rel_bit{0};
  const Table* table{nullptr};
  const TableStatistics* stats{nullptr};
  double base_rows{0.0};
  double est_rows{0.0};
  std::vector<Expression> filters;
  Schema eval_schema;
  std::vector<Expression> eval_preds;
  std::vector<uint16_t> eval_touched_slots;
  double unverified_sel{1.0};
  bool valid{false};
  struct FilteredSample {
    std::once_flag once;
    std::atomic<bool> ready{false};
    bool has_filter{false};
    bool usable{false};
    std::vector<size_t> surviving_rows;
    size_t evaluated_rows{0};
  };
  mutable std::shared_ptr<FilteredSample> sample{
      std::make_shared<FilteredSample>()};
  std::shared_ptr<FilteredSampleCache> sample_cache;
};

struct FilteredSampleCache {
  static constexpr size_t kMaxEntries = 64;
  struct Entry {
    std::shared_ptr<const RowSampleData> rsd;
    Schema eval_schema;
    std::vector<Expression> eval_preds;
    std::shared_ptr<JoinCeRelSnap::FilteredSample> result;
  };
  std::mutex mu;
  std::unordered_map<const RowSampleData*, std::vector<Entry>> by_sample;
  size_t count{0};
};

bool SameFilteredSampleKey(const FilteredSampleCache::Entry& e,
                           const Schema& sc,
                           const std::vector<Expression>& preds) {
  if (e.eval_schema.Name() != sc.Name() ||
      e.eval_schema.ColumnCount() != sc.ColumnCount() ||
      e.eval_preds.size() != preds.size()) {
    return false;
  }
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    if (!cascades::ColumnStructEquals(e.eval_schema.GetColumn(i),
                                      sc.GetColumn(i))) {
      return false;
    }
  }
  for (size_t i = 0; i < preds.size(); ++i) {
    if (!cascades::ExprStructEquals(e.eval_preds[i], preds[i])) {
      return false;
    }
  }
  return true;
}

bool CanCacheFilteredSamplePreds(const std::vector<Expression>& preds) {
  return std::ranges::all_of(preds, [](const Expression& p) {
    return p != nullptr && !ContainsParameterSlot(p) &&
           !ContainsVolatileCall(p) && !ExpressionContainsQuery(p);
  });
}

int CompareAsciiFold(std::string_view a, std::string_view b) noexcept {
  const size_t n = std::min(a.size(), b.size());
  for (size_t i = 0; i < n; ++i) {
    const auto ca = static_cast<unsigned char>(AsciiToLower(a[i]));
    const auto cb = static_cast<unsigned char>(AsciiToLower(b[i]));
    if (ca != cb) {
      return ca < cb ? -1 : 1;
    }
  }
  return a.size() < b.size() ? -1 : (a.size() > b.size() ? 1 : 0);
}

uint8_t ComputeRelBaseFlags(const cascades::Group& sgrp) {
  const bool has_scan = std::ranges::any_of(
      sgrp.expressions, [](const cascades::LogicalExpression& e) {
        return e.operation == cascades::LogicalOperator::kScan;
      });
  return static_cast<uint8_t>(
      (sgrp.tag.empty() ? 1U : 0U) | (!sgrp.sample_barrier ? 2U : 0U) |
      (!sgrp.branch_local ? 4U : 0U) | (has_scan ? 8U : 0U));
}

struct JoinCeEq {
  uint8_t r1{0};
  uint16_t c1{0};
  uint8_t r2{0};
  uint16_t c2{0};
};

struct JoinCeNonEq {
  uint16_t mask{0};
  Expression expr;
};

struct JoinCeSnapshot {
  std::vector<JoinCeRelSnap> rels;
  std::vector<JoinCeEq> eqs;
  std::vector<JoinCeNonEq> non_eqs;  // Non-equi join conjuncts + subset masks.
  const Transaction* txn{nullptr};
  const PageManager* pm{nullptr};
};

enum class PredMatch : uint8_t { kFalse = 0, kTrue = 1, kUnknown = 2 };

template <typename IsTruncFn>
PredMatch EvalPredsOnRow(const Row& row, const Schema& sc,
                         const std::vector<Expression>& preds,
                         const std::vector<uint16_t>& touched,
                         IsTruncFn&& is_trunc) {
  for (const uint16_t slot : touched) {
    if (is_trunc(slot)) {
      return PredMatch::kUnknown;
    }
  }
  for (const Expression& p : preds) {
    const StatusOr<Value> rv = p->TryEvaluate(row, sc);
    if (!rv.HasValue() || rv.Value().IsNull() || !rv.Value().Truthy()) {
      return PredMatch::kFalse;
    }
  }
  return PredMatch::kTrue;
}

void EnsureFilteredRowSample(const JoinCeRelSnap& rel) {
  if (rel.sample->ready.load(std::memory_order_acquire)) {
    return;
  }
  JoinCeRelSnap::FilteredSample& fs = *rel.sample;
  std::call_once(fs.once, [&]() {
    if (!rel.valid || rel.stats == nullptr) {
      fs.ready.store(true, std::memory_order_release);
      return;
    }
    const auto& rsd_ptr = rel.stats->RowSampleDataPtr();
    if (!rsd_ptr || rsd_ptr->rows.empty()) {
      fs.ready.store(true, std::memory_order_release);
      return;
    }
    const RowSampleData& rsd = *rsd_ptr;
    const size_t ncols = rel.eval_schema.ColumnCount();
    const bool allow_cache = rel.sample_cache != nullptr &&
                             CanCacheFilteredSamplePreds(rel.eval_preds);
    if (allow_cache) {
      std::lock_guard<std::mutex> lk(rel.sample_cache->mu);
      if (const auto it = rel.sample_cache->by_sample.find(rsd_ptr.get());
          it != rel.sample_cache->by_sample.end()) {
        for (const FilteredSampleCache::Entry& e : it->second) {
          if (SameFilteredSampleKey(e, rel.eval_schema, rel.eval_preds)) {
            fs.has_filter = e.result->has_filter;
            fs.usable = e.result->usable;
            fs.surviving_rows = e.result->surviving_rows;
            fs.evaluated_rows = e.result->evaluated_rows;
            fs.ready.store(true, std::memory_order_release);
            return;
          }
        }
      }
    }
    struct SimpleBinPred {
      size_t slot{0};
      BinaryOperation op{BinaryOperation::kEquals};
      Value rhs;
      bool ci_varchar{false};
    };
    std::vector<Expression> sample_preds;
    std::vector<int> is_not_null_slots;
    std::vector<int> is_null_slots;
    std::vector<SimpleBinPred> simple_bins;
    std::vector<uint16_t> touched;
    for (const Expression& p : rel.eval_preds) {
      bool ok = true;
      for (const ColumnName& cn : p->TouchedColumns()) {
        const int off = ResolveColInSchema(rel.eval_schema, cn);
        if (off < 0 || static_cast<size_t>(off) >= ncols ||
            rsd.IsColumnElided(static_cast<size_t>(off))) {
          ok = false;
          break;
        }
        touched.push_back(static_cast<uint16_t>(off));
      }
      if (ok) {
        if (p->Type() == TypeTag::kUnaryExp && p->AsUnaryExpression().Child() &&
            p->AsUnaryExpression().Child()->Type() == TypeTag::kColumnValue) {
          const UnaryOperation uop = p->AsUnaryExpression().Op();
          if (uop == UnaryOperation::kIsNotNull ||
              uop == UnaryOperation::kIsNull) {
            const int off =
                ResolveColInSchema(rel.eval_schema, p->AsUnaryExpression()
                                                        .Child()
                                                        ->AsColumnValue()
                                                        .GetColumnName());
            if (off >= 0 && static_cast<size_t>(off) < ncols) {
              if (uop == UnaryOperation::kIsNotNull) {
                is_not_null_slots.push_back(off);
              } else {
                is_null_slots.push_back(off);
              }
              continue;
            }
          }
        }
        if (p->Type() == TypeTag::kBinaryExp) {
          const auto& bin = p->AsBinaryExpression();
          const BinaryOperation op = bin.Op();
          const bool rel_op = op == BinaryOperation::kEquals ||
                              op == BinaryOperation::kNotEquals ||
                              op == BinaryOperation::kLessThan ||
                              op == BinaryOperation::kLessThanEquals ||
                              op == BinaryOperation::kGreaterThan ||
                              op == BinaryOperation::kGreaterThanEquals;
          if (rel_op && bin.Left() && bin.Right()) {
            const bool lcol = bin.Left()->Type() == TypeTag::kColumnValue &&
                              bin.Right()->Type() == TypeTag::kConstantValue;
            const bool rcol = bin.Right()->Type() == TypeTag::kColumnValue &&
                              bin.Left()->Type() == TypeTag::kConstantValue;
            if (lcol || rcol) {
              const Expression& ce = lcol ? bin.Left() : bin.Right();
              const Expression& ve = lcol ? bin.Right() : bin.Left();
              if (dynamic_cast<const ParameterSlot*>(ve.get()) != nullptr) {
                sample_preds.push_back(p);
                continue;
              }
              const int off = ResolveColInSchema(
                  rel.eval_schema, ce->AsColumnValue().GetColumnName());
              const Value& rhs = ve->AsConstantValue().GetValue();
              if (off >= 0 && static_cast<size_t>(off) < ncols &&
                  !rhs.IsNull()) {
                const Column& col =
                    rel.eval_schema.GetColumn(static_cast<size_t>(off));
                const ValueType vt = col.Type();
                const bool scalar_ok =
                    col.Type() == rhs.type &&
                    col.IsUnsigned() == rhs.IsUnsigned() &&
                    (vt == ValueType::kInt64 || vt == ValueType::kDate ||
                     vt == ValueType::kTime || vt == ValueType::kTimestamp ||
                     vt == ValueType::kDatetime ||
                     (vt == ValueType::kBytes && !col.IsVector() &&
                      !rhs.IsVector()) ||
                     (vt == ValueType::kVarChar && !rhs.IsJson() &&
                      rhs.Collation() == 0 && col.GetCollation() <= 2));
                if (scalar_ok) {
                  BinaryOperation eff_op = op;
                  if (rcol) {
                    if (op == BinaryOperation::kLessThan) {
                      eff_op = BinaryOperation::kGreaterThan;
                    } else if (op == BinaryOperation::kLessThanEquals) {
                      eff_op = BinaryOperation::kGreaterThanEquals;
                    } else if (op == BinaryOperation::kGreaterThan) {
                      eff_op = BinaryOperation::kLessThan;
                    } else if (op == BinaryOperation::kGreaterThanEquals) {
                      eff_op = BinaryOperation::kLessThanEquals;
                    }
                  }
                  simple_bins.push_back(
                      SimpleBinPred{static_cast<size_t>(off), eff_op, rhs,
                                    vt == ValueType::kVarChar &&
                                        CollationOf(col.GetCollation()) ==
                                            Collation::kCaseInsensitive});
                  continue;
                }
              }
            }
          }
        }
        sample_preds.push_back(p);
      }
    }
    std::ranges::sort(touched);
    touched.erase(std::ranges::unique(touched).begin(), touched.end());
    fs.has_filter = !sample_preds.empty() || !is_not_null_slots.empty() ||
                    !is_null_slots.empty() || !simple_bins.empty();
    const bool any_trunc = rsd.HasAnyCellTruncated();
    fs.surviving_rows.reserve(std::min<size_t>(rsd.rows.size(), 512));
    for (size_t ri = 0; ri < rsd.rows.size(); ++ri) {
      const Row& row = rsd.rows[ri];
      if (row.Count() != ncols) {
        continue;
      }
      if (!fs.has_filter) {
        ++fs.evaluated_rows;
        fs.surviving_rows.push_back(ri);
        continue;
      }
      if (any_trunc) {
        bool has_trunc = false;
        for (const uint16_t slot : touched) {
          if (rsd.IsCellTruncated(ri, slot, ncols)) {
            has_trunc = true;
            break;
          }
        }
        if (has_trunc) {
          continue;
        }
      }
      bool fail = false;
      for (const int slot : is_not_null_slots) {
        if (row[static_cast<size_t>(slot)].IsNull()) {
          fail = true;
          break;
        }
      }
      if (!fail) {
        for (const int slot : is_null_slots) {
          if (!row[static_cast<size_t>(slot)].IsNull()) {
            fail = true;
            break;
          }
        }
      }
      if (!fail) {
        for (const SimpleBinPred& sb : simple_bins) {
          const Value& lv = row[sb.slot];
          if (lv.IsNull() || lv.type != sb.rhs.type ||
              lv.IsUnsigned() != sb.rhs.IsUnsigned()) {
            fail = true;
            break;
          }
          int cmp = 0;
          switch (sb.rhs.type) {
            case ValueType::kInt64:
              if (sb.rhs.IsUnsigned()) {
                const auto l = static_cast<uint64_t>(lv.value.int_value);
                const auto r = static_cast<uint64_t>(sb.rhs.value.int_value);
                cmp = l < r ? -1 : (l > r ? 1 : 0);
              } else {
                cmp =
                    lv.value.int_value < sb.rhs.value.int_value
                        ? -1
                        : (lv.value.int_value > sb.rhs.value.int_value ? 1 : 0);
              }
              break;
            case ValueType::kDate:
            case ValueType::kTime:
              cmp = lv.value.int_value < sb.rhs.value.int_value
                        ? -1
                        : (lv.value.int_value > sb.rhs.value.int_value ? 1 : 0);
              break;
            case ValueType::kTimestamp:
            case ValueType::kDatetime: {
              const auto& lts = lv.value.timestamp_value;
              const auto& rts = sb.rhs.value.timestamp_value;
              if (lts.seconds != rts.seconds) {
                cmp = lts.seconds < rts.seconds ? -1 : 1;
              } else {
                cmp = lts.nanos < rts.nanos ? -1
                                            : (lts.nanos > rts.nanos ? 1 : 0);
              }
              break;
            }
            case ValueType::kBytes:
              if (lv.IsVector()) {
                fail = true;
                break;
              }
              cmp = std::string_view(lv.value.varchar_value)
                        .compare(sb.rhs.value.varchar_value);
              break;
            case ValueType::kVarChar: {
              if (lv.IsJson() || lv.Collation() != 0) {
                const Expression p = BinaryExpressionExp(
                    ConstantValueExp(lv), sb.op, ConstantValueExp(sb.rhs));
                const PredMatch pm =
                    EvalPredsOnRow(row, rel.eval_schema, {p}, {},
                                   [](uint16_t) noexcept { return false; });
                if (pm != PredMatch::kTrue) {
                  fail = true;
                  break;
                }
                continue;
              }
              cmp = sb.ci_varchar ? CompareAsciiFold(lv.value.varchar_value,
                                                     sb.rhs.value.varchar_value)
                                  : std::string_view(lv.value.varchar_value)
                                        .compare(sb.rhs.value.varchar_value);
              break;
            }
            default:
              fail = true;
              break;
          }
          if (fail) {
            break;
          }
          bool ok = false;
          switch (sb.op) {
            case BinaryOperation::kEquals:
              ok = cmp == 0;
              break;
            case BinaryOperation::kNotEquals:
              ok = cmp != 0;
              break;
            case BinaryOperation::kLessThan:
              ok = cmp < 0;
              break;
            case BinaryOperation::kLessThanEquals:
              ok = cmp <= 0;
              break;
            case BinaryOperation::kGreaterThan:
              ok = cmp > 0;
              break;
            case BinaryOperation::kGreaterThanEquals:
              ok = cmp >= 0;
              break;
            default:
              ok = false;
              break;
          }
          if (!ok) {
            fail = true;
            break;
          }
        }
      }
      if (fail) {
        ++fs.evaluated_rows;
        continue;
      }
      const PredMatch pm =
          sample_preds.empty()
              ? PredMatch::kTrue
              : EvalPredsOnRow(row, rel.eval_schema, sample_preds, {},
                               [](uint16_t) noexcept { return false; });
      if (pm == PredMatch::kUnknown) {
        continue;
      }
      ++fs.evaluated_rows;
      if (pm == PredMatch::kTrue) {
        fs.surviving_rows.push_back(ri);
      }
    }
    fs.usable = fs.evaluated_rows > 0;
    fs.ready.store(true, std::memory_order_release);
    if (allow_cache) {
      std::lock_guard<std::mutex> lk(rel.sample_cache->mu);
      if (rel.sample_cache->count < FilteredSampleCache::kMaxEntries) {
        auto& bucket = rel.sample_cache->by_sample[rsd_ptr.get()];
        const bool dup = std::ranges::any_of(bucket, [&](const auto& e) {
          return SameFilteredSampleKey(e, rel.eval_schema, rel.eval_preds);
        });
        if (!dup) {
          auto cached = std::make_shared<JoinCeRelSnap::FilteredSample>();
          cached->has_filter = fs.has_filter;
          cached->usable = fs.usable;
          cached->surviving_rows = fs.surviving_rows;
          cached->evaluated_rows = fs.evaluated_rows;
          cached->ready.store(true, std::memory_order_release);
          bucket.push_back(FilteredSampleCache::Entry{
              rsd_ptr, rel.eval_schema, rel.eval_preds, std::move(cached)});
          ++rel.sample_cache->count;
        }
      }
    }
  });
}

std::shared_ptr<JoinCeSnapshot> BuildJoinCeSnapshot(
    const cascades::Memo& memo, const std::vector<std::string>& rels,
    const std::vector<Expression>& conj_exprs,
    const cascades::RuleContext& context,
    std::vector<uint64_t>* out_filter_versions,
    const std::shared_ptr<FilteredSampleCache>& sample_cache = nullptr) {
  if (rels.size() < 2 || rels.size() > stats::kMaxLpQueryRels) {
    return nullptr;
  }
  auto snap = std::make_shared<JoinCeSnapshot>();
  snap->rels.reserve(rels.size());
  if (context.transaction != nullptr) {
    snap->txn = &context.transaction->txn_;
    snap->pm = context.transaction->txn_.GetPageManager();
  }
  std::unordered_map<std::string, uint8_t> rel_to_idx;
  rel_to_idx.reserve(rels.size() * 2);
  if (out_filter_versions != nullptr) {
    out_filter_versions->clear();
    out_filter_versions->reserve(rels.size());
  }
  for (const std::string& rel : rels) {
    if (!memo.ContainsRelation({rel})) {
      return nullptr;
    }
    const cascades::GroupId sg = memo.FindGroup({rel});
    if (sg == cascades::kInvalidGroup || sg >= memo.GroupCount()) {
      return nullptr;
    }
    const auto bit = memo.RelBits({rel}).MinBit();
    if (!bit.has_value()) {
      return nullptr;
    }
    const auto idx = static_cast<uint8_t>(snap->rels.size());
    rel_to_idx.emplace(rel, idx);
    const cascades::Group& sgrp = memo.Get(sg);
    if (out_filter_versions != nullptr) {
      out_filter_versions->push_back(sgrp.filter_version);
    }
    JoinCeRelSnap rs;
    rs.alias = rel;
    rs.rel_bit = *bit;
    const bool is_base_scan =
        sgrp.tag.empty() && !sgrp.sample_barrier && !sgrp.branch_local &&
        std::ranges::any_of(
            sgrp.expressions, [](const cascades::LogicalExpression& e) {
              return e.operation == cascades::LogicalOperator::kScan;
            });
    const auto tit = context.tables.find(rel);
    const auto sit = context.statistics.find(rel);
    // A filtered sample on another relation can enable FactorJoin even when
    // this relation has no sample. Its pre-insert zero counts must not turn
    // the whole subset into an estimated empty join.
    if (is_base_scan && tit != context.tables.end() && tit->second != nullptr &&
        sit != context.statistics.end() && sit->second != nullptr &&
        HasUsableMeasuredColumns(*sit->second)) {
      rs.table = tit->second.get();
      rs.stats = sit->second.get();
      rs.base_rows = static_cast<double>(rs.stats->Rows());
      const Schema& phys = rs.table->GetSchema();
      rs.eval_schema = phys.Name() == rel ? phys : phys.WithName(rel);
      if (sgrp.filter) {
        for (const Expression& fc : SplitConjuncts(sgrp.filter)) {
          rs.filters.push_back(fc);
        }
      }
      std::vector<Expression> unverified;
      for (const Expression& f : rs.filters) {
        if (!f) {
          continue;
        }
        bool ok = f->IsSafeForSampleEval();
        if (ok) {
          for (const ColumnName& cn : f->TouchedColumns()) {
            const int off = ResolveColInSchema(rs.eval_schema, cn);
            if (off < 0 ||
                static_cast<size_t>(off) >= rs.eval_schema.ColumnCount()) {
              ok = false;
              break;
            }
            rs.eval_touched_slots.push_back(static_cast<uint16_t>(off));
          }
        }
        if (ok) {
          rs.eval_preds.push_back(f);
        } else {
          unverified.push_back(f);
        }
      }
      std::ranges::sort(rs.eval_touched_slots);
      rs.eval_touched_slots.erase(
          std::ranges::unique(rs.eval_touched_slots).begin(),
          rs.eval_touched_slots.end());
      if (!unverified.empty()) {
        rs.unverified_sel =
            std::clamp(rs.stats->EstimateSelectivity(
                           rs.eval_schema, CombineConjuncts(unverified)),
                       0.0, 1.0);
      }
      const double sel =
          rs.filters.empty()
              ? 1.0
              : std::clamp(rs.stats->EstimateSelectivity(
                               rs.eval_schema, CombineConjuncts(rs.filters)),
                           0.0, 1.0);
      rs.est_rows = rs.base_rows * sel;
      rs.sample_cache = sample_cache;
      rs.valid = true;
    }
    snap->rels.push_back(std::move(rs));
  }

  auto resolve_col = [&](const Expression& e, uint8_t* out_r,
                         uint16_t* out_c) -> bool {
    if (!e || e->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const ColumnName& cn = e->AsColumnValue().GetColumnName();
    if (cn.name.empty() || cn.name == "*") {
      return false;
    }
    if (!cn.schema.empty()) {
      const auto it = rel_to_idx.find(cn.schema);
      if (it == rel_to_idx.end() || !snap->rels[it->second].valid) {
        return false;
      }
      const int off = snap->rels[it->second].table->GetSchema().Offset(
          ColumnName("", cn.name));
      if (off < 0) {
        return false;
      }
      *out_r = it->second;
      *out_c = static_cast<uint16_t>(off);
      return true;
    }
    bool found = false;
    for (uint8_t i = 0; i < snap->rels.size(); ++i) {
      if (!snap->rels[i].valid) {
        continue;
      }
      const int off =
          snap->rels[i].table->GetSchema().Offset(ColumnName("", cn.name));
      if (off >= 0) {
        if (found) {
          return false;
        }
        *out_r = i;
        *out_c = static_cast<uint16_t>(off);
        found = true;
      }
    }
    return found;
  };

  auto expr_rel_mask = [&](const Expression& e) -> uint16_t {
    uint16_t mask = 0;
    for (const ColumnName& cn : e->TouchedColumns()) {
      uint8_t r = 0;
      uint16_t c = 0;
      if (!resolve_col(ColumnValueExp(cn), &r, &c)) {
        // Never charge a residual involving an invalid relation to a smaller
        // subset just because its remaining columns resolved.
        return 0;
      }
      mask |= static_cast<uint16_t>(uint16_t{1} << r);
    }
    return mask;
  };

  std::vector<Expression> flat;
  for (const Expression& raw : conj_exprs) {
    for (const Expression& fc : SplitConjuncts(raw)) {
      flat.push_back(fc);
    }
  }
  std::set<std::pair<uint16_t, std::string>> seen_non_eqs;
  for (const Expression& c : flat) {
    if (!c || IsConstTrue(c)) {
      continue;
    }
    if (c->Type() == TypeTag::kBinaryExp &&
        c->AsBinaryExpression().Op() == BinaryOperation::kEquals) {
      uint8_t r1 = 0;
      uint8_t r2 = 0;
      uint16_t c1 = 0;
      uint16_t c2 = 0;
      if (resolve_col(c->AsBinaryExpression().Left(), &r1, &c1) &&
          resolve_col(c->AsBinaryExpression().Right(), &r2, &c2) && r1 != r2) {
        const Column& m1 = snap->rels[r1].table->GetSchema().GetColumn(c1);
        const Column& m2 = snap->rels[r2].table->GetSchema().GetColumn(c2);
        if (m1.Type() == m2.Type() &&
            (m1.Type() != ValueType::kInt64 ||
             m1.IsUnsigned() == m2.IsUnsigned()) &&
            CollationOf(m1.GetCollation()) == CollationOf(m2.GetCollation())) {
          if (r1 > r2) {
            std::swap(r1, r2);
            std::swap(c1, c2);
          }
          const bool dup =
              std::ranges::any_of(snap->eqs, [&](const JoinCeEq& p) noexcept {
                return p.r1 == r1 && p.c1 == c1 && p.r2 == r2 && p.c2 == c2;
              });
          if (!dup) {
            snap->eqs.push_back(JoinCeEq{r1, c1, r2, c2});
          }
          continue;
        }
      }
    }
    const uint16_t mask = expr_rel_mask(c);
    if (std::popcount(mask) >= 2 &&
        seen_non_eqs.emplace(mask, c->ToString()).second) {
      snap->non_eqs.push_back(JoinCeNonEq{mask, c});
    }
  }
  return snap;
}

int FindProjPos(const Cs2CorrelatedSample& cs2, uint16_t slot) noexcept {
  const auto it = std::ranges::lower_bound(cs2.proj_cols, slot);
  return (it != cs2.proj_cols.end() && *it == slot)
             ? static_cast<int>(it - cs2.proj_cols.begin())
             : -1;
}

struct Cs2RelFilterEval {
  Schema proj_schema;
  std::vector<Expression> preds;
  std::vector<uint16_t> touched_proj;
  double unverified_sel{1.0};
  bool usable{true};
};

Cs2RelFilterEval BuildCs2FilterEval(const JoinCeRelSnap& rel,
                                    const Cs2CorrelatedSample& cs2) {
  Cs2RelFilterEval out;
  std::vector<Column> pcols;
  pcols.reserve(cs2.proj_cols.size());
  const Schema& phys = rel.table->GetSchema();
  for (const uint16_t pc : cs2.proj_cols) {
    if (pc >= phys.ColumnCount()) {
      out.usable = false;
      return out;
    }
    pcols.push_back(phys.GetColumn(pc));
  }
  out.proj_schema = Schema(rel.alias, std::move(pcols));
  out.unverified_sel = rel.unverified_sel;
  std::vector<Expression> extra_unverified;
  const bool has_elided = !cs2.elided_proj_mask.empty();
  for (const Expression& p : rel.eval_preds) {
    bool ok = true;
    for (const ColumnName& cn : p->TouchedColumns()) {
      const int off = ResolveColInSchema(rel.eval_schema, cn);
      if (off < 0) {
        ok = false;
        break;
      }
      const int pp = FindProjPos(cs2, static_cast<uint16_t>(off));
      if (pp < 0 || (has_elided && IsMaskBitOn(cs2.elided_proj_mask,
                                               static_cast<uint64_t>(pp)))) {
        ok = false;
        break;
      }
      out.touched_proj.push_back(static_cast<uint16_t>(pp));
    }
    if (ok) {
      out.preds.push_back(p);
    } else {
      extra_unverified.push_back(p);
    }
  }
  std::ranges::sort(out.touched_proj);
  out.touched_proj.erase(std::ranges::unique(out.touched_proj).begin(),
                         out.touched_proj.end());
  if (!extra_unverified.empty()) {
    out.unverified_sel *=
        std::clamp(rel.stats->EstimateSelectivity(
                       rel.eval_schema, CombineConjuncts(extra_unverified)),
                   0.0, 1.0);
  }
  return out;
}

const Cs2CorrelatedSample* FindCs2ForKey(
    const JoinCeRelSnap& rel, const std::vector<uint16_t>& key_cols) {
  if (!rel.valid || rel.stats == nullptr || rel.stats->IsSampled() ||
      rel.stats->ExtendedStats() == nullptr) {
    return nullptr;
  }
  if (rel.stats->ModificationCount() * 4 > rel.stats->Rows() + 16) {
    return nullptr;
  }
  const Cs2CorrelatedSample* best = nullptr;
  for (const ExtendedStatEntry& e : *rel.stats->ExtendedStats()) {
    if (e.is_sampled) {
      continue;
    }
    const auto* cs2 = std::get_if<Cs2CorrelatedSample>(&e.payload);
    if (cs2 == nullptr || cs2->hash_seed != kCs2HashSeed ||
        cs2->hash_algo != kCs2HashAlgoV1 || cs2->source_nn_rows == 0 ||
        cs2->key_cols != key_cols) {
      continue;
    }
    bool all_in_proj = true;
    for (const uint16_t kc : key_cols) {
      const int pp = FindProjPos(*cs2, kc);
      if (pp < 0 ||
          (!cs2->elided_proj_mask.empty() &&
           IsMaskBitOn(cs2->elided_proj_mask, static_cast<uint64_t>(pp)))) {
        all_in_proj = false;
        break;
      }
    }
    if (all_in_proj &&
        (best == nullptr || cs2->threshold_u64 > best->threshold_u64)) {
      best = cs2;
    }
  }
  return best;
}

// Estimates an inner join of 2 relations (or >=3 on a single shared 1-col EC)
// via Stats v9 CS2 correlated samples. For binary joins, evaluates safe
// residual non-equi predicates whose columns are projected in both CS2 samples
// directly on matched (sr_a, sr_b) pairs to preserve key-to-residual
// correlation; remaining predicates are appended to `uncovered_non_eqs`.
std::optional<double> EstimateSubsetCs2(
    const JoinCeSnapshot& snap, const std::vector<uint8_t>& sub_rels,
    const std::vector<JoinCeEq>& sub_eqs,
    std::span<const JoinCeNonEq* const> sub_non_eqs,
    std::vector<const JoinCeNonEq*>* uncovered_non_eqs) {
  if (uncovered_non_eqs != nullptr) {
    uncovered_non_eqs->clear();
  }
  auto mark_all_uncovered = [&]() {
    if (uncovered_non_eqs != nullptr) {
      uncovered_non_eqs->assign(sub_non_eqs.begin(), sub_non_eqs.end());
    }
  };
  if (sub_rels.size() != 2 || sub_eqs.empty()) {
    mark_all_uncovered();
    // Handle multi-way star/clique on one single-col key EC.
    if (sub_rels.size() < 3 || sub_eqs.empty()) {
      return std::nullopt;
    }
    std::array<int32_t, stats::kMaxLpQueryRels> key_slot{};
    key_slot.fill(-1);
    for (const JoinCeEq& eq : sub_eqs) {
      if (key_slot[eq.r1] != -1 && key_slot[eq.r1] != eq.c1) {
        return std::nullopt;
      }
      if (key_slot[eq.r2] != -1 && key_slot[eq.r2] != eq.c2) {
        return std::nullopt;
      }
      key_slot[eq.r1] = eq.c1;
      key_slot[eq.r2] = eq.c2;
    }
    std::vector<const Cs2CorrelatedSample*> samples;
    uint64_t thresh = std::numeric_limits<uint64_t>::max();
    for (const uint8_t r : sub_rels) {
      if (key_slot[r] < 0) {
        return std::nullopt;
      }
      const Cs2CorrelatedSample* cs2 =
          FindCs2ForKey(snap.rels[r], {static_cast<uint16_t>(key_slot[r])});
      if (cs2 == nullptr) {
        return std::nullopt;
      }
      thresh = std::min(thresh, cs2->threshold_u64);
      samples.push_back(cs2);
    }
    const uint8_t r0 = sub_rels[0];
    const Collation coll = CollationOf(snap.rels[r0]
                                           .table->GetSchema()
                                           .GetColumn(key_slot[r0])
                                           .GetCollation());
    struct KeyAgg {
      Value val;
      long double weight{0.0L};
    };
    auto collect_side = [&](size_t idx, long double* scale_out,
                            size_t* distinct_out)
        -> std::unordered_map<uint64_t, std::vector<KeyAgg>> {
      const JoinCeRelSnap& rel = snap.rels[sub_rels[idx]];
      const Cs2CorrelatedSample& cs2 = *samples[idx];
      const int kpos =
          FindProjPos(cs2, static_cast<uint16_t>(key_slot[sub_rels[idx]]));
      const Cs2RelFilterEval fe = BuildCs2FilterEval(rel, cs2);
      const bool has_ct = !cs2.cell_trunc_mask.empty();
      const size_t pc = cs2.proj_cols.size();
      std::unordered_map<uint64_t, std::vector<KeyAgg>> out;
      if (!fe.usable || kpos < 0) {
        *scale_out = -1.0L;
        return out;
      }
      size_t total_t = 0;
      size_t eval_t = 0;
      for (size_t ri = 0; ri < cs2.rows.size(); ++ri) {
        const Cs2SampleRow& sr = cs2.rows[ri];
        if (sr.key_hash > thresh) {
          continue;
        }
        ++total_t;
        if (has_ct && IsMaskBitOn(cs2.cell_trunc_mask,
                                  (static_cast<uint64_t>(ri) * pc) + kpos)) {
          continue;
        }
        const Value& kv = sr.values[static_cast<size_t>(kpos)];
        if (IsNullOrNan(kv)) {
          continue;
        }
        if (!fe.preds.empty()) {
          const Row tmp(sr.values);
          const PredMatch pm = EvalPredsOnRow(
              tmp, fe.proj_schema, fe.preds, fe.touched_proj,
              [&](uint16_t s) noexcept {
                return has_ct &&
                       IsMaskBitOn(cs2.cell_trunc_mask,
                                   (static_cast<uint64_t>(ri) * pc) + s);
              });
          if (pm == PredMatch::kUnknown) {
            continue;
          }
          ++eval_t;
          if (pm == PredMatch::kFalse) {
            continue;
          }
        } else {
          ++eval_t;
        }
        auto& vec = out[sr.key_hash];
        bool merged = false;
        for (KeyAgg& ka : vec) {
          if (CompareUnderCollation(ka.val, kv, coll) == 0) {
            ka.weight += static_cast<long double>(sr.weight);
            merged = true;
            break;
          }
        }
        if (!merged) {
          vec.push_back(KeyAgg{kv, static_cast<long double>(sr.weight)});
          ++(*distinct_out);
        }
      }
      if (total_t > 0 && eval_t == 0) {
        *scale_out = -1.0L;
        return out;
      }
      *scale_out = static_cast<long double>(fe.unverified_sel) *
                   (eval_t > 0 ? static_cast<long double>(total_t) /
                                     static_cast<long double>(eval_t)
                               : 1.0L);
      return out;
    };
    long double total_scale = 1.0L;
    size_t min_dist = std::numeric_limits<size_t>::max();
    auto acc = collect_side(0, &total_scale, &min_dist);
    if (total_scale < 0.0L) {
      return std::nullopt;
    }
    for (size_t i = 1; i < sub_rels.size(); ++i) {
      long double sc = 1.0L;
      size_t dist = 0;
      auto cur = collect_side(i, &sc, &dist);
      if (sc < 0.0L) {
        return std::nullopt;
      }
      total_scale *= sc;
      min_dist = std::min(min_dist, dist);
      for (auto it = acc.begin(); it != acc.end();) {
        const auto cit = cur.find(it->first);
        if (cit == cur.end()) {
          it = acc.erase(it);
          continue;
        }
        std::erase_if(it->second, [&](KeyAgg& ka) {
          for (const KeyAgg& cb : cit->second) {
            if (CompareUnderCollation(ka.val, cb.val, coll) == 0) {
              ka.weight *= cb.weight;
              return false;
            }
          }
          return true;
        });
        if (it->second.empty()) {
          it = acc.erase(it);
        } else {
          ++it;
        }
      }
    }
    long double matched_w = 0.0L;
    size_t matched_keys = 0;
    for (const auto& [h, vec] : acc) {
      for (const KeyAgg& ka : vec) {
        matched_w += ka.weight;
        ++matched_keys;
      }
    }
    constexpr long double kTwo64 = 18446744073709551616.0L;
    const long double p = (static_cast<long double>(thresh) + 1.0L) / kTwo64;
    if (thresh == std::numeric_limits<uint64_t>::max()) {
      return static_cast<double>(matched_w * total_scale);
    }
    if (matched_keys >= 4 || (matched_w > 0.0L && p >= 0.05L) ||
        (matched_w == 0.0L && p >= 0.25L && min_dist >= 16)) {
      return static_cast<double>((matched_w / p) * total_scale);
    }
    return std::nullopt;
  }

  // Binary join (r1, r2).
  const uint8_t ra = sub_rels[0];
  const uint8_t rb = sub_rels[1];
  const JoinCeRelSnap& rel_a = snap.rels[ra];
  const JoinCeRelSnap& rel_b = snap.rels[rb];
  // Require single or 2-col matching CS2 covering all sub_eqs.
  if (sub_eqs.size() > 2) {
    return std::nullopt;
  }
  std::vector<uint16_t> ka;
  std::vector<uint16_t> kb;
  std::vector<Collation> colls;
  for (const JoinCeEq& eq : sub_eqs) {
    if (eq.r1 == ra && eq.r2 == rb) {
      ka.push_back(eq.c1);
      kb.push_back(eq.c2);
    } else if (eq.r1 == rb && eq.r2 == ra) {
      ka.push_back(eq.c2);
      kb.push_back(eq.c1);
    } else {
      return std::nullopt;
    }
    colls.push_back(CollationOf(
        rel_a.table->GetSchema().GetColumn(ka.back()).GetCollation()));
  }
  const Cs2CorrelatedSample* cs2_a = FindCs2ForKey(rel_a, ka);
  const Cs2CorrelatedSample* cs2_b = FindCs2ForKey(rel_b, kb);
  if ((cs2_a == nullptr || cs2_b == nullptr) && ka.size() == 2) {
    std::swap(ka[0], ka[1]);
    std::swap(kb[0], kb[1]);
    std::swap(colls[0], colls[1]);
    cs2_a = FindCs2ForKey(rel_a, ka);
    cs2_b = FindCs2ForKey(rel_b, kb);
  }
  if (cs2_a == nullptr || cs2_b == nullptr) {
    return std::nullopt;
  }
  const uint64_t thresh = std::min(cs2_a->threshold_u64, cs2_b->threshold_u64);
  const Cs2RelFilterEval fa = BuildCs2FilterEval(rel_a, *cs2_a);
  const Cs2RelFilterEval fb = BuildCs2FilterEval(rel_b, *cs2_b);
  if (!fa.usable || !fb.usable) {
    return std::nullopt;
  }
  std::array<int, 2> kpos_a{-1, -1};
  std::array<int, 2> kpos_b{-1, -1};
  const size_t klen = ka.size();
  for (size_t i = 0; i < klen; ++i) {
    kpos_a[i] = FindProjPos(*cs2_a, ka[i]);
    kpos_b[i] = FindProjPos(*cs2_b, kb[i]);
    if (kpos_a[i] < 0 || kpos_b[i] < 0) {
      return std::nullopt;
    }
  }
  // Partition binary non-equi predicates into those evaluable directly on
  // matched (sr_a, sr_b) CS2 pairs vs. those left for sample-level residual CE.
  std::vector<Expression> direct_non_eqs;
  std::vector<uint16_t> direct_touched_a;
  std::vector<uint16_t> direct_touched_b;
  Schema combined_cs2_schema;
  if (!sub_non_eqs.empty()) {
    const bool elided_a = !cs2_a->elided_proj_mask.empty();
    const bool elided_b = !cs2_b->elided_proj_mask.empty();
    for (const JoinCeNonEq* ne : sub_non_eqs) {
      if (ne == nullptr || !ne->expr) {
        continue;
      }
      bool can_direct =
          ne->expr->IsSafeForSampleEval() && !ContainsParameterSlot(ne->expr);
      std::vector<uint16_t> ta;
      std::vector<uint16_t> tb;
      if (can_direct) {
        const auto touched = ne->expr->TouchedColumns();
        can_direct = !touched.empty();
        for (const ColumnName& cn : touched) {
          int off_a = -1;
          int off_b = -1;
          if (!cn.schema.empty()) {
            if (IdentifierEquals(cn.schema, rel_a.alias)) {
              off_a = rel_a.table->GetSchema().Offset(ColumnName("", cn.name));
            } else if (IdentifierEquals(cn.schema, rel_b.alias)) {
              off_b = rel_b.table->GetSchema().Offset(ColumnName("", cn.name));
            }
          } else {
            off_a = rel_a.table->GetSchema().Offset(ColumnName("", cn.name));
            off_b = rel_b.table->GetSchema().Offset(ColumnName("", cn.name));
            if (off_a >= 0 && off_b >= 0) {
              can_direct = false;
              break;
            }
          }
          if (off_a >= 0) {
            const int pp = FindProjPos(*cs2_a, static_cast<uint16_t>(off_a));
            if (pp < 0 ||
                (elided_a && IsMaskBitOn(cs2_a->elided_proj_mask,
                                         static_cast<uint64_t>(pp)))) {
              can_direct = false;
              break;
            }
            ta.push_back(static_cast<uint16_t>(pp));
          } else if (off_b >= 0) {
            const int pp = FindProjPos(*cs2_b, static_cast<uint16_t>(off_b));
            if (pp < 0 ||
                (elided_b && IsMaskBitOn(cs2_b->elided_proj_mask,
                                         static_cast<uint64_t>(pp)))) {
              can_direct = false;
              break;
            }
            tb.push_back(static_cast<uint16_t>(pp));
          } else {
            can_direct = false;
            break;
          }
        }
      }
      if (can_direct) {
        direct_non_eqs.push_back(ne->expr);
        direct_touched_a.insert(direct_touched_a.end(), ta.begin(), ta.end());
        direct_touched_b.insert(direct_touched_b.end(), tb.begin(), tb.end());
      } else if (uncovered_non_eqs != nullptr) {
        uncovered_non_eqs->push_back(ne);
      }
    }
    if (!direct_non_eqs.empty()) {
      std::ranges::sort(direct_touched_a);
      direct_touched_a.erase(std::ranges::unique(direct_touched_a).begin(),
                             direct_touched_a.end());
      std::ranges::sort(direct_touched_b);
      direct_touched_b.erase(std::ranges::unique(direct_touched_b).begin(),
                             direct_touched_b.end());
      std::vector<Column> comb_cols;
      comb_cols.reserve(cs2_a->proj_cols.size() + cs2_b->proj_cols.size());
      for (size_t i = 0; i < fa.proj_schema.ColumnCount(); ++i) {
        const Column& c = fa.proj_schema.GetColumn(i);
        comb_cols.push_back(
            c.Projected(ColumnName(rel_a.alias, c.Name().name)));
      }
      for (size_t i = 0; i < fb.proj_schema.ColumnCount(); ++i) {
        const Column& c = fb.proj_schema.GetColumn(i);
        comb_cols.push_back(
            c.Projected(ColumnName(rel_b.alias, c.Name().name)));
      }
      combined_cs2_schema = Schema("", std::move(comb_cols));
    }
  }
  struct BuildEntry {
    std::array<Value, 2> key;
    long double weight{0.0L};
    std::vector<size_t> row_indices;
    bool matched{false};
  };
  std::unordered_map<uint64_t, std::vector<BuildEntry>> ht;
  const bool ct_a = !cs2_a->cell_trunc_mask.empty();
  const size_t pc_a = cs2_a->proj_cols.size();
  size_t tot_a = 0;
  size_t ev_a = 0;
  size_t dist_a = 0;
  for (size_t ri = 0; ri < cs2_a->rows.size(); ++ri) {
    const Cs2SampleRow& sr = cs2_a->rows[ri];
    if (sr.key_hash > thresh) {
      continue;
    }
    ++tot_a;
    bool key_ok = true;
    std::array<Value, 2> kv{};
    for (size_t i = 0; i < klen; ++i) {
      if (ct_a && IsMaskBitOn(cs2_a->cell_trunc_mask,
                              (static_cast<uint64_t>(ri) * pc_a) +
                                  static_cast<uint64_t>(kpos_a[i]))) {
        key_ok = false;
        break;
      }
      kv[i] = sr.values[static_cast<size_t>(kpos_a[i])];
      if (IsNullOrNan(kv[i])) {
        key_ok = false;
        break;
      }
    }
    if (!key_ok) {
      continue;
    }
    if (!fa.preds.empty()) {
      const Row tmp(sr.values);
      const PredMatch pm = EvalPredsOnRow(
          tmp, fa.proj_schema, fa.preds, fa.touched_proj,
          [&](uint16_t s) noexcept {
            return ct_a && IsMaskBitOn(cs2_a->cell_trunc_mask,
                                       (static_cast<uint64_t>(ri) * pc_a) + s);
          });
      if (pm == PredMatch::kUnknown) {
        continue;
      }
      ++ev_a;
      if (pm == PredMatch::kFalse) {
        continue;
      }
    } else {
      ++ev_a;
    }
    auto& vec = ht[sr.key_hash];
    bool merged = false;
    for (BuildEntry& be : vec) {
      bool eq = true;
      for (size_t i = 0; i < klen; ++i) {
        if (CompareUnderCollation(be.key[i], kv[i], colls[i]) != 0) {
          eq = false;
          break;
        }
      }
      if (eq) {
        be.weight += static_cast<long double>(sr.weight);
        if (!direct_non_eqs.empty()) {
          be.row_indices.push_back(ri);
        }
        merged = true;
        break;
      }
    }
    if (!merged) {
      BuildEntry be;
      be.key = std::move(kv);
      be.weight = static_cast<long double>(sr.weight);
      if (!direct_non_eqs.empty()) {
        be.row_indices.push_back(ri);
      }
      vec.push_back(std::move(be));
      ++dist_a;
    }
  }
  if (tot_a > 0 && ev_a == 0) {
    return std::nullopt;
  }
  const bool ct_b = !cs2_b->cell_trunc_mask.empty();
  const size_t pc_b = cs2_b->proj_cols.size();
  size_t tot_b = 0;
  size_t ev_b = 0;
  size_t surv_b = 0;
  long double matched_w = 0.0L;
  long double direct_total_w = 0.0L;
  long double direct_eval_w = 0.0L;
  long double direct_pass_w = 0.0L;
  size_t direct_pair_evals = 0;
  bool direct_overflow = false;
  constexpr size_t kMaxCs2ResidualPairEvals = 4096;
  Row comb_row;
  if (!direct_non_eqs.empty()) {
    comb_row.values_.resize(pc_a + pc_b);
  }
  size_t matched_keys = 0;
  for (size_t ri = 0; ri < cs2_b->rows.size(); ++ri) {
    const Cs2SampleRow& sr = cs2_b->rows[ri];
    if (sr.key_hash > thresh) {
      continue;
    }
    ++tot_b;
    bool key_ok = true;
    std::array<Value, 2> kv{};
    for (size_t i = 0; i < klen; ++i) {
      if (ct_b && IsMaskBitOn(cs2_b->cell_trunc_mask,
                              (static_cast<uint64_t>(ri) * pc_b) +
                                  static_cast<uint64_t>(kpos_b[i]))) {
        key_ok = false;
        break;
      }
      kv[i] = sr.values[static_cast<size_t>(kpos_b[i])];
      if (IsNullOrNan(kv[i])) {
        key_ok = false;
        break;
      }
    }
    if (!key_ok) {
      continue;
    }
    if (!fb.preds.empty()) {
      const Row tmp(sr.values);
      const PredMatch pm = EvalPredsOnRow(
          tmp, fb.proj_schema, fb.preds, fb.touched_proj,
          [&](uint16_t s) noexcept {
            return ct_b && IsMaskBitOn(cs2_b->cell_trunc_mask,
                                       (static_cast<uint64_t>(ri) * pc_b) + s);
          });
      if (pm == PredMatch::kUnknown) {
        continue;
      }
      ++ev_b;
      if (pm == PredMatch::kFalse) {
        continue;
      }
    } else {
      ++ev_b;
    }
    ++surv_b;
    const auto it = ht.find(sr.key_hash);
    if (it == ht.end()) {
      continue;
    }
    bool b_direct_trunc = false;
    if (!direct_non_eqs.empty() && !direct_overflow && ct_b) {
      for (const uint16_t s : direct_touched_b) {
        if (IsMaskBitOn(cs2_b->cell_trunc_mask,
                        (static_cast<uint64_t>(ri) * pc_b) + s)) {
          b_direct_trunc = true;
          break;
        }
      }
    }
    for (BuildEntry& be : it->second) {
      bool eq = true;
      for (size_t i = 0; i < klen; ++i) {
        if (CompareUnderCollation(be.key[i], kv[i], colls[i]) != 0) {
          eq = false;
          break;
        }
      }
      if (eq) {
        const long double pair_w =
            be.weight * static_cast<long double>(sr.weight);
        matched_w += pair_w;
        if (!be.matched) {
          be.matched = true;
          ++matched_keys;
        }
        if (!direct_non_eqs.empty() && !direct_overflow) {
          direct_total_w += pair_w;
          if (!b_direct_trunc) {
            if (direct_pair_evals + be.row_indices.size() >
                kMaxCs2ResidualPairEvals) {
              direct_overflow = true;
            } else {
              for (size_t j = 0; j < pc_b; ++j) {
                comb_row.values_[pc_a + j] = sr.values[j];
              }
              for (const size_t ari : be.row_indices) {
                ++direct_pair_evals;
                bool a_trunc = false;
                if (ct_a) {
                  for (const uint16_t s : direct_touched_a) {
                    if (IsMaskBitOn(cs2_a->cell_trunc_mask,
                                    (static_cast<uint64_t>(ari) * pc_a) + s)) {
                      a_trunc = true;
                      break;
                    }
                  }
                }
                if (a_trunc) {
                  continue;
                }
                const Cs2SampleRow& sra = cs2_a->rows[ari];
                for (size_t j = 0; j < pc_a; ++j) {
                  comb_row.values_[j] = sra.values[j];
                }
                const long double w_ab = static_cast<long double>(sra.weight) *
                                         static_cast<long double>(sr.weight);
                direct_eval_w += w_ab;
                const PredMatch pm = EvalPredsOnRow(
                    comb_row, combined_cs2_schema, direct_non_eqs, {},
                    [](uint16_t) noexcept { return false; });
                if (pm == PredMatch::kTrue) {
                  direct_pass_w += w_ab;
                }
              }
            }
          }
        }
      }
    }
  }
  if (tot_b > 0 && ev_b == 0) {
    return std::nullopt;
  }
  long double eff_matched_w = matched_w;
  if (!direct_non_eqs.empty()) {
    if (direct_overflow || (direct_total_w > 0.0L && direct_eval_w == 0.0L)) {
      mark_all_uncovered();
    } else if (direct_eval_w > 0.0L) {
      // Sampled CS2 (thresh < UINT64_MAX) can observe 0 passing pairs on a
      // selective residual by chance; apply Laplace smoothing (0.5 pseudocount)
      // instead of returning exact 0.0, while keeping exact unsampled CS2 at 0.
      const long double pass_w =
          (thresh < std::numeric_limits<uint64_t>::max() &&
           direct_pass_w == 0.0L)
              ? std::min(0.5L, direct_eval_w)
              : direct_pass_w;
      eff_matched_w = pass_w * (direct_total_w / direct_eval_w);
    } else {
      eff_matched_w = 0.0L;
    }
  }
  const long double scale_a = static_cast<long double>(fa.unverified_sel) *
                              (ev_a > 0 ? static_cast<long double>(tot_a) /
                                              static_cast<long double>(ev_a)
                                        : 1.0L);
  const long double scale_b = static_cast<long double>(fb.unverified_sel) *
                              (ev_b > 0 ? static_cast<long double>(tot_b) /
                                              static_cast<long double>(ev_b)
                                        : 1.0L);
  constexpr long double kTwo64 = 18446744073709551616.0L;
  const long double p = (static_cast<long double>(thresh) + 1.0L) / kTwo64;
  if (thresh == std::numeric_limits<uint64_t>::max()) {
    return static_cast<double>(eff_matched_w * scale_a * scale_b);
  }
  if (matched_keys >= 4 || (matched_w > 0.0L && p >= 0.05L) ||
      (matched_w == 0.0L && p >= 0.25L && dist_a >= 16 && surv_b >= 16)) {
    return static_cast<double>((eff_matched_w / p) * scale_a * scale_b);
  }
  return std::nullopt;
}

// Bounded, deterministic Index-Based Join Sampling (IBJS) for binary joins.
inline std::optional<double> EstimatePairIbjs(
    const JoinCeSnapshot& snap, uint8_t ra, uint8_t rb,
    const std::vector<JoinCeEq>& sub_eqs, size_t probe_budget,
    size_t* probes_used) {
  if (snap.txn == nullptr || snap.pm == nullptr || probes_used == nullptr ||
      *probes_used >= probe_budget || sub_eqs.empty()) {
    return std::nullopt;
  }
  auto try_dir = [&](uint8_t outer_i,
                     uint8_t inner_i) -> std::optional<double> {
    const JoinCeRelSnap& outer = snap.rels[outer_i];
    const JoinCeRelSnap& inner = snap.rels[inner_i];
    if (!outer.valid || !inner.valid || outer.table == nullptr ||
        inner.table == nullptr) {
      return std::nullopt;
    }
    EnsureFilteredRowSample(outer);
    const auto& rsd_ptr = outer.stats->RowSampleDataPtr();
    if (!outer.sample->usable || !rsd_ptr ||
        outer.sample->surviving_rows.empty()) {
      return std::nullopt;
    }
    const bool full_sample = rsd_ptr->rows.size() == outer.stats->Rows();
    if (!full_sample && outer.sample->surviving_rows.size() < 4) {
      return std::nullopt;
    }
    // Find the best matching LSM index on inner whose leading `sub_eqs.size()`
    // key columns cover all `sub_eqs` (exact full-key match preferred over
    // leading prefix of a composite index; unique preferred over non-unique;
    // shorter composite prefix preferred over longer).
    const Index* chosen = nullptr;
    bool chosen_is_prefix = false;
    decltype(snap.pm->LsmApproxStats(0)) approx{};
    std::vector<uint16_t> outer_key_slots;
    const size_t p = sub_eqs.size();
    for (size_t ii = 0; ii < inner.table->IndexCount(); ++ii) {
      const Index& idx = inner.table->GetIndex(ii);
      const size_t klen = idx.sc_.key_.size();
      const bool is_prefix = klen > p;
      if (idx.IsSearch() || idx.RetainsDeletedEntries() || klen < p ||
          ((!idx.StoresSingleValue() || is_prefix) &&
           !Table::CompositeNonUniqueIndexWritesEnabled())) {
        continue;
      }
      std::vector<uint16_t> matched_outer(p, 0);
      std::vector<uint8_t> seen(p, 0);
      bool ok = true;
      for (const JoinCeEq& eq : sub_eqs) {
        const uint16_t oc = eq.r1 == outer_i ? eq.c1 : eq.c2;
        const uint16_t ic = eq.r1 == inner_i ? eq.c1 : eq.c2;
        if (rsd_ptr->IsColumnElided(oc)) {
          ok = false;
          break;
        }
        bool found = false;
        for (size_t k = 0; k < p; ++k) {
          if (idx.sc_.key_[k] == ic && seen[k] == 0) {
            matched_outer[k] = oc;
            seen[k] = 1;
            found = true;
            break;
          }
        }
        if (!found) {
          ok = false;
          break;
        }
      }
      if (!ok || !std::ranges::all_of(seen, [](uint8_t v) { return v == 1; })) {
        continue;
      }
      const auto cand_approx = snap.pm->LsmApproxStats(idx.Root());
      if (cand_approx.run_count > kMaxIbjsIndexRuns ||
          cand_approx.size_bytes > kMaxIbjsIndexBytes ||
          (cand_approx.run_count == 0 &&
           cand_approx.tombstone_count * 4 >
               cand_approx.approximate_entries + 16)) {
        continue;
      }
      bool better = chosen == nullptr;
      if (!better) {
        if (chosen_is_prefix != is_prefix) {
          better = !is_prefix;
        } else if (!is_prefix) {
          better = idx.StoresSingleValue() && !chosen->StoresSingleValue();
        } else if (klen != chosen->sc_.key_.size()) {
          better = klen < chosen->sc_.key_.size();
        } else {
          better = idx.StoresSingleValue() && !chosen->StoresSingleValue();
        }
      }
      if (better) {
        chosen = &idx;
        chosen_is_prefix = is_prefix;
        approx = cand_approx;
        outer_key_slots = std::move(matched_outer);
      }
    }
    if (chosen == nullptr) {
      return std::nullopt;
    }
    const size_t avail = probe_budget - *probes_used;
    const size_t nsurv = outer.sample->surviving_rows.size();
    const size_t pick = std::min({kMaxIbjsKeysPerJoin, nsurv, avail});
    if (pick == 0) {
      return std::nullopt;
    }
    // Partition inner conjuncts into pure probed-prefix join-key predicates
    // (evaluated directly on each probed outer key to avoid double-counting
    // against outer-side filters) and remaining non-key / suffix predicates.
    const bool key_types_match = std::ranges::all_of(
        std::views::iota(size_t{0}, outer_key_slots.size()), [&](size_t k) {
          const uint16_t oc = outer_key_slots[k];
          const slot_t ic = chosen->sc_.key_[k];
          if (oc >= outer.eval_schema.ColumnCount() ||
              ic >= inner.eval_schema.ColumnCount()) {
            return false;
          }
          const Column& ocol = outer.eval_schema.GetColumn(oc);
          const Column& icol = inner.eval_schema.GetColumn(ic);
          return ocol.Type() == icol.Type() &&
                 ocol.IsUnsigned() == icol.IsUnsigned() &&
                 ocol.GetCollation() == icol.GetCollation() &&
                 CollationOf(icol.GetCollation()) ==
                     chosen->sc_.KeyCollation(k);
        });
    const std::span<const slot_t> probed_inner_keys(chosen->sc_.key_.data(),
                                                    outer_key_slots.size());
    std::vector<Expression> inner_key_preds;
    std::vector<Expression> inner_other_preds;
    if (key_types_match && !inner.filters.empty()) {
      for (const Expression& f : inner.filters) {
        if (!f) {
          continue;
        }
        bool key_only = f->IsSafeForSampleEval();
        if (key_only) {
          const auto touched = f->TouchedColumns();
          key_only = !touched.empty();
          for (const ColumnName& cn : touched) {
            const int off = ResolveColInSchema(inner.eval_schema, cn);
            if (off < 0 || std::ranges::find(probed_inner_keys,
                                             static_cast<slot_t>(off)) ==
                               probed_inner_keys.end()) {
              key_only = false;
              break;
            }
          }
        }
        if (key_only) {
          inner_key_preds.push_back(f);
        } else {
          inner_other_preds.push_back(f);
        }
      }
      if (inner_key_preds.empty()) {
        inner_other_preds.clear();
      }
    }
    Row key_row;
    if (!inner_key_preds.empty()) {
      key_row = Row(std::vector<Value>(inner.eval_schema.ColumnCount()));
    }
    const size_t ncols = outer.eval_schema.ColumnCount();
    const bool any_trunc = rsd_ptr->HasAnyCellTruncated();
    // Point-lookup shortcut is valid ONLY for full-key unique indexes; prefix
    // probes must range-scan [enc, enc + 0xFF] even when the full index is
    // UNIQUE because multiple rows may share the leading prefix.
    const bool single_val = chosen->StoresSingleValue() && !chosen_is_prefix;
    double sum_matches = 0.0;
    size_t probed = 0;
    size_t evaluated = 0;
    for (size_t t = 0; t < pick; ++t) {
      if (!snap.txn->CheckStatementTimeout().ok()) {
        return std::nullopt;
      }
      const size_t ri = outer.sample->surviving_rows[(t * nsurv) / pick];
      const Row& row = rsd_ptr->rows[ri];
      bool has_trunc = false;
      bool has_null = false;
      std::string enc;
      for (size_t k = 0; k < outer_key_slots.size(); ++k) {
        const uint16_t oc = outer_key_slots[k];
        if (any_trunc && rsd_ptr->IsCellTruncated(ri, oc, ncols)) {
          has_trunc = true;
          break;
        }
        const Value& v = row[oc];
        if (IsNullOrNan(v)) {
          has_null = true;
          break;
        }
        enc += IndexSchema::EncodeKeyValue(v, chosen->sc_.KeyCollation(k));
      }
      if (has_trunc) {
        continue;
      }
      ++evaluated;
      if (has_null) {
        continue;
      }
      if (!inner_key_preds.empty()) {
        for (size_t k = 0; k < outer_key_slots.size(); ++k) {
          key_row.values_[chosen->sc_.key_[k]] = row[outer_key_slots[k]];
        }
        const PredMatch km =
            EvalPredsOnRow(key_row, inner.eval_schema, inner_key_preds, {},
                           [](uint16_t) noexcept { return false; });
        if (km == PredMatch::kUnknown) {
          return std::nullopt;
        }
        if (km == PredMatch::kFalse) {
          continue;
        }
      }
      ++(*probes_used);
      ++probed;
      size_t cnt = 0;
      if (single_val) {
        if (approx.run_count == 0) {
          cnt = std::min<size_t>(
              1, snap.pm->LsmEstimateRangeCount(chosen->Root(), enc, enc, 2));
        } else {
          auto cur = snap.pm->OpenLsmScanCursor(chosen->Root(), enc, enc,
                                                snap.txn, true);
          std::pair<std::string, std::string> kv;
          if (!cur) {
            return std::nullopt;
          }
          cnt = cur->Next(&kv) ? 1 : 0;
          if (!cur->status().ok()) {
            return std::nullopt;
          }
        }
      } else {
        std::string lo = enc;
        std::string hi;
        if (chosen_is_prefix) {
          hi = enc;
          hi.push_back(static_cast<char>(0xFF));
        } else {
          lo.push_back(static_cast<char>(LsmIndex::kSqlCompositePosTag));
          hi = lo;
          hi.append(RowPosition::Size(), static_cast<char>(0xFF));
        }
        if (approx.run_count == 0) {
          cnt = snap.pm->LsmEstimateRangeCount(chosen->Root(), lo, hi,
                                               kMaxIbjsStepsPerKey + 1);
          if (cnt > kMaxIbjsStepsPerKey) {
            cnt = snap.pm->LsmEstimateRangeCount(
                chosen->Root(), lo, hi,
                std::max<size_t>(static_cast<size_t>(inner.base_rows) + 1, 1));
          }
        } else {
          auto cur = snap.pm->OpenLsmScanCursor(chosen->Root(), lo, hi,
                                                snap.txn, true);
          if (!cur) {
            return std::nullopt;
          }
          std::pair<std::string, std::string> kv;
          while (cnt <= kMaxIbjsStepsPerKey && cur->Next(&kv)) {
            ++cnt;
          }
          if (!cur->status().ok() || cnt > kMaxIbjsStepsPerKey) {
            return std::nullopt;
          }
        }
      }
      sum_matches += static_cast<double>(cnt);
    }
    if (evaluated == 0 || (probed == 0 && !full_sample)) {
      return std::nullopt;
    }
    const double avg_match = sum_matches / static_cast<double>(evaluated);
    double inner_sel = 1.0;
    if (!inner_key_preds.empty()) {
      if (!inner_other_preds.empty()) {
        inner_sel = std::clamp(
            inner.stats->EstimateSelectivity(
                inner.eval_schema, CombineConjuncts(inner_other_preds)),
            0.0, 1.0);
      }
    } else if (inner.base_rows > 0.0) {
      inner_sel = std::clamp(inner.est_rows / inner.base_rows, 0.0, 1.0);
    }
    return outer.est_rows * avg_match * inner_sel * outer.unverified_sel;
  };
  const bool a_filt = !snap.rels[ra].filters.empty();
  const bool b_filt = !snap.rels[rb].filters.empty();
  const uint8_t first =
      (a_filt != b_filt)
          ? (a_filt ? ra : rb)
          : (snap.rels[ra].est_rows <= snap.rels[rb].est_rows ? ra : rb);
  const uint8_t second = first == ra ? rb : ra;
  if (auto r = try_dir(first, second)) {
    return r;
  }
  return try_dir(second, first);
}

struct FjEcDomain {
  Collation coll{Collation::kBinary};
  ValueType vtype{ValueType::kNull};
  bool use_range{false};
  bool integral{false};
  double lo{0.0};
  double hi{0.0};
  size_t num_mcv{0};
  size_t num_rest{kMaxFjRangeBins};
  bool all_mcv_signed_i64{false};
  std::array<int64_t, kMaxFjMcvBins> mcv_i64{};
  std::array<Value, kMaxFjMcvBins> mcvs{};
  std::array<double, kMaxFjTotalBins> bin_ndv{};

  [[nodiscard]] size_t TotalBins() const noexcept { return num_mcv + num_rest; }

  [[nodiscard]] size_t BinOf(const Value& v) const {
    if (all_mcv_signed_i64 && !v.IsNull() && v.type == ValueType::kInt64 &&
        !v.IsUnsigned()) {
      const int64_t iv = v.value.int_value;
      for (size_t i = 0; i < num_mcv; ++i) {
        if (mcv_i64[i] == iv) {
          return i;
        }
      }
      if (use_range && num_rest > 0) {
        const auto dv = static_cast<double>(iv);
        if (dv <= lo) {
          return num_mcv;
        }
        if (dv >= hi) {
          return num_mcv + num_rest - 1;
        }
        const double frac = (dv - lo) / (hi - lo);
        const auto bi = static_cast<size_t>(
            std::floor(frac * static_cast<double>(num_rest)));
        return num_mcv + std::min(bi, num_rest - 1);
      }
      const uint64_t h =
          StatsHashValueV9(v, static_cast<uint8_t>(coll), kFjBinSeed);
      return num_mcv + static_cast<size_t>(h % std::max<size_t>(1, num_rest));
    }
    for (size_t i = 0; i < num_mcv; ++i) {
      if (CompareUnderCollation(mcvs[i], v, coll) == 0) {
        return i;
      }
    }
    if (use_range && num_rest > 0) {
      if (const auto dv = ValueToBinDouble(v)) {
        if (*dv <= lo) {
          return num_mcv;
        }
        if (*dv >= hi) {
          return num_mcv + num_rest - 1;
        }
        const double frac = (*dv - lo) / (hi - lo);
        const auto bi = static_cast<size_t>(
            std::floor(frac * static_cast<double>(num_rest)));
        return num_mcv + std::min(bi, num_rest - 1);
      }
    }
    const uint64_t h =
        StatsHashValueV9(v, static_cast<uint8_t>(coll), kFjBinSeed);
    return num_mcv + static_cast<size_t>(h % std::max<size_t>(1, num_rest));
  }
};

// Deterministic FactorJoin (MCV + range/hash bins with sum-product message
// passing and joint-sample bridge correlation).
std::optional<double> EstimateSubsetFactorJoin(
    const JoinCeSnapshot& snap, const std::vector<uint8_t>& sub_rels,
    const std::vector<JoinCeEq>& sub_eqs) {
  const size_t n = sub_rels.size();
  if (n < 2 || n > stats::kMaxLpQueryRels || sub_eqs.empty()) {
    return std::nullopt;
  }
  std::array<uint8_t, stats::kMaxLpQueryRels> g2s{};
  g2s.fill(stats::kMaxLpQueryRels);
  for (size_t i = 0; i < n; ++i) {
    g2s[sub_rels[i]] = static_cast<uint8_t>(i);
    if (!snap.rels[sub_rels[i]].valid) {
      return std::nullopt;
    }
  }
  // Build (sub_rel, slot) equivalence classes.
  std::vector<uint32_t> nodes;
  nodes.reserve(sub_eqs.size() * 2);
  auto enc_rc = [](uint8_t r, uint16_t c) noexcept -> uint32_t {
    return (static_cast<uint32_t>(r) << 16U) | c;
  };
  for (const JoinCeEq& eq : sub_eqs) {
    nodes.push_back(enc_rc(g2s[eq.r1], eq.c1));
    nodes.push_back(enc_rc(g2s[eq.r2], eq.c2));
  }
  std::ranges::sort(nodes);
  nodes.erase(std::ranges::unique(nodes).begin(), nodes.end());
  auto find_n = [&](uint8_t r, uint16_t c) -> size_t {
    const auto it = std::ranges::lower_bound(nodes, enc_rc(r, c));
    return (it != nodes.end() && *it == enc_rc(r, c))
               ? static_cast<size_t>(it - nodes.begin())
               : nodes.size();
  };
  std::vector<size_t> dsu(nodes.size());
  for (size_t i = 0; i < dsu.size(); ++i) {
    dsu[i] = i;
  }
  auto dfind = [&](size_t x) {
    while (dsu[x] != x) {
      dsu[x] = dsu[dsu[x]];
      x = dsu[x];
    }
    return x;
  };
  for (const JoinCeEq& eq : sub_eqs) {
    const size_t a = dfind(find_n(g2s[eq.r1], eq.c1));
    const size_t b = dfind(find_n(g2s[eq.r2], eq.c2));
    if (a != b) {
      dsu[b] = a;
    }
  }
  std::vector<uint8_t> root_ec(nodes.size(), kMaxFjVars);
  size_t num_ecs = 0;
  for (size_t i = 0; i < nodes.size(); ++i) {
    const size_t rt = dfind(i);
    if (root_ec[rt] == kMaxFjVars) {
      if (num_ecs >= kMaxFjVars) {
        return std::nullopt;
      }
      root_ec[rt] = static_cast<uint8_t>(num_ecs++);
    }
  }
  // Map (sub_rel, ec) -> physical slot (first seen).
  std::array<std::array<int32_t, kMaxFjVars>, stats::kMaxLpQueryRels>
      rel_ec_slot{};
  for (auto& row : rel_ec_slot) {
    row.fill(-1);
  }
  for (size_t i = 0; i < nodes.size(); ++i) {
    const auto r = static_cast<uint8_t>(nodes[i] >> 16U);
    const auto c = static_cast<uint16_t>(nodes[i] & 0xFFFFU);
    const uint8_t ec = root_ec[dfind(i)];
    if (rel_ec_slot[r][ec] < 0) {
      rel_ec_slot[r][ec] = c;
    }
  }
  // Build domain partition per EC.
  std::vector<FjEcDomain> doms(num_ecs);
  for (size_t ec = 0; ec < num_ecs; ++ec) {
    FjEcDomain& d = doms[ec];
    d.bin_ndv.fill(1.0);
    bool have_meta = false;
    bool have_mm = false;
    double glo = 0.0;
    double ghi = 0.0;
    std::vector<std::pair<Value, double>> mcv_cands;
    for (size_t i = 0; i < n; ++i) {
      const int32_t s = rel_ec_slot[i][ec];
      if (s < 0) {
        continue;
      }
      const JoinCeRelSnap& rel = snap.rels[sub_rels[i]];
      const Column& col =
          rel.table->GetSchema().GetColumn(static_cast<size_t>(s));
      if (!have_meta) {
        d.coll = CollationOf(col.GetCollation());
        d.vtype = col.Type();
        d.integral = IsIntegralBinType(d.vtype);
        have_meta = true;
      }
      if (static_cast<size_t>(s) >= rel.stats->Columns() ||
          !rel.stats->Column(static_cast<size_t>(s)).IsMeasured()) {
        return std::nullopt;
      }
      const ColumnStats& cs = rel.stats->Column(static_cast<size_t>(s));
      if (const auto& mm = cs.MinMax()) {
        const auto dlo = ValueToBinDouble(mm->min_value);
        const auto dhi = ValueToBinDouble(mm->max_value);
        if (dlo && dhi && std::isfinite(*dlo) && std::isfinite(*dhi) &&
            *dlo <= *dhi) {
          if (!have_mm) {
            glo = *dlo;
            ghi = *dhi;
            have_mm = true;
          } else {
            glo = std::min(glo, *dlo);
            ghi = std::max(ghi, *dhi);
          }
        }
      }
      for (const ValueFrequency& vf : cs.MostCommonValues()) {
        if (IsNullOrNan(vf.value) || vf.count == 0) {
          continue;
        }
        bool merged = false;
        for (auto& [mv, cnt] : mcv_cands) {
          if (CompareUnderCollation(mv, vf.value, d.coll) == 0) {
            cnt = std::max(cnt, static_cast<double>(vf.count));
            merged = true;
            break;
          }
        }
        if (!merged) {
          mcv_cands.emplace_back(vf.value, static_cast<double>(vf.count));
        }
      }
    }
    if (!have_meta) {
      return std::nullopt;
    }
    std::ranges::sort(mcv_cands, [&](const auto& a, const auto& b) {
      if (a.second != b.second) {
        return a.second > b.second;
      }
      return CompareUnderCollation(a.first, b.first, d.coll) < 0;
    });
    d.num_mcv = std::min(mcv_cands.size(), kMaxFjMcvBins);
    d.all_mcv_signed_i64 = true;
    for (size_t i = 0; i < d.num_mcv; ++i) {
      d.mcvs[i] = std::move(mcv_cands[i].first);
      if (!d.mcvs[i].IsNull() && d.mcvs[i].type == ValueType::kInt64 &&
          !d.mcvs[i].IsUnsigned()) {
        d.mcv_i64[i] = d.mcvs[i].value.int_value;
      } else {
        d.all_mcv_signed_i64 = false;
      }
    }
    if (have_mm && ghi > glo) {
      d.use_range = true;
      d.lo = glo;
      d.hi = ghi;
      if (d.integral &&
          (ghi - glo) <= static_cast<double>(kMaxFjRangeBins - 1)) {
        d.num_rest = static_cast<size_t>(ghi - glo) + 1U;
      } else {
        d.num_rest = kMaxFjRangeBins;
      }
    } else {
      d.use_range = false;
      d.num_rest = kMaxFjRangeBins;
    }
  }

  // Build per-(rel, ec) frequency vectors and per-(ec, bin) NDV.
  using BinVec = std::array<double, kMaxFjTotalBins>;
  std::vector<std::vector<BinVec>> freq(n, std::vector<BinVec>(num_ecs));
  std::vector<std::vector<double>> freq_sum(n,
                                            std::vector<double>(num_ecs, 0.0));
  bool used_sample_signal = false;
  for (size_t i = 0; i < n; ++i) {
    const JoinCeRelSnap& rel = snap.rels[sub_rels[i]];
    EnsureFilteredRowSample(rel);
    const auto& rsd_ptr = rel.stats->RowSampleDataPtr();
    const bool has_filt_samp = rel.sample->usable && rel.sample->has_filter &&
                               rsd_ptr != nullptr &&
                               !rel.sample->surviving_rows.empty();
    for (size_t ec = 0; ec < num_ecs; ++ec) {
      const int32_t s = rel_ec_slot[i][ec];
      if (s < 0) {
        continue;
      }
      const FjEcDomain& d = doms[ec];
      const size_t tb = d.TotalBins();
      BinVec& fv = freq[i][ec];
      fv.fill(0.0);
      const ColumnStats& cs = rel.stats->Column(static_cast<size_t>(s));
      const double base_nn = static_cast<double>(cs.NonNullCount());
      const double base_ndv = static_cast<double>(cs.Distinct());
      const double row_scale =
          rel.base_rows > 0.0 ? (rel.est_rows / rel.base_rows) : 0.0;
      const size_t ncols = rel.eval_schema.ColumnCount();
      if (has_filt_samp && !rsd_ptr->IsColumnElided(static_cast<size_t>(s)) &&
          rel.sample->evaluated_rows >= 8) {
        const size_t nsurv = rel.sample->surviving_rows.size();
        const size_t pick = std::min(nsurv, kMaxFjSampleStrideRows);
        const bool any_trunc = rsd_ptr->HasAnyCellTruncated();
        size_t valid_cnt = 0;
        for (size_t t = 0; t < pick; ++t) {
          const size_t ri = rel.sample->surviving_rows[(t * nsurv) / pick];
          if (any_trunc &&
              rsd_ptr->IsCellTruncated(ri, static_cast<size_t>(s), ncols)) {
            continue;
          }
          ++valid_cnt;
          const Value& kv = rsd_ptr->rows[ri][static_cast<size_t>(s)];
          if (IsNullOrNan(kv)) {
            continue;
          }
          fv[d.BinOf(kv)] += 1.0;
        }
        if (valid_cnt > 0) {
          const double sf = rel.est_rows / static_cast<double>(valid_cnt);
          for (size_t b = 0; b < tb; ++b) {
            fv[b] *= sf;
            freq_sum[i][ec] += fv[b];
          }
          used_sample_signal = true;
        }
      }
      if (freq_sum[i][ec] == 0.0 && base_nn > 0.0 && row_scale > 0.0) {
        double placed_cnt = 0.0;
        double placed_ndv = 0.0;
        for (const ValueFrequency& vf : cs.MostCommonValues()) {
          if (IsNullOrNan(vf.value) || vf.count == 0) {
            continue;
          }
          const size_t b = d.BinOf(vf.value);
          fv[b] += static_cast<double>(vf.count);
          placed_cnt += static_cast<double>(vf.count);
          placed_ndv += 1.0;
          if (b >= d.num_mcv) {
            doms[ec].bin_ndv[b] = std::max(doms[ec].bin_ndv[b], 1.0);
          }
        }
        const double rest_cnt = std::max(0.0, base_nn - placed_cnt);
        const double rest_ndv = std::max(0.0, base_ndv - placed_ndv);
        if (rest_cnt > 0.0) {
          const auto& hist = cs.Histogram();
          if (d.use_range && !hist.empty() && d.hi > d.lo) {
            const double bw = (d.hi - d.lo) / static_cast<double>(d.num_rest);
            for (const HistogramBucket& hb : hist) {
              if (hb.count == 0) {
                continue;
              }
              const auto hlo = ValueToBinDouble(hb.lower);
              const auto hhi = ValueToBinDouble(hb.upper);
              if (!hlo || !hhi) {
                continue;
              }
              const double hc = static_cast<double>(hb.count);
              const double hd = static_cast<double>(hb.distinct);
              if (*hhi <= *hlo) {
                const size_t b = d.BinOf(hb.lower);
                fv[b] += hc;
                if (b >= d.num_mcv) {
                  doms[ec].bin_ndv[b] = std::max(doms[ec].bin_ndv[b], hd);
                }
                continue;
              }
              const double span = *hhi - *hlo;
              for (size_t r = 0; r < d.num_rest; ++r) {
                const double blo = d.lo + (bw * static_cast<double>(r));
                const double bhi =
                    (r + 1 == d.num_rest)
                        ? d.hi
                        : (d.lo + (bw * static_cast<double>(r + 1)));
                const double ov = std::min(*hhi, bhi) - std::max(*hlo, blo);
                if (ov <= 0.0) {
                  continue;
                }
                const double frac = ov / span;
                const size_t b = d.num_mcv + r;
                fv[b] += hc * frac;
              }
            }
          } else if (d.num_rest > 0) {
            const double per_b = rest_cnt / static_cast<double>(d.num_rest);
            for (size_t r = 0; r < d.num_rest; ++r) {
              fv[d.num_mcv + r] += per_b;
            }
          }
          if (d.num_rest > 0) {
            const double ndv_per_b =
                d.integral &&
                        (d.hi - d.lo) <= static_cast<double>(d.num_rest - 1)
                    ? 1.0
                    : std::max(1.0, rest_ndv / static_cast<double>(d.num_rest));
            for (size_t r = 0; r < d.num_rest; ++r) {
              doms[ec].bin_ndv[d.num_mcv + r] =
                  std::max(doms[ec].bin_ndv[d.num_mcv + r], ndv_per_b);
            }
          }
        }
        double cur_sum = 0.0;
        for (size_t b = 0; b < tb; ++b) {
          cur_sum += fv[b];
        }
        if (cur_sum > 0.0) {
          const double target_nn = base_nn * row_scale;
          const double norm = target_nn / cur_sum;
          for (size_t b = 0; b < tb; ++b) {
            fv[b] *= norm;
            freq_sum[i][ec] += fv[b];
          }
        }
      } else if (d.num_rest > 0 && base_ndv > 0.0) {
        const double ndv_per_b =
            d.integral && d.use_range &&
                    (d.hi - d.lo) <= static_cast<double>(d.num_rest - 1)
                ? 1.0
                : std::max(1.0, base_ndv / static_cast<double>(d.num_rest));
        for (size_t r = 0; r < d.num_rest; ++r) {
          doms[ec].bin_ndv[d.num_mcv + r] =
              std::max(doms[ec].bin_ndv[d.num_mcv + r], ndv_per_b);
        }
      }
    }
  }

  // Detect implied same-EC correlations across edges of cyclic subsets using
  // in-memory row-sample overlap (zero I/O): if an edge (u, v, ec_t) connects
  // two relations that both carry columns in another EC `ec_x`, and `u.col_t =
  // v.col_t` functionally agrees on `u.col_x = v.col_x` with zero mismatches
  // across >= 16 distinct overlapping join keys, then `ec_t` bridges `ec_x`.
  struct ImpliedSameEcEdge {
    uint8_t u{0};
    uint8_t v{0};
    uint8_t ec_t{0};
    uint8_t ec_x{0};
  };
  std::vector<ImpliedSameEcEdge> implied_same_ec;
  std::vector<uint16_t> implied_incident(n, 0);
  if (n >= 3 && sub_eqs.size() >= n) {
    struct SampleEntry {
      Value kt;
      Value kx;
      bool ambiguous{false};
      bool matched{false};
    };
    const auto check_dir = [&](uint8_t a, uint8_t b, uint8_t ec_t, uint8_t ec_x,
                               bool filtered) -> int {
      const JoinCeRelSnap& ra = snap.rels[sub_rels[a]];
      const JoinCeRelSnap& rb = snap.rels[sub_rels[b]];
      const auto& rsd_a = ra.stats->RowSampleDataPtr();
      const auto& rsd_b = rb.stats->RowSampleDataPtr();
      if (!rsd_a || !rsd_b || rsd_a->rows.empty() || rsd_b->rows.empty()) {
        return 0;
      }
      const auto at = static_cast<size_t>(rel_ec_slot[a][ec_t]);
      const auto ax = static_cast<size_t>(rel_ec_slot[a][ec_x]);
      const auto bt = static_cast<size_t>(rel_ec_slot[b][ec_t]);
      const auto bx = static_cast<size_t>(rel_ec_slot[b][ec_x]);
      if (rsd_a->IsColumnElided(at) || rsd_a->IsColumnElided(ax) ||
          rsd_b->IsColumnElided(bt) || rsd_b->IsColumnElided(bx)) {
        return 0;
      }
      if (filtered) {
        EnsureFilteredRowSample(ra);
        EnsureFilteredRowSample(rb);
        if (!ra.sample->usable || !rb.sample->usable ||
            ra.sample->surviving_rows.empty() ||
            rb.sample->surviving_rows.empty()) {
          return 0;
        }
      }
      const Collation coll_t = doms[ec_t].coll;
      const Collation coll_x = doms[ec_x].coll;
      const bool trunc_a = rsd_a->HasAnyCellTruncated();
      const bool trunc_b = rsd_b->HasAnyCellTruncated();
      const size_t ncols_a = ra.eval_schema.ColumnCount();
      const size_t ncols_b = rb.eval_schema.ColumnCount();
      const size_t nb =
          filtered ? rb.sample->surviving_rows.size() : rsd_b->rows.size();
      const size_t na =
          filtered ? ra.sample->surviving_rows.size() : rsd_a->rows.size();
      std::unordered_map<uint64_t, std::vector<SampleEntry>> bmap;
      bmap.reserve(std::min<size_t>(nb, 4096));
      for (size_t i = 0; i < nb; ++i) {
        const size_t ri = filtered ? rb.sample->surviving_rows[i] : i;
        if (trunc_b && (rsd_b->IsCellTruncated(ri, bt, ncols_b) ||
                        rsd_b->IsCellTruncated(ri, bx, ncols_b))) {
          continue;
        }
        const Row& row = rsd_b->rows[ri];
        if (row.Count() != ncols_b) {
          continue;
        }
        const Value& vt = row[bt];
        const Value& vx = row[bx];
        if (IsNullOrNan(vt) || IsNullOrNan(vx)) {
          continue;
        }
        const uint64_t h =
            StatsHashValueV9(vt, static_cast<uint8_t>(coll_t), kFjBinSeed);
        auto& bucket = bmap[h];
        bool found = false;
        for (SampleEntry& e : bucket) {
          if (CompareUnderCollation(e.kt, vt, coll_t) == 0) {
            if (CompareUnderCollation(e.kx, vx, coll_x) != 0) {
              e.ambiguous = true;
            }
            found = true;
            break;
          }
        }
        if (!found) {
          bucket.push_back(SampleEntry{vt, vx, false, false});
        }
      }
      if (bmap.empty()) {
        return 0;
      }
      size_t matched_distinct = 0;
      bool saw_ambiguous = false;
      for (size_t i = 0; i < na; ++i) {
        const size_t ri = filtered ? ra.sample->surviving_rows[i] : i;
        if (trunc_a && (rsd_a->IsCellTruncated(ri, at, ncols_a) ||
                        rsd_a->IsCellTruncated(ri, ax, ncols_a))) {
          continue;
        }
        const Row& row = rsd_a->rows[ri];
        if (row.Count() != ncols_a) {
          continue;
        }
        const Value& vt = row[at];
        const Value& vx = row[ax];
        if (IsNullOrNan(vt) || IsNullOrNan(vx)) {
          continue;
        }
        const uint64_t h =
            StatsHashValueV9(vt, static_cast<uint8_t>(coll_t), kFjBinSeed);
        const auto it = bmap.find(h);
        if (it == bmap.end()) {
          continue;
        }
        for (SampleEntry& e : it->second) {
          if (CompareUnderCollation(e.kt, vt, coll_t) == 0) {
            if (e.ambiguous) {
              saw_ambiguous = true;
              break;
            }
            if (CompareUnderCollation(e.kx, vx, coll_x) != 0) {
              return -1;
            }
            if (!e.matched) {
              e.matched = true;
              ++matched_distinct;
            }
            break;
          }
        }
      }
      return (!saw_ambiguous && matched_distinct >= 16)
                 ? 1
                 : (saw_ambiguous ? 2 : 0);
    };
    for (const JoinCeEq& eq : sub_eqs) {
      const uint8_t u = g2s[eq.r1];
      const uint8_t v = g2s[eq.r2];
      const uint8_t ec_t = root_ec[dfind(find_n(u, eq.c1))];
      for (size_t ec_x = 0; ec_x < num_ecs; ++ec_x) {
        if (ec_x == ec_t || rel_ec_slot[u][ec_x] < 0 ||
            rel_ec_slot[v][ec_x] < 0) {
          continue;
        }
        const auto ex = static_cast<uint8_t>(ec_x);
        int res = check_dir(u, v, ec_t, ex, /*filtered=*/true);
        if (res == 2) {
          res = check_dir(v, u, ec_t, ex, /*filtered=*/true);
        }
        if (res == 0 || res == 2) {
          res = check_dir(u, v, ec_t, ex, /*filtered=*/false);
          if (res == 2) {
            res = check_dir(v, u, ec_t, ex, /*filtered=*/false);
          }
        }
        if (res == 1) {
          implied_same_ec.push_back(ImpliedSameEcEdge{u, v, ec_t, ex});
          ++implied_incident[u];
          ++implied_incident[v];
        }
      }
    }
  }

  // Build BFS spanning tree rooted at the node with highest implied-edge
  // incidence (then degree) so implied bridge edges stay in the tree.
  struct TreeEdge {
    uint8_t child{0};
    uint8_t ec{0};
  };
  std::vector<std::vector<std::pair<uint8_t, uint8_t>>> adj(n);
  for (const JoinCeEq& eq : sub_eqs) {
    const uint8_t u = g2s[eq.r1];
    const uint8_t v = g2s[eq.r2];
    const uint8_t ec = root_ec[dfind(find_n(u, eq.c1))];
    adj[u].emplace_back(v, ec);
    adj[v].emplace_back(u, ec);
  }
  uint8_t root = 0;
  for (uint8_t i = 1; i < n; ++i) {
    if (implied_incident[i] > implied_incident[root] ||
        (implied_incident[i] == implied_incident[root] &&
         adj[i].size() > adj[root].size())) {
      root = i;
    }
  }
  std::vector<uint8_t> vis(n, 0);
  std::vector<uint8_t> order;
  order.reserve(n);
  std::vector<std::vector<TreeEdge>> children(n);
  std::vector<uint8_t> parent_ec(n, kMaxFjVars);
  std::vector<std::tuple<uint8_t, uint8_t, uint8_t>> extra_edges;
  std::vector<int8_t> parent(n, -1);
  // Track per-EC connectivity established by tree edges (and already-applied
  // cyclic edges). A non-tree edge (u, v, ec) whose endpoints are already
  // connected by edges of the same equivalence class `ec` is logically implied
  // by transitivity of `=` and must not multiply an extra 1/NDV factor.
  std::array<std::array<uint8_t, stats::kMaxLpQueryRels>, kMaxFjVars>
      ec_parent{};
  for (size_t ec = 0; ec < num_ecs; ++ec) {
    for (uint8_t i = 0; i < n; ++i) {
      ec_parent[ec][i] = i;
    }
  }
  auto ec_find = [&](uint8_t ec, uint8_t x) noexcept {
    auto& p = ec_parent[ec];
    while (p[x] != x) {
      p[x] = p[p[x]];
      x = p[x];
    }
    return x;
  };
  auto ec_union = [&](uint8_t ec, uint8_t a, uint8_t b) noexcept {
    a = ec_find(ec, a);
    b = ec_find(ec, b);
    if (a != b) {
      ec_parent[ec][b] = a;
    }
  };
  vis[root] = 1;
  order.push_back(root);
  for (size_t qi = 0; qi < order.size(); ++qi) {
    const uint8_t u = order[qi];
    for (const auto& [v, ec] : adj[u]) {
      if (vis[v] == 0) {
        vis[v] = 1;
        parent[v] = static_cast<int8_t>(u);
        parent_ec[v] = ec;
        children[u].push_back(TreeEdge{v, ec});
        ec_union(ec, u, v);
        for (const ImpliedSameEcEdge& ie : implied_same_ec) {
          if (ie.ec_t == ec &&
              ((ie.u == u && ie.v == v) || (ie.u == v && ie.v == u))) {
            ec_union(ie.ec_x, u, v);
          }
        }
        order.push_back(v);
      } else if ((parent[u] != static_cast<int8_t>(v) || parent_ec[u] != ec) &&
                 u < v) {
        extra_edges.emplace_back(u, v, ec);
      }
    }
  }
  if (order.size() != n) {
    return std::nullopt;
  }

  // Bottom-up sum-product message passing.
  std::vector<BinVec> msg(n);
  bool used_bridge_sample = false;
  double root_total = 0.0;
  for (size_t oi = n; oi-- > 0;) {
    const uint8_t u = order[oi];
    const JoinCeRelSnap& rel = snap.rels[sub_rels[u]];
    const auto& rsd_ptr = rel.stats->RowSampleDataPtr();
    const bool is_root = (u == root);
    const size_t nch = children[u].size();
    bool try_bridge = n >= 3 && (nch >= 2 || (nch >= 1 && !is_root)) &&
                      rel.sample->usable && rsd_ptr != nullptr &&
                      !rel.sample->surviving_rows.empty();
    if (try_bridge) {
      if (!is_root && rsd_ptr->IsColumnElided(
                          static_cast<size_t>(rel_ec_slot[u][parent_ec[u]]))) {
        try_bridge = false;
      }
      for (const TreeEdge& te : children[u]) {
        if (rsd_ptr->IsColumnElided(
                static_cast<size_t>(rel_ec_slot[u][te.ec]))) {
          try_bridge = false;
          break;
        }
      }
    }
    BinVec out{};
    out.fill(0.0);
    double scalar_sum = 0.0;
    if (try_bridge) {
      const size_t nsurv = rel.sample->surviving_rows.size();
      const size_t pick = std::min(nsurv, kMaxFjSampleStrideRows);
      const size_t ncols = rel.eval_schema.ColumnCount();
      const bool any_trunc = rsd_ptr->HasAnyCellTruncated();
      size_t valid_cnt = 0;
      for (size_t t = 0; t < pick; ++t) {
        const size_t ri = rel.sample->surviving_rows[(t * nsurv) / pick];
        const Row& row = rsd_ptr->rows[ri];
        bool ok = true;
        bool has_null = false;
        size_t pbin = 0;
        if (!is_root) {
          const auto ps = static_cast<size_t>(rel_ec_slot[u][parent_ec[u]]);
          if (any_trunc && rsd_ptr->IsCellTruncated(ri, ps, ncols)) {
            ok = false;
          } else if (IsNullOrNan(row[ps])) {
            has_null = true;
          } else {
            pbin = doms[parent_ec[u]].BinOf(row[ps]);
          }
        }
        double prod = 1.0;
        for (const TreeEdge& te : children[u]) {
          if (!ok || has_null) {
            break;
          }
          const auto cs = static_cast<size_t>(rel_ec_slot[u][te.ec]);
          if (any_trunc && rsd_ptr->IsCellTruncated(ri, cs, ncols)) {
            ok = false;
            break;
          }
          if (IsNullOrNan(row[cs])) {
            has_null = true;
            break;
          }
          prod *= msg[te.child][doms[te.ec].BinOf(row[cs])];
        }
        if (!ok) {
          continue;
        }
        ++valid_cnt;
        if (has_null) {
          continue;
        }
        if (is_root) {
          scalar_sum += prod;
        } else {
          out[pbin] += prod;
        }
      }
      if (valid_cnt > 0) {
        const double sf = rel.est_rows / static_cast<double>(valid_cnt);
        if (is_root) {
          if (scalar_sum == 0.0 && rsd_ptr->rows.size() < rel.stats->Rows()) {
            double indep = 1.0;
            for (const TreeEdge& te : children[u]) {
              const size_t tb = doms[te.ec].TotalBins();
              double dot = 0.0;
              for (size_t b = 0; b < tb; ++b) {
                dot += freq[u][te.ec][b] * msg[te.child][b];
              }
              indep *= dot / std::max(1.0, freq_sum[u][te.ec]);
            }
            if (indep * static_cast<double>(valid_cnt) < 4.0) {
              try_bridge = false;
            }
          }
          if (try_bridge) {
            scalar_sum *= sf;
            used_bridge_sample = true;
          }
        } else {
          for (size_t b = 0; b < doms[parent_ec[u]].TotalBins(); ++b) {
            out[b] *= sf;
          }
          used_bridge_sample = true;
        }
      } else {
        try_bridge = false;
      }
    }
    if (!try_bridge) {
      if (is_root && nch == 1) {
        const TreeEdge& te = children[u][0];
        const size_t tb = doms[te.ec].TotalBins();
        for (size_t b = 0; b < tb; ++b) {
          scalar_sum += freq[u][te.ec][b] * msg[te.child][b];
        }
      } else {
        double factor = 1.0;
        for (const TreeEdge& te : children[u]) {
          const size_t tb = doms[te.ec].TotalBins();
          double dot = 0.0;
          for (size_t b = 0; b < tb; ++b) {
            dot += freq[u][te.ec][b] * msg[te.child][b];
          }
          const double denom = std::max(1.0, freq_sum[u][te.ec]);
          factor *= (dot / denom);
        }
        if (is_root) {
          scalar_sum = rel.est_rows * factor;
        } else {
          const size_t tb = doms[parent_ec[u]].TotalBins();
          for (size_t b = 0; b < tb; ++b) {
            out[b] = freq[u][parent_ec[u]][b] * factor;
          }
        }
      }
    }
    if (is_root) {
      root_total = scalar_sum;
    } else {
      const uint8_t pec = parent_ec[u];
      const size_t tb = doms[pec].TotalBins();
      msg[u].fill(0.0);
      for (size_t b = 0; b < tb; ++b) {
        msg[u][b] = out[b] / std::max(1.0, doms[pec].bin_ndv[b]);
      }
    }
  }
  if (!used_sample_signal && !used_bridge_sample) {
    return std::nullopt;
  }
  // Apply non-redundant cyclic extra edges as selectivity multipliers.
  const auto has_nonnull_unique_key = [](const Table& tbl,
                                         const TableStatistics& st,
                                         const std::vector<size_t>& cols) {
    for (size_t ii = 0; ii < tbl.IndexCount(); ++ii) {
      const Index& idx = tbl.GetIndex(ii);
      if (idx.IsSearch() || !idx.IsUnique() || idx.sc_.key_.empty()) {
        continue;
      }
      const bool covered = std::ranges::all_of(idx.sc_.key_, [&](slot_t kc) {
        const auto sz = static_cast<size_t>(kc);
        return sz < st.Columns() && st.Column(sz).IsMeasured() &&
               st.Column(sz).NullCount() == 0 &&
               std::ranges::find(cols, sz) != cols.end();
      });
      if (covered) {
        return true;
      }
    }
    return false;
  };
  for (const auto& [u, v, ec] : extra_edges) {
    if (ec_find(ec, u) == ec_find(ec, v)) {
      continue;
    }
    const size_t tb = doms[ec].TotalBins();
    double dot = 0.0;
    for (size_t b = 0; b < tb; ++b) {
      dot += (freq[u][ec][b] * freq[v][ec][b]) /
             std::max(1.0, doms[ec].bin_ndv[b]);
    }
    const double denom = std::max(1.0, freq_sum[u][ec] * freq_sum[v][ec]);
    double sel = std::clamp(dot / denom, 0.0, 1.0);
    if (sel > 0.0) {
      // When `u` and `v` are already joined on a shared EC set `S` (composite
      // key / multi-key join such as `(partkey, suppkey)`), multiplying the
      // unconditional 1-column selectivity `1 / NDV(ec)` double-counts across
      // `S` (`1 / (NDV(S) * NDV(ec))` instead of `1 / NDV(S, ec)`). Use the
      // incremental composite-domain factor `NDV(S) / NDV(S U {ec})` from
      // unfiltered base-table stats, scaled by any 1-column overlap attenuation
      // below `1 / NDV(ec)` (so disjoint/skewed ranges are preserved).
      std::vector<size_t> u_cols_s;
      std::vector<size_t> v_cols_s;
      for (size_t k = 0; k < num_ecs; ++k) {
        if (k != ec && rel_ec_slot[u][k] >= 0 && rel_ec_slot[v][k] >= 0 &&
            ec_find(static_cast<uint8_t>(k), u) ==
                ec_find(static_cast<uint8_t>(k), v)) {
          u_cols_s.push_back(static_cast<size_t>(rel_ec_slot[u][k]));
          v_cols_s.push_back(static_cast<size_t>(rel_ec_slot[v][k]));
        }
      }
      if (!u_cols_s.empty()) {
        const JoinCeRelSnap& ru = snap.rels[sub_rels[u]];
        const JoinCeRelSnap& rv = snap.rels[sub_rels[v]];
        const auto u_ec_slot = static_cast<size_t>(rel_ec_slot[u][ec]);
        const auto v_ec_slot = static_cast<size_t>(rel_ec_slot[v][ec]);
        const double ru_base = std::max(1.0, ru.base_rows);
        const double rv_base = std::max(1.0, rv.base_rows);
        const auto est_base_ndv = [&](const JoinCeRelSnap& r,
                                      const std::vector<size_t>& cols,
                                      double base, double lo) {
          if (cols.size() == 1) {
            return std::clamp(
                static_cast<double>(r.stats->Column(cols[0]).Distinct()), lo,
                base);
          }
          if (has_nonnull_unique_key(*r.table, *r.stats, cols)) {
            return base;
          }
          return std::clamp(r.stats->EstimateDistinctRows(cols), lo, base);
        };
        const double ndv_u_s = est_base_ndv(ru, u_cols_s, ru_base, 1.0);
        const double ndv_v_s = est_base_ndv(rv, v_cols_s, rv_base, 1.0);
        std::vector<size_t> u_cols_se = u_cols_s;
        u_cols_se.push_back(u_ec_slot);
        std::vector<size_t> v_cols_se = v_cols_s;
        v_cols_se.push_back(v_ec_slot);
        const double ndv_u_se = est_base_ndv(ru, u_cols_se, ru_base, ndv_u_s);
        const double ndv_v_se = est_base_ndv(rv, v_cols_se, rv_base, ndv_v_s);
        const double ndv_s = std::max(ndv_u_s, ndv_v_s);
        const double ndv_se = std::max(ndv_u_se, ndv_v_se);
        const double sel_cond =
            std::clamp(ndv_s / std::max(ndv_s, ndv_se), 0.0, 1.0);
        const double ndv_u_e =
            static_cast<double>(ru.stats->Column(u_ec_slot).Distinct());
        const double ndv_v_e =
            static_cast<double>(rv.stats->Column(v_ec_slot).Distinct());
        const double base_1d = 1.0 / std::max(1.0, std::max(ndv_u_e, ndv_v_e));
        const double overlap_ratio = std::clamp(sel / base_1d, 0.0, 1.0);
        sel = std::max(sel, sel_cond * overlap_ratio);
      }
    }
    ec_union(ec, u, v);
    root_total *= std::clamp(sel, 0.0, 1.0);
  }
  return std::isfinite(root_total) && root_total >= 0.0
             ? std::optional<double>(root_total)
             : std::nullopt;
}

double RoundUpLpSum(long double v) noexcept {
  if (!std::isfinite(v) || v < 0.0L ||
      v > static_cast<long double>(std::numeric_limits<double>::max())) {
    return std::numeric_limits<double>::infinity();
  }
  double out = static_cast<double>(v);
  if (static_cast<long double>(out) < v) {
    out = std::nextafter(out, std::numeric_limits<double>::infinity());
  }
  return out;
}

bool ResolveSnapCol(const JoinCeSnapshot& snap, const Expression& e,
                    uint8_t* out_r, uint16_t* out_c) {
  if (!e || e->Type() != TypeTag::kColumnValue) {
    return false;
  }
  const ColumnName& cn = e->AsColumnValue().GetColumnName();
  if (cn.name.empty() || cn.name == "*") {
    return false;
  }
  if (!cn.schema.empty()) {
    for (uint8_t i = 0; i < snap.rels.size(); ++i) {
      if (!snap.rels[i].valid ||
          !IdentifierEquals(snap.rels[i].alias, cn.schema)) {
        continue;
      }
      const int off =
          snap.rels[i].table->GetSchema().Offset(ColumnName("", cn.name));
      if (off < 0) {
        return false;
      }
      *out_r = i;
      *out_c = static_cast<uint16_t>(off);
      return true;
    }
    return false;
  }
  bool found = false;
  for (uint8_t i = 0; i < snap.rels.size(); ++i) {
    if (!snap.rels[i].valid) {
      continue;
    }
    const int off =
        snap.rels[i].table->GetSchema().Offset(ColumnName("", cn.name));
    if (off >= 0) {
      if (found) {
        return false;
      }
      *out_r = i;
      *out_c = static_cast<uint16_t>(off);
      found = true;
    }
  }
  return found;
}

// Estimates the combined selectivity of residual non-equi join predicates over
// surviving base-relation samples (O(K log K) two-pointer pass for col-op-col
// comparisons, bounded 16x16 grid eval for general safe 2-rel expressions, and
// histogram/textbook fallback). Always returns a finite value in [0.0, 1.0].
double EstimateResidualNonEqSelectivity(
    const JoinCeSnapshot& snap, std::span<const JoinCeNonEq* const> non_eqs) {
  double total_sel = 1.0;
  for (const JoinCeNonEq* ne : non_eqs) {
    if (ne == nullptr || !ne->expr) {
      continue;
    }
    const Expression& expr = ne->expr;
    std::optional<double> est;

    // Fast path 1: binary column-to-column comparison (r1.c1 <op> r2.c2).
    if (expr->Type() == TypeTag::kBinaryExp) {
      const auto& bin = expr->AsBinaryExpression();
      const BinaryOperation op = bin.Op();
      const bool cmp_op = op == BinaryOperation::kLessThan ||
                          op == BinaryOperation::kLessThanEquals ||
                          op == BinaryOperation::kGreaterThan ||
                          op == BinaryOperation::kGreaterThanEquals ||
                          op == BinaryOperation::kNotEquals ||
                          op == BinaryOperation::kEquals ||
                          op == BinaryOperation::kIsDistinctFrom ||
                          op == BinaryOperation::kIsNotDistinctFrom;
      uint8_t r1 = 0;
      uint8_t r2 = 0;
      uint16_t c1 = 0;
      uint16_t c2 = 0;
      if (cmp_op && ResolveSnapCol(snap, bin.Left(), &r1, &c1) &&
          ResolveSnapCol(snap, bin.Right(), &r2, &c2) && r1 != r2) {
        const JoinCeRelSnap& rel1 = snap.rels[r1];
        const JoinCeRelSnap& rel2 = snap.rels[r2];
        const Column& m1 = rel1.table->GetSchema().GetColumn(c1);
        const Column& m2 = rel2.table->GetSchema().GetColumn(c2);
        const bool compat =
            m1.Type() == m2.Type() &&
            (m1.Type() != ValueType::kInt64 ||
             m1.IsUnsigned() == m2.IsUnsigned()) &&
            CollationOf(m1.GetCollation()) == CollationOf(m2.GetCollation());
        if (compat && c1 < rel1.stats->Columns() &&
            c2 < rel2.stats->Columns()) {
          const Collation coll = CollationOf(m1.GetCollation());
          const ColumnStats& cs1 = rel1.stats->Column(c1);
          const ColumnStats& cs2 = rel2.stats->Column(c2);

          // Exact MinMax disjointness short-circuit (valid for any subset of
          // rows because base MinMax bounds all surviving rows).
          if (const auto& mm1 = cs1.MinMax(); mm1.has_value()) {
            if (const auto& mm2 = cs2.MinMax(); mm2.has_value()) {
              const bool no_nulls =
                  cs1.NullCount() == 0 && cs2.NullCount() == 0;
              const int cmp_lo1_hi2 =
                  CompareUnderCollation(mm1->min_value, mm2->max_value, coll);
              const int cmp_hi1_lo2 =
                  CompareUnderCollation(mm1->max_value, mm2->min_value, coll);
              if (op == BinaryOperation::kLessThan) {
                if (cmp_lo1_hi2 >= 0) {
                  est = 0.0;
                } else if (cmp_hi1_lo2 < 0 && no_nulls) {
                  est = 1.0;
                }
              } else if (op == BinaryOperation::kLessThanEquals) {
                if (cmp_lo1_hi2 > 0) {
                  est = 0.0;
                } else if (cmp_hi1_lo2 <= 0 && no_nulls) {
                  est = 1.0;
                }
              } else if (op == BinaryOperation::kGreaterThan) {
                if (cmp_hi1_lo2 <= 0) {
                  est = 0.0;
                } else if (cmp_lo1_hi2 > 0 && no_nulls) {
                  est = 1.0;
                }
              } else if (op == BinaryOperation::kGreaterThanEquals) {
                if (cmp_hi1_lo2 < 0) {
                  est = 0.0;
                } else if (cmp_lo1_hi2 >= 0 && no_nulls) {
                  est = 1.0;
                }
              } else if (op == BinaryOperation::kNotEquals) {
                if ((cmp_hi1_lo2 < 0 || cmp_lo1_hi2 > 0) && no_nulls) {
                  est = 1.0;
                }
              } else if (op == BinaryOperation::kIsDistinctFrom) {
                if (cmp_hi1_lo2 < 0 || cmp_lo1_hi2 > 0) {
                  if (no_nulls) {
                    est = 1.0;
                  }
                }
              }
            }
          }

          // O(K log K) two-pointer sorted sample comparison over surviving
          // rows.
          if (!est.has_value()) {
            EnsureFilteredRowSample(rel1);
            EnsureFilteredRowSample(rel2);
            const auto& rsd1 = rel1.stats->RowSampleDataPtr();
            const auto& rsd2 = rel2.stats->RowSampleDataPtr();
            if (rel1.sample->usable && rel2.sample->usable && rsd1 != nullptr &&
                rsd2 != nullptr && !rel1.sample->surviving_rows.empty() &&
                !rel2.sample->surviving_rows.empty() &&
                !rsd1->IsColumnElided(c1) && !rsd2->IsColumnElided(c2)) {
              auto extract_side = [](const JoinCeRelSnap& rel,
                                     const RowSampleData& rsd, uint16_t slot,
                                     std::vector<Value>* out_vals,
                                     size_t* out_nulls, bool* out_has_nan,
                                     bool* out_exact_all) {
                constexpr size_t kMaxNonEqSampleSide = 256;
                const size_t nsurv = rel.sample->surviving_rows.size();
                const size_t pick = std::min(nsurv, kMaxNonEqSampleSide);
                const size_t ncols = rel.eval_schema.ColumnCount();
                const bool any_trunc = rsd.HasAnyCellTruncated();
                out_vals->reserve(pick);
                size_t valid = 0;
                for (size_t t = 0; t < pick; ++t) {
                  const size_t ri =
                      rel.sample->surviving_rows[(t * nsurv) / pick];
                  if (any_trunc && rsd.IsCellTruncated(ri, slot, ncols)) {
                    continue;
                  }
                  const Value& v = rsd.rows[ri][slot];
                  if (v.IsNull()) {
                    ++(*out_nulls);
                    ++valid;
                    continue;
                  }
                  if (v.type == ValueType::kDouble &&
                      std::isnan(v.value.double_value)) {
                    *out_has_nan = true;
                    return size_t{0};
                  }
                  out_vals->push_back(v);
                  ++valid;
                }
                *out_exact_all = (rsd.rows.size() == rel.stats->Rows()) &&
                                 (pick == nsurv) && (valid == nsurv);
                return valid;
              };
              std::vector<Value> v1;
              std::vector<Value> v2;
              size_t nulls1 = 0;
              size_t nulls2 = 0;
              bool nan1 = false;
              bool nan2 = false;
              bool exact1 = false;
              bool exact2 = false;
              const size_t n1 =
                  extract_side(rel1, *rsd1, c1, &v1, &nulls1, &nan1, &exact1);
              const size_t n2 =
                  extract_side(rel2, *rsd2, c2, &v2, &nulls2, &nan2, &exact2);
              if (!nan1 && !nan2 && n1 > 0 && n2 > 0) {
                std::ranges::sort(v1, [&](const Value& a, const Value& b) {
                  return CompareUnderCollation(a, b, coll) < 0;
                });
                std::ranges::sort(v2, [&](const Value& a, const Value& b) {
                  return CompareUnderCollation(a, b, coll) < 0;
                });
                uint64_t lt_pairs = 0;
                uint64_t eq_pairs = 0;
                uint64_t gt_pairs = 0;
                size_t j_lt = 0;
                size_t j_le = 0;
                for (const Value& a : v1) {
                  while (j_lt < v2.size() &&
                         CompareUnderCollation(v2[j_lt], a, coll) < 0) {
                    ++j_lt;
                  }
                  if (j_le < j_lt) {
                    j_le = j_lt;
                  }
                  while (j_le < v2.size() &&
                         CompareUnderCollation(v2[j_le], a, coll) <= 0) {
                    ++j_le;
                  }
                  gt_pairs += static_cast<uint64_t>(j_lt);
                  eq_pairs += static_cast<uint64_t>(j_le - j_lt);
                  lt_pairs += static_cast<uint64_t>(v2.size() - j_le);
                }
                const uint64_t nn1 = static_cast<uint64_t>(v1.size());
                const uint64_t nn2 = static_cast<uint64_t>(v2.size());
                const uint64_t total_pairs =
                    static_cast<uint64_t>(n1) * static_cast<uint64_t>(n2);
                const uint64_t both_null = static_cast<uint64_t>(nulls1) *
                                           static_cast<uint64_t>(nulls2);
                const uint64_t one_null =
                    (static_cast<uint64_t>(nulls1) * nn2) +
                    (nn1 * static_cast<uint64_t>(nulls2));
                uint64_t matched = 0;
                switch (op) {
                  case BinaryOperation::kLessThan:
                    matched = lt_pairs;
                    break;
                  case BinaryOperation::kLessThanEquals:
                    matched = lt_pairs + eq_pairs;
                    break;
                  case BinaryOperation::kGreaterThan:
                    matched = gt_pairs;
                    break;
                  case BinaryOperation::kGreaterThanEquals:
                    matched = gt_pairs + eq_pairs;
                    break;
                  case BinaryOperation::kNotEquals:
                    matched = lt_pairs + gt_pairs;
                    break;
                  case BinaryOperation::kEquals:
                    matched = eq_pairs;
                    break;
                  case BinaryOperation::kIsDistinctFrom:
                    matched = lt_pairs + gt_pairs + one_null;
                    break;
                  case BinaryOperation::kIsNotDistinctFrom:
                    matched = eq_pairs + both_null;
                    break;
                  default:
                    break;
                }
                if (total_pairs > 0) {
                  double sel = static_cast<double>(matched) /
                               static_cast<double>(total_pairs);
                  if (matched == 0 && !(exact1 && exact2)) {
                    sel =
                        std::min(0.5 / static_cast<double>(total_pairs), 1e-3);
                  }
                  est = std::clamp(sel, 0.0, 1.0);
                }
              }
            }
          }

          // Histogram/domain fallback when sample is unavailable.
          if (!est.has_value()) {
            const double max_ndv =
                std::max(1.0, std::max(static_cast<double>(cs1.Distinct()),
                                       static_cast<double>(cs2.Distinct())));
            if (op == BinaryOperation::kNotEquals ||
                op == BinaryOperation::kIsDistinctFrom) {
              est = std::clamp(1.0 - (1.0 / max_ndv), 0.01, 0.99);
            } else if (op == BinaryOperation::kEquals ||
                       op == BinaryOperation::kIsNotDistinctFrom) {
              est = std::clamp(1.0 / max_ndv, 1e-6, 1.0);
            } else {
              est = 0.33;
            }
          }
        }
      }
    }

    // Fast path 2: general safe 2-relation expression evaluated on a
    // deterministic strided <= 16x16 grid of surviving base sample rows.
    if (!est.has_value() && std::popcount(ne->mask) == 2 &&
        expr->IsSafeForSampleEval() && !ContainsParameterSlot(expr)) {
      uint8_t r1 = stats::kMaxLpQueryRels;
      uint8_t r2 = stats::kMaxLpQueryRels;
      for (uint8_t i = 0; i < snap.rels.size(); ++i) {
        if ((ne->mask & static_cast<uint16_t>(uint16_t{1} << i)) != 0) {
          if (r1 == stats::kMaxLpQueryRels) {
            r1 = i;
          } else {
            r2 = i;
          }
        }
      }
      if (r1 < snap.rels.size() && r2 < snap.rels.size() &&
          snap.rels[r1].valid && snap.rels[r2].valid) {
        const JoinCeRelSnap& rel1 = snap.rels[r1];
        const JoinCeRelSnap& rel2 = snap.rels[r2];
        EnsureFilteredRowSample(rel1);
        EnsureFilteredRowSample(rel2);
        const auto& rsd1 = rel1.stats->RowSampleDataPtr();
        const auto& rsd2 = rel2.stats->RowSampleDataPtr();
        if (rel1.sample->usable && rel2.sample->usable && rsd1 != nullptr &&
            rsd2 != nullptr && !rel1.sample->surviving_rows.empty() &&
            !rel2.sample->surviving_rows.empty()) {
          std::vector<uint16_t> t1;
          std::vector<uint16_t> t2;
          bool cols_ok = true;
          for (const ColumnName& cn : expr->TouchedColumns()) {
            uint8_t rr = 0;
            uint16_t cc = 0;
            if (!ResolveSnapCol(snap, ColumnValueExp(cn), &rr, &cc) ||
                (rr != r1 && rr != r2)) {
              cols_ok = false;
              break;
            }
            if (rr == r1) {
              if (rsd1->IsColumnElided(cc)) {
                cols_ok = false;
                break;
              }
              t1.push_back(cc);
            } else {
              if (rsd2->IsColumnElided(cc)) {
                cols_ok = false;
                break;
              }
              t2.push_back(cc);
            }
          }
          if (cols_ok) {
            const size_t nc1 = rel1.eval_schema.ColumnCount();
            const size_t nc2 = rel2.eval_schema.ColumnCount();
            std::vector<Column> comb_cols;
            comb_cols.reserve(nc1 + nc2);
            for (size_t i = 0; i < nc1; ++i) {
              const Column& c = rel1.eval_schema.GetColumn(i);
              comb_cols.push_back(
                  c.Projected(ColumnName(rel1.alias, c.Name().name)));
            }
            for (size_t i = 0; i < nc2; ++i) {
              const Column& c = rel2.eval_schema.GetColumn(i);
              comb_cols.push_back(
                  c.Projected(ColumnName(rel2.alias, c.Name().name)));
            }
            const Schema comb_sc("", std::move(comb_cols));
            constexpr size_t kGridSide = 16;
            const size_t ns1 = rel1.sample->surviving_rows.size();
            const size_t ns2 = rel2.sample->surviving_rows.size();
            const size_t p1 = std::min(ns1, kGridSide);
            const size_t p2 = std::min(ns2, kGridSide);
            const bool tr1 = rsd1->HasAnyCellTruncated();
            const bool tr2 = rsd2->HasAnyCellTruncated();
            Row comb_row;
            comb_row.values_.resize(nc1 + nc2);
            size_t eval_pairs = 0;
            size_t true_pairs = 0;
            for (size_t i = 0; i < p1; ++i) {
              const size_t ri1 = rel1.sample->surviving_rows[(i * ns1) / p1];
              if (tr1 && std::ranges::any_of(t1, [&](uint16_t s) {
                    return rsd1->IsCellTruncated(ri1, s, nc1);
                  })) {
                continue;
              }
              const Row& row1 = rsd1->rows[ri1];
              if (row1.Count() != nc1) {
                continue;
              }
              for (size_t c = 0; c < nc1; ++c) {
                comb_row.values_[c] = row1[c];
              }
              for (size_t j = 0; j < p2; ++j) {
                const size_t ri2 = rel2.sample->surviving_rows[(j * ns2) / p2];
                if (tr2 && std::ranges::any_of(t2, [&](uint16_t s) {
                      return rsd2->IsCellTruncated(ri2, s, nc2);
                    })) {
                  continue;
                }
                const Row& row2 = rsd2->rows[ri2];
                if (row2.Count() != nc2) {
                  continue;
                }
                for (size_t c = 0; c < nc2; ++c) {
                  comb_row.values_[nc1 + c] = row2[c];
                }
                ++eval_pairs;
                const StatusOr<Value> rv = expr->TryEvaluate(comb_row, comb_sc);
                if (rv.HasValue() && !rv.Value().IsNull() &&
                    rv.Value().Truthy()) {
                  ++true_pairs;
                }
              }
            }
            const bool full_both = (rsd1->rows.size() == rel1.stats->Rows()) &&
                                   (rsd2->rows.size() == rel2.stats->Rows()) &&
                                   (p1 == ns1) && (p2 == ns2);
            if (eval_pairs >= 16 || (full_both && eval_pairs > 0)) {
              double sel = static_cast<double>(true_pairs) /
                           static_cast<double>(eval_pairs);
              if (true_pairs == 0 && !full_both) {
                sel = std::min(0.5 / static_cast<double>(eval_pairs), 1e-2);
              }
              est = std::clamp(sel, 0.0, 1.0);
            }
          }
        }
      }
    }

    total_sel *= std::clamp(est.value_or(0.25), 0.0, 1.0);
  }
  return std::isfinite(total_sel) ? std::clamp(total_sel, 0.0, 1.0) : 0.25;
}

// Tightens LpBoundSnapshot per-column norms using Stats v9 TLSTEXT9
// `ConditionalLpNorms` range buckets (`cond_kind = 1`, as well as range
// predicates over complete `cond_kind = 0` buckets) via sound Minkowski
// upward-rounded sums over all overlapping buckets + residual.
void TightenLpBoundSnapshotWithRangeConditionalLp(
    const cascades::Memo& memo, const std::vector<std::string>& rels,
    const cascades::RuleContext& context, LpBoundSnapshot* snap) {
  if (snap == nullptr || snap->rels.size() != rels.size()) {
    return;
  }
  struct ColRange {
    bool active{false};
    bool has_range_op{false};
    bool empty{false};
    std::optional<Value> lo;
    bool lo_inc{true};
    std::optional<Value> hi;
    bool hi_inc{true};
  };
  for (size_t ri = 0; ri < rels.size(); ++ri) {
    LpBoundRelSnap& rsnap = snap->rels[ri];
    if (!rsnap.valid || rsnap.cols.empty()) {
      continue;
    }
    const cascades::GroupId sg = memo.FindGroup({rels[ri]});
    if (sg == cascades::kInvalidGroup || sg >= memo.GroupCount()) {
      continue;
    }
    const Expression& filter = memo.Get(sg).filter;
    if (!filter) {
      continue;
    }
    const auto tit = context.tables.find(rels[ri]);
    const auto sit = context.statistics.find(rels[ri]);
    if (tit == context.tables.end() || tit->second == nullptr ||
        sit == context.statistics.end() || sit->second == nullptr) {
      continue;
    }
    const Table& tbl = *tit->second;
    const TableStatistics& bst = *sit->second;
    if (!HasUsableMeasuredColumns(bst) || bst.IsSampled() ||
        bst.LayoutGeneration() == 0 || bst.ExtendedStats() == nullptr ||
        bst.ExtendedStats()->empty()) {
      continue;
    }
    const std::optional<uint64_t> delta_opt =
        tbl.UnanalyzedMutationUpperBound(bst.LayoutGeneration());
    if (!delta_opt.has_value()) {
      continue;
    }
    const double delta_rows = static_cast<double>(*delta_opt);
    const Schema& phys = tbl.GetSchema();
    const size_t ncols = phys.ColumnCount();
    std::vector<ColRange> ranges(ncols);
    bool any_empty = false;
    bool any_active = false;
    for (const Expression& conj : SplitConjuncts(filter)) {
      if (!conj || conj->Type() != TypeTag::kBinaryExp) {
        continue;
      }
      const auto& bin = conj->AsBinaryExpression();
      BinaryOperation op = bin.Op();
      const bool rel_op = op == BinaryOperation::kEquals ||
                          op == BinaryOperation::kLessThan ||
                          op == BinaryOperation::kLessThanEquals ||
                          op == BinaryOperation::kGreaterThan ||
                          op == BinaryOperation::kGreaterThanEquals;
      if (!rel_op || !bin.Left() || !bin.Right()) {
        continue;
      }
      const Expression* col_e = nullptr;
      const Expression* lit_e = nullptr;
      bool flipped = false;
      if (bin.Left()->Type() == TypeTag::kColumnValue &&
          bin.Right()->Type() == TypeTag::kConstantValue &&
          !ContainsParameterSlot(bin.Right())) {
        col_e = &bin.Left();
        lit_e = &bin.Right();
      } else if (bin.Right()->Type() == TypeTag::kColumnValue &&
                 bin.Left()->Type() == TypeTag::kConstantValue &&
                 !ContainsParameterSlot(bin.Left())) {
        col_e = &bin.Right();
        lit_e = &bin.Left();
        flipped = true;
      } else {
        continue;
      }
      if (flipped) {
        if (op == BinaryOperation::kLessThan) {
          op = BinaryOperation::kGreaterThan;
        } else if (op == BinaryOperation::kLessThanEquals) {
          op = BinaryOperation::kGreaterThanEquals;
        } else if (op == BinaryOperation::kGreaterThan) {
          op = BinaryOperation::kLessThan;
        } else if (op == BinaryOperation::kGreaterThanEquals) {
          op = BinaryOperation::kLessThanEquals;
        }
      }
      const int off =
          ResolveColInSchema(phys, (*col_e)->AsColumnValue().GetColumnName());
      if (off < 0 || static_cast<size_t>(off) >= ncols) {
        continue;
      }
      const Column& ccol = phys.GetColumn(static_cast<size_t>(off));
      const Value& raw_lv = (*lit_e)->AsConstantValue().GetValue();
      ColRange& cr = ranges[static_cast<size_t>(off)];
      if (raw_lv.IsNull() || (raw_lv.type == ValueType::kDouble &&
                              std::isnan(raw_lv.value.double_value))) {
        cr.active = true;
        cr.empty = true;
        any_empty = true;
        continue;
      }
      if (raw_lv.type != ccol.Type() ||
          (raw_lv.type == ValueType::kInt64 &&
           raw_lv.IsUnsigned() != ccol.IsUnsigned()) ||
          (raw_lv.type == ValueType::kVarChar &&
           (raw_lv.IsJson() || raw_lv.Collation() != 0 ||
            ccol.GetCollation() != 0))) {
        continue;
      }
      Value lv = raw_lv;
      if (lv.type == ValueType::kDouble && lv.value.double_value == 0.0) {
        lv = Value(0.0);
      }
      const Collation coll = CollationOf(ccol.GetCollation());
      auto tighten_lo = [&](const Value& v, bool inc) {
        if (!cr.lo.has_value()) {
          cr.lo = v;
          cr.lo_inc = inc;
        } else {
          const int cmp = CompareUnderCollation(v, *cr.lo, coll);
          if (cmp > 0 || (cmp == 0 && !inc)) {
            cr.lo = v;
            cr.lo_inc = inc;
          }
        }
      };
      auto tighten_hi = [&](const Value& v, bool inc) {
        if (!cr.hi.has_value()) {
          cr.hi = v;
          cr.hi_inc = inc;
        } else {
          const int cmp = CompareUnderCollation(v, *cr.hi, coll);
          if (cmp < 0 || (cmp == 0 && !inc)) {
            cr.hi = v;
            cr.hi_inc = inc;
          }
        }
      };
      cr.active = true;
      any_active = true;
      if (op == BinaryOperation::kEquals) {
        tighten_lo(lv, true);
        tighten_hi(lv, true);
      } else {
        cr.has_range_op = true;
        if (op == BinaryOperation::kGreaterThan) {
          tighten_lo(lv, false);
        } else if (op == BinaryOperation::kGreaterThanEquals) {
          tighten_lo(lv, true);
        } else if (op == BinaryOperation::kLessThan) {
          tighten_hi(lv, false);
        } else if (op == BinaryOperation::kLessThanEquals) {
          tighten_hi(lv, true);
        }
      }
      if (cr.lo.has_value() && cr.hi.has_value()) {
        const int cmp = CompareUnderCollation(*cr.lo, *cr.hi, coll);
        if (cmp > 0 || (cmp == 0 && (!cr.lo_inc || !cr.hi_inc))) {
          cr.empty = true;
          any_empty = true;
        }
      }
    }
    if (any_empty) {
      for (LpBoundRelSnap::ColNorm& cn : rsnap.cols) {
        cn.l1 = 0.0;
        cn.l2 = 0.0;
        cn.l4 = 0.0;
        cn.linf = 0.0;
        cn.exact_upper = true;
        cn.linf_exact_upper = true;
      }
      continue;
    }
    if (!any_active) {
      continue;
    }
    for (LpBoundRelSnap::ColNorm& cn : rsnap.cols) {
      for (const ExtendedStatEntry& entry : *bst.ExtendedStats()) {
        if (entry.is_sampled || entry.cols.size() != 1 ||
            entry.cols[0] != cn.slot) {
          continue;
        }
        const auto* lp = std::get_if<ConditionalLpNorms>(&entry.payload);
        if (lp == nullptr || lp->cond_col == kUnconditionalLpCondCol ||
            lp->cond_col >= ncols || lp->buckets.empty()) {
          continue;
        }
        const ColRange& cr = ranges[lp->cond_col];
        if (!cr.active) {
          continue;
        }
        // Require completeness (residual bucket present with exact_flags != 0)
        // and exact_flags != 0 on every value/range bucket before tightening.
        const ConditionalLpBucket* residual = nullptr;
        bool has_range_buckets = false;
        bool all_complete = true;
        for (const ConditionalLpBucket& b : lp->buckets) {
          if (b.cond_kind == 2) {
            if (b.exact_flags == 0 || !std::isfinite(b.l1) || b.l1 < 0.0) {
              all_complete = false;
              break;
            }
            residual = &b;
          } else if (b.cond_kind == 0 || b.cond_kind == 1) {
            if (b.exact_flags == 0 || !std::isfinite(b.l1) || b.l1 < 0.0) {
              all_complete = false;
              break;
            }
            if (b.cond_kind == 1) {
              has_range_buckets = true;
            }
          }
        }
        if (!all_complete || residual == nullptr ||
            (!has_range_buckets && !cr.has_range_op)) {
          continue;
        }
        const Collation coll =
            CollationOf(phys.GetColumn(lp->cond_col).GetCollation());
        long double sum_l1 = 0.0L;
        long double sum_l2 = 0.0L;
        long double sum_l4 = 0.0L;
        long double sum_linf = 0.0L;
        bool all_norms_exact = true;
        bool all_linf_exact = true;
        size_t matched = 0;
        auto add_bucket = [&](const ConditionalLpBucket& b) {
          if (b.l1 == 0.0) {
            return;
          }
          ++matched;
          sum_l1 += static_cast<long double>(b.l1);
          if ((b.exact_flags & 0x01U) != 0 && std::isfinite(b.l2) &&
              std::isfinite(b.l4) && std::isfinite(b.linf)) {
            sum_l2 += static_cast<long double>(b.l2);
            sum_l4 += static_cast<long double>(b.l4);
            sum_linf += static_cast<long double>(b.linf);
          } else if ((b.exact_flags & 0x02U) != 0 && std::isfinite(b.linf)) {
            all_norms_exact = false;
            sum_linf += static_cast<long double>(b.linf);
          } else {
            all_norms_exact = false;
            all_linf_exact = false;
          }
        };
        for (const ConditionalLpBucket& b : lp->buckets) {
          if (b.cond_kind == 1) {
            const bool b_lo_inc = (b.bucket_flags & 0x01U) != 0;
            const bool b_hi_inc = (b.bucket_flags & 0x02U) != 0;
            const bool b_lo_trunc = (b.bucket_flags & 0x04U) != 0;
            const bool b_hi_trunc = (b.bucket_flags & 0x08U) != 0;
            const Column& cond_col_meta = phys.GetColumn(lp->cond_col);
            const bool lo_valid =
                !IsNullOrNan(b.val_lo) && b.val_lo.type == cond_col_meta.Type();
            const bool hi_valid =
                !IsNullOrNan(b.val_hi) && b.val_hi.type == cond_col_meta.Type();
            bool disjoint = false;
            if (hi_valid && !b_hi_trunc && cr.lo.has_value()) {
              const int cmp = CompareUnderCollation(b.val_hi, *cr.lo, coll);
              if (cmp < 0 || (cmp == 0 && !(b_hi_inc && cr.lo_inc))) {
                disjoint = true;
              }
            }
            if (!disjoint && lo_valid && !b_lo_trunc && cr.hi.has_value()) {
              const int cmp = CompareUnderCollation(b.val_lo, *cr.hi, coll);
              if (cmp > 0 || (cmp == 0 && !(b_lo_inc && cr.hi_inc))) {
                disjoint = true;
              }
            }
            if (!disjoint) {
              add_bucket(b);
            }
          } else if (b.cond_kind == 0) {
            const Column& cond_col_meta = phys.GetColumn(lp->cond_col);
            const bool trunc = (b.bucket_flags & 0x04U) != 0;
            const bool val_valid =
                !IsNullOrNan(b.val_lo) && b.val_lo.type == cond_col_meta.Type();
            bool overlaps = trunc || !val_valid;
            if (!overlaps) {
              bool ok_lo = true;
              if (cr.lo.has_value()) {
                const int cmp = CompareUnderCollation(b.val_lo, *cr.lo, coll);
                ok_lo = cmp > 0 || (cmp == 0 && cr.lo_inc);
              }
              bool ok_hi = true;
              if (cr.hi.has_value()) {
                const int cmp = CompareUnderCollation(b.val_lo, *cr.hi, coll);
                ok_hi = cmp < 0 || (cmp == 0 && cr.hi_inc);
              }
              overlaps = ok_lo && ok_hi;
            }
            if (overlaps) {
              add_bucket(b);
            }
          }
        }
        if (residual->l1 > 0.0) {
          add_bucket(*residual);
        }
        stats::JoinKeyNorms cond_base{};
        if (matched == 0) {
          cond_base.l1 = 0.0;
          cond_base.l2 = 0.0;
          cond_base.l4 = 0.0;
          cond_base.linf = 0.0;
          cond_base.exact_upper = true;
          cond_base.linf_exact_upper = true;
        } else {
          const double l1_ub = RoundUpLpSum(sum_l1);
          if (!std::isfinite(l1_ub)) {
            continue;
          }
          cond_base.l1 = l1_ub;
          if (all_norms_exact) {
            cond_base.l2 = std::min(l1_ub, RoundUpLpSum(sum_l2));
            cond_base.l4 = std::min(cond_base.l2, RoundUpLpSum(sum_l4));
            cond_base.linf = std::min(cond_base.l4, RoundUpLpSum(sum_linf));
            cond_base.exact_upper = true;
            cond_base.linf_exact_upper = true;
          } else if (all_linf_exact) {
            cond_base.linf = std::min(l1_ub, RoundUpLpSum(sum_linf));
            cond_base.linf_exact_upper = true;
          } else {
            continue;
          }
        }
        const stats::JoinKeyNorms relaxed =
            stats::RelaxJoinKeyNormsForDelta(cond_base, delta_rows);
        if (!relaxed.exact_upper && !relaxed.linf_exact_upper) {
          continue;
        }
        if (relaxed.l1 < cn.l1) {
          cn.l1 = relaxed.l1;
          if (cn.l2 > cn.l1) cn.l2 = cn.l1;
          if (cn.l4 > cn.l1) cn.l4 = cn.l1;
          if (cn.linf > cn.l1) cn.linf = cn.l1;
        }
        auto min_pos = [](double* dst, double v, double cap) {
          if (!std::isfinite(v) || v < 0.0) {
            return;
          }
          const double clamped = std::min(v, cap);
          if (*dst <= 0.0 || clamped < *dst) {
            *dst = clamped;
          }
        };
        if (relaxed.exact_upper) {
          min_pos(&cn.l2, relaxed.l2, cn.l1);
          min_pos(&cn.l4, relaxed.l4, cn.l1);
          min_pos(&cn.linf, relaxed.linf, cn.l1);
          cn.exact_upper = true;
          cn.linf_exact_upper = true;
        } else if (relaxed.linf_exact_upper) {
          min_pos(&cn.linf, relaxed.linf, cn.l1);
          cn.linf_exact_upper = true;
        }
      }
    }
  }
}

}  // namespace plan_detail

std::shared_ptr<JoinCeCache> MakeJoinCeCache() {
  auto c = std::make_shared<JoinCeCache>();
  c->sample_cache = std::make_shared<plan_detail::FilteredSampleCache>();
  return c;
}

bool PrimeJoinCeCache(JoinCeCache& cache, const cascades::Memo& memo,
                      const std::vector<std::string>& rels,
                      const std::vector<Expression>& conj_exprs,
                      const cascades::RuleContext& context, bool want_lp) {
  if (rels.size() < 2 || rels.size() > stats::kMaxLpQueryRels) {
    return false;
  }
  const size_t rev = memo.Revision();
  std::vector<uint64_t> fvs;
  std::vector<uint8_t> bflags;
  fvs.reserve(rels.size());
  bflags.reserve(rels.size());
  for (const std::string& r : rels) {
    if (!memo.ContainsRelation({r})) {
      return false;
    }
    const cascades::GroupId sg = memo.FindGroup({r});
    if (sg == cascades::kInvalidGroup || sg >= memo.GroupCount()) {
      return false;
    }
    fvs.push_back(memo.Get(sg).filter_version);
    bflags.push_back(plan_detail::ComputeRelBaseFlags(memo.Get(sg)));
  }
  {
    std::lock_guard<std::mutex> lk(cache.mu);
    if (cache.primed && cache.memo_revision == rev && cache.rels == rels &&
        cache.filter_versions == fvs && cache.rel_base_flags == bflags &&
        cache.want_lp == want_lp &&
        cache.primed_conjs.size() == conj_exprs.size()) {
      return (cache.ce_snap != nullptr && !cache.ce_snap->eqs.empty()) ||
             (cache.lp_snap != nullptr && !cache.lp_snap->eqs.empty());
    }
  }
  // Build snapshots completely outside JoinCeCache::mu so no optimizer lock
  // is ever held across storage or metadata access.
  std::shared_ptr<plan_detail::JoinCeSnapshot> ce_snap =
      plan_detail::BuildJoinCeSnapshot(memo, rels, conj_exprs, context, nullptr,
                                       cache.sample_cache);
  std::shared_ptr<LpBoundSnapshot> lp_snap;
  if (want_lp) {
    if (auto ls = BuildLpBoundSnapshot(memo, rels, conj_exprs, context)) {
      plan_detail::TightenLpBoundSnapshotWithRangeConditionalLp(memo, rels,
                                                                context, &*ls);
      lp_snap = std::make_shared<LpBoundSnapshot>(std::move(*ls));
    }
  }
  std::lock_guard<std::mutex> lk(cache.mu);
  if (cache.primed && cache.memo_revision == rev && cache.rels == rels &&
      cache.filter_versions == fvs && cache.rel_base_flags == bflags &&
      cache.want_lp == want_lp &&
      cache.primed_conjs.size() == conj_exprs.size()) {
    return (cache.ce_snap != nullptr && !cache.ce_snap->eqs.empty()) ||
           (cache.lp_snap != nullptr && !cache.lp_snap->eqs.empty());
  }
  cache.memo_revision = rev;
  cache.rels = rels;
  cache.primed_conjs = conj_exprs;
  cache.filter_versions = std::move(fvs);
  cache.rel_base_flags = std::move(bflags);
  cache.want_lp = want_lp;
  cache.lp_cache.clear();
  cache.lp_cyclic_cache.clear();
  cache.lp_distinct_cache.clear();
  cache.ce_cache.clear();
  cache.ce_snap = std::move(ce_snap);
  cache.lp_snap = std::move(lp_snap);
  if (want_lp) {
    ++cache.lp_build_count;
  }
  cache.primed = true;
  return (cache.ce_snap != nullptr && !cache.ce_snap->eqs.empty()) ||
         (cache.lp_snap != nullptr && !cache.lp_snap->eqs.empty());
}

JoinCeOutcome EvalCachedJoinCeAndLpBound(JoinCeCache& cache,
                                         const plan_ir::RelBitSet& subset_bits,
                                         bool want_ce, bool want_lp) {
  JoinCeOutcome out;
  std::shared_ptr<const plan_detail::JoinCeSnapshot> ce_snap;
  std::shared_ptr<const LpBoundSnapshot> lp_snap;
  uint16_t lmask = 0;
  uint16_t cmask = 0;
  bool need_lp_eval = false;
  bool need_ce_eval = false;
  size_t ibjs_budget = 0;
  std::vector<uint8_t> sub_rels;
  {
    std::lock_guard<std::mutex> lk(cache.mu);
    if (!cache.primed) {
      return out;
    }
    if (want_lp && cache.lp_snap != nullptr) {
      uint8_t lcnt = 0;
      bool lvalid = true;
      for (size_t i = 0; i < cache.lp_snap->rels.size(); ++i) {
        if (subset_bits.Test(cache.lp_snap->rels[i].rel_bit)) {
          if (!cache.lp_snap->rels[i].valid) {
            lvalid = false;
            break;
          }
          lmask |= static_cast<uint16_t>(uint16_t{1} << i);
          ++lcnt;
        }
      }
      if (lvalid && lcnt >= 2 && lcnt == subset_bits.PopCount()) {
        if (const auto it = cache.lp_cache.find(lmask);
            it != cache.lp_cache.end()) {
          if (std::isfinite(it->second)) {
            out.lp_bound = it->second;
          }
        } else {
          lp_snap = cache.lp_snap;
          need_lp_eval = true;
        }
      }
    }
    if (want_ce && cache.ce_snap != nullptr) {
      bool cvalid = true;
      for (size_t i = 0; i < cache.ce_snap->rels.size(); ++i) {
        if (subset_bits.Test(cache.ce_snap->rels[i].rel_bit)) {
          if (!cache.ce_snap->rels[i].valid) {
            cvalid = false;
            break;
          }
          cmask |= static_cast<uint16_t>(uint16_t{1} << i);
          sub_rels.push_back(static_cast<uint8_t>(i));
        }
      }
      if (cvalid && sub_rels.size() >= 2 &&
          sub_rels.size() == subset_bits.PopCount()) {
        if (const auto it = cache.ce_cache.find(cmask);
            it != cache.ce_cache.end()) {
          out.ce = it->second;
        } else {
          ce_snap = cache.ce_snap;
          need_ce_eval = true;
          if (sub_rels.size() == 2 &&
              cache.ibjs_probes_reserved < plan_detail::kMaxIbjsQueryProbes) {
            ibjs_budget = std::min(
                plan_detail::kMaxIbjsKeysPerJoin,
                plan_detail::kMaxIbjsQueryProbes - cache.ibjs_probes_reserved);
            cache.ibjs_probes_reserved += ibjs_budget;
          }
        }
      }
    }
  }
  if (!need_lp_eval && !need_ce_eval) {
    return out;
  }

  // Evaluate LpBound, CS2, IBJS (takes storage/MVCC locks), and FactorJoin
  // completely outside JoinCeCache::mu.
  double lp_val = std::numeric_limits<double>::quiet_NaN();
  if (need_lp_eval) {
    if (const auto ub = EvalLpBoundSnapshotSubset(*lp_snap, subset_bits);
        ub.has_value() && std::isfinite(*ub) && *ub >= 0.0) {
      lp_val = *ub;
      out.lp_bound = *ub;
    }
  }
  JoinCeResult ce_res;
  size_t probes_used = 0;
  if (need_ce_eval) {
    std::vector<plan_detail::JoinCeEq> sub_eqs;
    for (const plan_detail::JoinCeEq& eq : ce_snap->eqs) {
      const uint16_t em = static_cast<uint16_t>((uint16_t{1} << eq.r1) |
                                                (uint16_t{1} << eq.r2));
      if ((em & cmask) == em) {
        sub_eqs.push_back(eq);
      }
    }
    if (!sub_eqs.empty()) {
      std::vector<const plan_detail::JoinCeNonEq*> sub_non_eqs;
      for (const plan_detail::JoinCeNonEq& ne : ce_snap->non_eqs) {
        if ((ne.mask & cmask) == ne.mask) {
          sub_non_eqs.push_back(&ne);
        }
      }
      std::vector<const plan_detail::JoinCeNonEq*> uncovered_non_eqs;
      if (const auto cs2 = plan_detail::EstimateSubsetCs2(
              *ce_snap, sub_rels, sub_eqs, sub_non_eqs, &uncovered_non_eqs);
          cs2.has_value() && std::isfinite(*cs2) && *cs2 >= 0.0) {
        ce_res = JoinCeResult{*cs2, JoinCeSource::kCs2};
      } else {
        uncovered_non_eqs = sub_non_eqs;
        if (sub_rels.size() == 2 && ibjs_budget > 0) {
          if (const auto ibjs = plan_detail::EstimatePairIbjs(
                  *ce_snap, sub_rels[0], sub_rels[1], sub_eqs, ibjs_budget,
                  &probes_used);
              ibjs.has_value() && std::isfinite(*ibjs) && *ibjs >= 0.0) {
            ce_res = JoinCeResult{*ibjs, JoinCeSource::kIbjs};
          }
        }
        if (ce_res.source == JoinCeSource::kNone) {
          if (const auto fj = plan_detail::EstimateSubsetFactorJoin(
                  *ce_snap, sub_rels, sub_eqs);
              fj.has_value() && std::isfinite(*fj) && *fj >= 0.0) {
            ce_res = JoinCeResult{*fj, JoinCeSource::kFactorJoin};
          }
        }
      }
      if (ce_res.source != JoinCeSource::kNone && !uncovered_non_eqs.empty()) {
        const double res_sel = plan_detail::EstimateResidualNonEqSelectivity(
            *ce_snap, uncovered_non_eqs);
        const double adj = ce_res.rows * res_sel;
        if (std::isfinite(adj) && adj >= 0.0) {
          ce_res.rows = adj;
        }
      }
    }
    out.ce = ce_res;
  }

  std::lock_guard<std::mutex> lk(cache.mu);
  if (ibjs_budget > 0) {
    cache.ibjs_probes_reserved -= (ibjs_budget - probes_used);
    cache.ibjs_probes_used += probes_used;
  }
  if (need_lp_eval && cache.lp_snap == lp_snap) {
    cache.lp_cache.emplace(lmask, lp_val);
  }
  if (need_ce_eval && cache.ce_snap == ce_snap) {
    cache.ce_cache.emplace(cmask, ce_res);
  }
  return out;
}

namespace {

bool SnapshotSubsetMayBeCyclic(const LpBoundSnapshot& snap,
                               const plan_ir::RelBitSet& subset_bits) {
  if (snap.rels.size() > stats::kMaxLpQueryRels) {
    return true;
  }
  std::array<uint8_t, stats::kMaxLpQueryRels> snap_to_sub{};
  snap_to_sub.fill(stats::kMaxLpQueryRels);
  uint8_t n = 0;
  for (uint8_t i = 0; i < snap.rels.size(); ++i) {
    if (!subset_bits.Test(snap.rels[i].rel_bit)) {
      continue;
    }
    if (!snap.rels[i].valid || n >= stats::kMaxLpQueryRels) {
      return true;
    }
    snap_to_sub[i] = n++;
  }
  if (n < 3) {
    return false;
  }
  if (n < subset_bits.PopCount()) {
    return true;
  }
  auto encode_rc = [](uint8_t r, uint16_t c) noexcept -> uint32_t {
    return (static_cast<uint32_t>(r) << 16U) | c;
  };
  std::vector<uint32_t> node_keys;
  node_keys.reserve(snap.eqs.size() * 2);
  for (const LpBoundEqSnap& eq : snap.eqs) {
    if (eq.r1 >= snap.rels.size() || eq.r2 >= snap.rels.size() ||
        snap_to_sub[eq.r1] >= n || snap_to_sub[eq.r2] >= n) {
      continue;
    }
    node_keys.push_back(encode_rc(snap_to_sub[eq.r1], eq.c1));
    node_keys.push_back(encode_rc(snap_to_sub[eq.r2], eq.c2));
  }
  if (node_keys.empty()) {
    return false;
  }
  std::ranges::sort(node_keys);
  node_keys.erase(std::ranges::unique(node_keys).begin(), node_keys.end());
  auto find_node = [&](uint8_t r, uint16_t c) -> size_t {
    const uint32_t k = encode_rc(r, c);
    const auto it = std::ranges::lower_bound(node_keys, k);
    return (it != node_keys.end() && *it == k)
               ? static_cast<size_t>(it - node_keys.begin())
               : node_keys.size();
  };
  std::vector<size_t> parent(node_keys.size());
  for (size_t i = 0; i < parent.size(); ++i) {
    parent[i] = i;
  }
  auto dsu_find = [&](size_t x) -> size_t {
    while (parent[x] != x) {
      parent[x] = parent[parent[x]];
      x = parent[x];
    }
    return x;
  };
  for (const LpBoundEqSnap& eq : snap.eqs) {
    if (eq.r1 >= snap.rels.size() || eq.r2 >= snap.rels.size() ||
        snap_to_sub[eq.r1] >= n || snap_to_sub[eq.r2] >= n) {
      continue;
    }
    const size_t a = dsu_find(find_node(snap_to_sub[eq.r1], eq.c1));
    const size_t b = dsu_find(find_node(snap_to_sub[eq.r2], eq.c2));
    if (a != b) {
      parent[b] = a;
    }
  }
  std::vector<uint8_t> root_to_var(node_keys.size(), stats::kMaxLpQueryVars);
  uint8_t num_vars = 0;
  std::array<uint32_t, stats::kMaxLpQueryRels> atom_masks{};
  for (size_t i = 0; i < node_keys.size(); ++i) {
    const size_t rt = dsu_find(i);
    if (root_to_var[rt] == stats::kMaxLpQueryVars) {
      if (num_vars >= stats::kMaxLpQueryVars) {
        return true;
      }
      root_to_var[rt] = num_vars++;
    }
    const uint8_t r = static_cast<uint8_t>(node_keys[i] >> 16U);
    atom_masks[r] |= uint32_t{1} << root_to_var[rt];
  }
  // GYO ear-removal test on hypergraph bitmasks.
  std::array<uint8_t, stats::kMaxLpQueryRels> alive{};
  for (uint8_t i = 0; i < n; ++i) {
    if (atom_masks[i] == 0) {
      return false;
    }
    alive[i] = 1;
  }
  uint32_t var_alive =
      num_vars == 32 ? ~uint32_t{0} : ((uint32_t{1} << num_vars) - 1U);
  bool changed = true;
  while (changed) {
    changed = false;
    for (uint8_t v = 0; v < num_vars; ++v) {
      const uint32_t bit = uint32_t{1} << v;
      if ((var_alive & bit) == 0) {
        continue;
      }
      size_t deg = 0;
      for (uint8_t a = 0; a < n; ++a) {
        if (alive[a] && (atom_masks[a] & bit) != 0) {
          ++deg;
        }
      }
      if (deg <= 1) {
        var_alive &= ~bit;
        changed = true;
      }
    }
    for (uint8_t a = 0; a < n; ++a) {
      if (!alive[a]) {
        continue;
      }
      const uint32_t ma = atom_masks[a] & var_alive;
      if (ma == 0) {
        alive[a] = 0;
        changed = true;
        continue;
      }
      for (uint8_t b = 0; b < n; ++b) {
        if (a == b || !alive[b]) {
          continue;
        }
        const uint32_t mb = atom_masks[b] & var_alive;
        if ((ma & mb) == ma) {
          alive[a] = 0;
          changed = true;
          break;
        }
      }
    }
  }
  for (uint8_t a = 0; a < n; ++a) {
    if (alive[a]) {
      return true;
    }
  }
  return false;
}

}  // namespace

bool EvalCachedLpSnapshotMayBeCyclic(const std::shared_ptr<JoinCeCache>& cache,
                                     const plan_ir::RelBitSet& subset_bits) {
  const size_t want_cnt = subset_bits.PopCount();
  if (want_cnt < 3) {
    return false;
  }
  if (cache == nullptr) {
    return true;
  }
  std::shared_ptr<const LpBoundSnapshot> lp_snap;
  uint16_t lmask = 0;
  {
    std::lock_guard<std::mutex> lk(cache->mu);
    if (!cache->primed || cache->lp_snap == nullptr) {
      return true;
    }
    uint8_t lcnt = 0;
    for (size_t i = 0; i < cache->lp_snap->rels.size(); ++i) {
      if (subset_bits.Test(cache->lp_snap->rels[i].rel_bit)) {
        if (!cache->lp_snap->rels[i].valid) {
          return true;
        }
        lmask |= static_cast<uint16_t>(uint16_t{1} << i);
        ++lcnt;
      }
    }
    if (lcnt != want_cnt) {
      return true;
    }
    if (const auto it = cache->lp_cyclic_cache.find(lmask);
        it != cache->lp_cyclic_cache.end()) {
      return it->second;
    }
    lp_snap = cache->lp_snap;
  }
  const bool cyclic = SnapshotSubsetMayBeCyclic(*lp_snap, subset_bits);
  std::lock_guard<std::mutex> lk(cache->mu);
  if (cache->lp_snap == lp_snap) {
    cache->lp_cyclic_cache.emplace(lmask, cyclic);
  }
  return cyclic;
}

std::optional<double> EvalCachedLpBoundSubset(
    const std::shared_ptr<JoinCeCache>& cache,
    const plan_ir::RelBitSet& subset_bits) {
  if (cache == nullptr) {
    return std::nullopt;
  }
  return EvalCachedJoinCeAndLpBound(*cache, subset_bits, /*want_ce=*/false,
                                    /*want_lp=*/true)
      .lp_bound;
}

std::optional<double> LookupCachedLpDistinctBound(
    const std::shared_ptr<JoinCeCache>& cache,
    const plan_ir::RelBitSet& subset_bits, bool* hit) {
  if (hit != nullptr) {
    *hit = false;
  }
  if (cache == nullptr) {
    return std::nullopt;
  }
  std::lock_guard<std::mutex> lk(cache->mu);
  if (!cache->primed || cache->lp_snap == nullptr) {
    return std::nullopt;
  }
  uint16_t lmask = 0;
  uint8_t lcnt = 0;
  for (size_t i = 0; i < cache->lp_snap->rels.size(); ++i) {
    if (subset_bits.Test(cache->lp_snap->rels[i].rel_bit)) {
      lmask |= static_cast<uint16_t>(uint16_t{1} << i);
      ++lcnt;
    }
  }
  if (lcnt < 3 || lcnt != subset_bits.PopCount()) {
    return std::nullopt;
  }
  const auto it = cache->lp_distinct_cache.find(lmask);
  if (it == cache->lp_distinct_cache.end()) {
    return std::nullopt;
  }
  if (hit != nullptr) {
    *hit = true;
  }
  return std::isfinite(it->second) ? std::optional<double>(it->second)
                                   : std::nullopt;
}

void StoreCachedLpDistinctBound(const std::shared_ptr<JoinCeCache>& cache,
                                const plan_ir::RelBitSet& subset_bits,
                                std::optional<double> value) {
  if (cache == nullptr) {
    return;
  }
  std::lock_guard<std::mutex> lk(cache->mu);
  if (!cache->primed || cache->lp_snap == nullptr) {
    return;
  }
  uint16_t lmask = 0;
  uint8_t lcnt = 0;
  for (size_t i = 0; i < cache->lp_snap->rels.size(); ++i) {
    if (subset_bits.Test(cache->lp_snap->rels[i].rel_bit)) {
      lmask |= static_cast<uint16_t>(uint16_t{1} << i);
      ++lcnt;
    }
  }
  if (lcnt < 3 || lcnt != subset_bits.PopCount()) {
    return;
  }
  cache->lp_distinct_cache.emplace(
      lmask, value.has_value() && std::isfinite(*value)
                 ? *value
                 : std::numeric_limits<double>::quiet_NaN());
}

JoinCeOutcome TryEvalCachedOrLocalJoinCeAndLpBound(
    const std::shared_ptr<JoinCeCache>& cache, const cascades::Memo& memo,
    const std::vector<std::string>& mg_rels,
    const std::vector<Expression>& lp_preds,
    const plan_ir::RelBitSet& subset_bits, bool untagged, bool want_ce,
    bool want_lp, const cascades::RuleContext& context) {
  if (!want_ce && !want_lp) {
    return {};
  }
  if (cache != nullptr && untagged) {
    bool covers = false;
    bool can_refresh = false;
    bool refresh_want_lp = want_lp;
    std::vector<std::string> refresh_rels;
    std::vector<Expression> refresh_conjs;
    {
      std::lock_guard<std::mutex> lk(cache->mu);
      if (cache->primed && cache->rels.size() >= mg_rels.size() &&
          std::ranges::all_of(mg_rels, [&](const std::string& r) {
            return std::ranges::find(cache->rels, r) != cache->rels.end();
          })) {
        refresh_want_lp = want_lp || cache->want_lp;
        covers = cache->rels.size() == cache->filter_versions.size() &&
                 cache->rels.size() == cache->rel_base_flags.size() &&
                 (!want_lp || cache->want_lp);
        if (!covers) {
          refresh_rels = cache->rels;
          refresh_conjs = cache->primed_conjs;
          can_refresh = true;
        } else {
          refresh_rels = cache->rels;
          refresh_conjs = cache->primed_conjs;
        }
      }
    }
    if (covers) {
      for (size_t i = 0; i < refresh_rels.size(); ++i) {
        const cascades::GroupId sg = memo.FindGroup({refresh_rels[i]});
        std::lock_guard<std::mutex> lk(cache->mu);
        if (cache->rels.size() != refresh_rels.size() ||
            cache->rels[i] != refresh_rels[i] ||
            i >= cache->filter_versions.size() ||
            i >= cache->rel_base_flags.size() ||
            sg == cascades::kInvalidGroup || sg >= memo.GroupCount() ||
            memo.Get(sg).filter_version != cache->filter_versions[i] ||
            plan_detail::ComputeRelBaseFlags(memo.Get(sg)) !=
                cache->rel_base_flags[i]) {
          covers = false;
          can_refresh = true;
          break;
        }
      }
    }
    if (covers) {
      return EvalCachedJoinCeAndLpBound(*cache, subset_bits, want_ce, want_lp);
    }
    if (can_refresh &&
        PrimeJoinCeCache(*cache, memo, refresh_rels, refresh_conjs, context,
                         refresh_want_lp)) {
      return EvalCachedJoinCeAndLpBound(*cache, subset_bits, want_ce, want_lp);
    }
  }
  JoinCeCache local;
  local.memo_revision = memo.Revision();
  local.rels = mg_rels;
  local.want_lp = want_lp;
  if (want_ce) {
    local.ce_snap = plan_detail::BuildJoinCeSnapshot(
        memo, mg_rels, lp_preds, context, nullptr,
        cache != nullptr ? cache->sample_cache : nullptr);
  }
  if (want_lp) {
    if (auto ls = BuildLpBoundSnapshot(memo, mg_rels, lp_preds, context)) {
      plan_detail::TightenLpBoundSnapshotWithRangeConditionalLp(memo, mg_rels,
                                                                context, &*ls);
      local.lp_snap = std::make_shared<LpBoundSnapshot>(std::move(*ls));
    }
  }
  local.primed = true;
  if (cache == nullptr) {
    return EvalCachedJoinCeAndLpBound(local, subset_bits, want_ce, want_lp);
  }
  size_t shared_budget = 0;
  {
    std::lock_guard<std::mutex> lk(cache->mu);
    if (cache->ibjs_probes_reserved < plan_detail::kMaxIbjsQueryProbes) {
      shared_budget = std::min(
          plan_detail::kMaxIbjsKeysPerJoin,
          plan_detail::kMaxIbjsQueryProbes - cache->ibjs_probes_reserved);
      cache->ibjs_probes_reserved += shared_budget;
    }
    local.ibjs_probes_reserved =
        plan_detail::kMaxIbjsQueryProbes - shared_budget;
  }
  const JoinCeOutcome out =
      EvalCachedJoinCeAndLpBound(local, subset_bits, want_ce, want_lp);
  {
    std::lock_guard<std::mutex> lk(cache->mu);
    cache->ibjs_probes_reserved -= (shared_budget - local.ibjs_probes_used);
    cache->ibjs_probes_used += local.ibjs_probes_used;
  }
  return out;
}

}  // namespace tinylamb
