/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PLAN_HPP
#define TINYLAMB_PLAN_HPP

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "expression/expression.hpp"
#include "type/collation.hpp"

namespace tinylamb {
class Table;
class TransactionContext;
class TableStatistics;
class Index;
class ExecutorBase;
using Executor = std::shared_ptr<ExecutorBase>;

struct PlanExplainInfo {
  std::string rule_name{};
  std::string physical_operator{};
  std::string required_properties{};
  std::string provided_properties{};
  std::string applied_rules{};
  std::string fallback_reason{};
  std::optional<double> local_cost{};
  std::optional<double> cumulative_cost{};
  std::optional<double> estimated_rows{};
  std::optional<size_t> memo_groups{};
  std::optional<size_t> pruned_branches{};
  std::optional<size_t> consumed_steps{};
  std::optional<size_t> step_budget{};
  std::optional<size_t> query_complexity_score{};
  std::string truncation_reason{};
};

enum class PlanKind : uint8_t {
  kOther = 0,
  kFullScan,
  kIndexScan,
  kIndexOnlyScan,
  kBitmapScan,
  kMultiIndexCoveringScan,
  kVectorSearch,
  kMinMaxIndex,
  kValues,
  kDummyScan,
  kEmpty,
  kSelection,
  kProjection,
  kRelationRename,
  kLimit,
  kSort,
  kIncrementalSort,
  kTopN,
  kDistinct,
  kSortDistinct,
  kSkipScanDistinct,
  kAggregation,
  kWindow,
  kProduct,
  kMergeJoin,
  kBandJoin,
  kLateMaterializationJoin,
  kFreeJoin,
  kSetOperation,
  kSample,
  kUnnest,
  kApply,
  kRecursiveCte,
  kGroupBy,
  kDerivedInput,
};

class PlanBase {
 public:
  PlanBase() = default;
  // Stable across distinct imports of a shared CTE or transfer edge, and reused
  // as the canonical Plan node ID for EXPLAIN ANALYZE / RuntimeFacts
  // correlation (copied into LambOp::resource_id). No pointer into the
  // optimizer arena escapes through execution identities.
  [[nodiscard]] uint64_t ResourceId() const noexcept {
    auto id = resource_id_.load(std::memory_order_relaxed);
    if (!id) {
      static std::atomic<uint64_t> next{1};
      auto fresh = next.fetch_add(1, std::memory_order_relaxed);
      if (resource_id_.compare_exchange_strong(id, fresh,
                                               std::memory_order_relaxed))
        return fresh;
    }
    return id;
  }

 private:
  mutable std::atomic<uint64_t> resource_id_{};

 public:
  PlanBase(const PlanBase&) = delete;
  PlanBase& operator=(const PlanBase&) = delete;
  PlanBase(PlanBase&&) = delete;
  PlanBase& operator=(PlanBase&&) = delete;
  virtual ~PlanBase() = default;

  [[nodiscard]] virtual PlanKind NodeKind() const noexcept {
    return PlanKind::kOther;
  }

  // All built-in physical nodes enter the same High IR importer.
  Executor EmitExecutor(TransactionContext& txn) const;

  // True when this node or a descendant still holds a ParameterSlot.
  [[nodiscard]] virtual bool ContainsParameterSlots() const { return false; }

  // Collects ParameterSlots in SQL-text order (parent expressions first).
  virtual bool InstallParameterSlots(const std::vector<Value>& /*parameters*/,
                                     size_t* /*cursor*/,
                                     std::vector<Expression>* /*slots*/) {
    return true;
  }

  [[nodiscard]] virtual const Table* ScanSource() const = 0;
  [[nodiscard]] virtual const TableStatistics& GetStats() const = 0;
  [[nodiscard]] virtual const Schema& GetSchema() const = 0;
  [[nodiscard]] virtual size_t AccessRowCount() const = 0;
  [[nodiscard]] virtual size_t EmitRowCount() const = 0;
  [[nodiscard]] virtual bool IsOrderedBy(
      const std::vector<Expression>& /*expressions*/,
      const std::vector<bool>& /*ascending*/) const {
    return false;
  }
  [[nodiscard]] virtual bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& /*nulls_first*/) const {
    static_cast<void>(expressions);
    static_cast<void>(ascending);
    return false;
  }
  // Records an original ORDER BY proven equivalent to this plan's delivered
  // ordering (e.g. after Stage 1a order_by_normalize drops redundant keys).
  // Does not alter OrderIsMeasured() or DependsOnClusteredOrder().
  void SetProvenOrder(std::vector<Expression> expressions,
                      std::vector<bool> ascending,
                      std::vector<std::optional<bool>> nulls_first);
  void CopyProvenOrderFrom(const PlanBase& other);
  // True when IsOrderedBy(...) holds directly or the requested ordering is a
  // collation-matching prefix of the recorded proven ORDER BY.
  [[nodiscard]] bool SatisfiesOrder(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const;
  // Collation this plan's delivered ordering was produced under (kNone =
  // binary).
  [[nodiscard]] virtual Collation OrderCollation() const {
    return Collation::kNone;
  }
  // Per-key collation for multi-key orderings (defaults to OrderCollation()).
  [[nodiscard]] virtual Collation OrderCollationAt(size_t /*key_index*/) const {
    return OrderCollation();
  }
  // Number of leading keys in `expressions` that are pinned to a single
  // binary-equal non-CI constant (so they are ordered under any collation and
  // omitted from the prefix indexed by OrderCollationAt()).
  [[nodiscard]] virtual size_t PinnedOrderSkip(
      const std::vector<Expression>& /*expressions*/) const {
    return 0;
  }
  // True when ordering was measured from stored layout (clustered full scan),
  // so costing does not treat it as a free early stop.
  [[nodiscard]] virtual bool OrderIsMeasured() const { return false; }
  // Child plans for generic tree traversal (e.g., clustered-order dependency
  // propagation and structural EXPLAIN inspection).
  [[nodiscard]] virtual std::vector<const PlanBase*> PlanChildren() const {
    return {};
  }
  // True when this plan or a descendant relied on a revocable measured
  // clustered-order claim (folded LIMIT, order-consuming op on a clustered
  // scan) or a snapshot-level data proof.
  [[nodiscard]] virtual bool DependsOnClusteredOrder() const {
    if (OrderIsMeasured() || DependsOnSnapshotProof()) {
      return true;
    }
    for (const PlanBase* child : PlanChildren()) {
      if (child != nullptr && child->DependsOnClusteredOrder()) {
        return true;
      }
    }
    return false;
  }
  // True when output is already capped to `limit_count` after `limit_offset`.
  [[nodiscard]] virtual bool EnforcesLimit(size_t /*limit_count*/,
                                           size_t /*limit_offset*/) const {
    return false;
  }
  // True when all output rows are guaranteed distinct.
  [[nodiscard]] virtual bool EnforcesDistinct() const { return false; }

  void SetExplainInfo(PlanExplainInfo info) { explain_info_ = std::move(info); }
  [[nodiscard]] const PlanExplainInfo& ExplainInfo() const {
    return explain_info_;
  }
  void SetRawEstimatedRows(double rows) noexcept { raw_estimated_rows_ = rows; }
  [[nodiscard]] std::optional<double> RawEstimatedRows() const noexcept {
    return raw_estimated_rows_;
  }

  // True when optimization relied on a revocable snapshot-level data proof;
  // callers must not cache such plans across DML.
  void MarkDependsOnSnapshotProof() { depends_on_snapshot_proof_ = true; }
  [[nodiscard]] bool DependsOnSnapshotProof() const {
    return depends_on_snapshot_proof_;
  }
  // True when Cascades exploration stopped before exhausting the search space;
  // callers must not treat the plan as an optimality-certified cache entry.
  void MarkSearchIncomplete() { search_incomplete_ = true; }
  [[nodiscard]] bool SearchIncomplete() const { return search_incomplete_; }

  virtual void Dump(std::ostream& o, int indent) const = 0;
  virtual void Explain(std::ostream& o, int indent) const;
  [[nodiscard]] virtual std::string ToString() const = 0;
  friend std::ostream& operator<<(std::ostream& o, const PlanBase& p);

 protected:
  // T2406: route child recursion here to bound EXPLAIN/ToString stack depth.
  static constexpr int kMaxPlanDumpDepth = 512;
  static void DumpChild(
      std::ostream& o,
      const PlanBase&
          child,  // NOLINT(readability-convert-member-functions-to-static)
      int child_indent) {
    thread_local int active_depth = 0;
    if (active_depth >= kMaxPlanDumpDepth ||
        child_indent >= kMaxPlanDumpDepth) {
      o << Indent(static_cast<size_t>(child_indent))
        << "... (truncated at depth " << kMaxPlanDumpDepth << ")\n";
      return;
    }
    struct DepthGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
      int& depth;
      explicit DepthGuard(int& d) : depth(d) { ++depth; }
      ~DepthGuard() { --depth; }
    } guard(active_depth);
    child.Dump(o, child_indent);
  }

 private:
  struct ProvenOrder {
    std::vector<Expression> expressions{};
    std::vector<bool> ascending{};
    std::vector<std::optional<bool>> nulls_first{};
  };

  PlanExplainInfo explain_info_{};
  std::optional<double> raw_estimated_rows_{};
  std::unique_ptr<ProvenOrder> proven_order_{};
  bool depends_on_snapshot_proof_{false};
  bool search_incomplete_{false};
};

using Plan = std::shared_ptr<PlanBase>;

inline std::ostream& operator<<(std::ostream& o, const Plan& p) {
  if (p) {
    p->Dump(o, 0);
  } else {
    o << "(null plan)";
  }
  return o;
}

namespace plan_detail {
[[nodiscard]] inline size_t SatAdd(size_t a, size_t b) {
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  return a > kMax - b ? kMax : a + b;
}
[[nodiscard]] inline size_t SatMul(size_t a, size_t b) {
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  return (a == 0 || b == 0) ? 0 : (a > kMax / b ? kMax : a * b);
}
[[nodiscard]] inline size_t BudgetRowCapacity(size_t budget_bytes,
                                              size_t row_bytes) {
  return budget_bytes == 0
             ? std::numeric_limits<size_t>::max()
             : std::max<size_t>(1,
                                budget_bytes / std::max<size_t>(1, row_bytes));
}
[[nodiscard]] TableStatistics MakeSchemaStats(const Schema& schema,
                                              size_t rows);
[[nodiscard]] const ExpressionBase* UnwrapCollateKey(const Expression& expr);

template <typename Key>
bool OrderedKeyMatchesAt(const Key& key, const Expression& expr, bool asc,
                         std::optional<bool> req_nf) {
  if (key.ascending != asc || !key.expression || !expr ||
      UnwrapCollateKey(key.expression)->ToString() !=
          UnwrapCollateKey(expr)->ToString()) {
    return false;
  }
  return key.nulls_first.value_or(key.ascending) == req_nf.value_or(asc);
}

template <typename Key>
bool OrderedKeysMatch(const std::vector<Key>& keys,
                      const std::vector<Expression>& expressions,
                      const std::vector<bool>& ascending,
                      const std::vector<std::optional<bool>>& nulls_first) {
  if (expressions.size() > keys.size() ||
      ascending.size() != expressions.size()) {
    return false;
  }
  for (size_t i = 0; i < expressions.size(); ++i) {
    if (!OrderedKeyMatchesAt(
            keys[i], expressions[i], ascending[i],
            i < nulls_first.size() ? nulls_first[i] : std::nullopt)) {
      return false;
    }
  }
  return true;
}

template <typename Key>
std::string FormatOrderKeys(const std::vector<Key>& keys) {
  std::string out;
  for (size_t i = 0; i < keys.size(); ++i) {
    if (i > 0) {
      out += ", ";
    }
    out += keys[i].expression ? keys[i].expression->ToString()
                              : "<missing expression>";
    out += keys[i].ascending ? " ASC" : " DESC";
    if (const std::optional<bool>& nf = keys[i].nulls_first; nf.has_value()) {
      out += *nf ? " NULLS FIRST" : " NULLS LAST";
    }
  }
  return out;
}

template <typename Key>
Collation OrderedKeysCollation(const std::vector<Key>& keys) {
  Collation resolved = Collation::kNone;
  for (const Key& key : keys) {
    resolved = ResolveCollation(resolved, key.collation);
  }
  return resolved;
}
}  // namespace plan_detail
}  // namespace tinylamb
#endif  // TINYLAMB_PLAN_HPP
