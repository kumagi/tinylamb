/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_SUBQUERY_RUNTIME_HPP
#define TINYLAMB_EXECUTOR_DETAIL_SUBQUERY_RUNTIME_HPP

#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/platform/hash.hpp"
#include "common/platform/process.hpp"
#include "common/runtime_filter.hpp"
#include "common/status_or.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/relation.hpp"
#include "executor/query_memory.hpp"
#include "expression/binary_expression.hpp"
#include "expression/query_expression.hpp"
#include "query/statement.hpp"
#include "type/column_name.hpp"
#include "type/value.hpp"

namespace tinylamb {
class RuntimeFilterGroup;
class TransactionContext;
class Table;
class TableStatistics;
}  // namespace tinylamb

namespace tinylamb::relational_detail {

struct ColumnLookupCache {
  struct Result {
    int strict{-2}, fallback{-2};
  };
  std::unordered_map<std::uint64_t, std::unordered_map<ColumnName, Result>>
      schemas;
};

inline thread_local ColumnLookupCache* active_lookup_cache = nullptr;

struct Scope {
  const Row* row{nullptr};
  const Schema* schema{nullptr};
  const Scope* outer{nullptr};
  const std::vector<std::string>* using_columns{nullptr};
  // Aggregate values of the enclosing grouped query (AggregateResultMap).
  const std::unordered_map<const class AggregateExpression*, Value>* aggregates{
      nullptr};
  // True for a grouped-emission OUTPUT scope: prevents whole-row alias
  // fallback.
  bool no_row_alias{false};
  ColumnLookupCache* lookup_cache{nullptr};
};

using CteMap = std::unordered_map<std::string, RelationPtr>;

struct TransparentStringHash {
  using is_transparent = void;
  [[nodiscard]] size_t operator()(std::string_view sv) const noexcept {
    return std::hash<std::string_view>{}(sv);
  }
};

struct TransparentStringEqual {
  using is_transparent = void;
  [[nodiscard]] bool operator()(std::string_view lhs,
                                std::string_view rhs) const noexcept {
    return lhs == rhs;
  }
};

struct SharedBaseRelationCache {
  struct DensePkEntry {
    uint32_t nb{std::numeric_limits<uint32_t>::max()}, rin{0}, subgid{0};
  };
  struct CachedPkDict {
    std::shared_ptr<const void> store_owner;
    bool has_dense{false};
    int64_t min_k{0}, max_k{0};
    uint64_t span{0};
    uint32_t subgid_count{0};
    std::vector<DensePkEntry> remapped_dense;
    std::vector<uint32_t> subgid;
    std::vector<std::pair<uint32_t, uint32_t>> subgid_rep_loc;
  };
  struct CachedSplitRightDict {
    uint32_t subgid_count{0};
    std::vector<uint32_t> subgid, rep_idx;
  };
  using SplitRightDictPtr = std::shared_ptr<const CachedSplitRightDict>;
  using DensePkPtr = std::shared_ptr<const std::vector<DensePkEntry>>;
  using PkDictPtr = std::shared_ptr<const CachedPkDict>;

  SharedBaseRelationCache();
  ~SharedBaseRelationCache();
  SharedBaseRelationCache(const SharedBaseRelationCache&) = delete;
  SharedBaseRelationCache& operator=(const SharedBaseRelationCache&) = delete;
  SharedBaseRelationCache(SharedBaseRelationCache&&) = delete;
  SharedBaseRelationCache& operator=(SharedBaseRelationCache&&) = delete;

  bool AcquireSplitRightDictSlot(const std::string& key,
                                 SplitRightDictPtr* out_hit);
  void PublishSplitRightDict(const std::string& key, SplitRightDictPtr dict);
  void AbandonSplitRightDict(const std::string& key);
  bool AcquireBaseSlot(const std::string& key, RelationPtr* out_hit);
  void PublishBase(const std::string& key, RelationPtr rel);
  void AbandonBase(const std::string& key);
  bool AcquirePkDenseSlot(const std::string& key, DensePkPtr* out_hit);
  void PublishPkDense(const std::string& key, DensePkPtr dense);
  void AbandonPkDense(const std::string& key);
  bool AcquirePkDictSlot(const std::string& key, PkDictPtr* out_hit);
  void PublishPkDict(const std::string& key, PkDictPtr dict);
  void AbandonPkDict(const std::string& key);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

struct CorrelatedIndex {
  Schema schema;
  RelationPtr source_cte;
  std::unordered_multimap<std::string, Row> rows;
  std::vector<slot_t> local_columns;
  std::vector<ColumnName> outer_columns, cache_outer_columns;
  std::unordered_map<std::string, RelationPtr> cached_results;
  std::unordered_map<std::string, bool> cached_exists_results;
  QueryMemoryCharge build_charge, cache_charge;
  size_t cached_results_bytes{0};
  static constexpr size_t kMaxCachedResultsEntries = 8192;
  static constexpr size_t kMaxTrackedParamKeys = 16384;
  static size_t MaxCachedResultsBytes() noexcept;
  bool TryCacheResult(const std::string& key, RelationPtr rel);
  bool TryCacheExistsResult(const std::string& key, bool matched);

  std::unordered_set<std::string> parameter_keys_seen;
  std::unordered_set<int64_t> parameter_int_keys_seen;
  bool null_parameter_seen{false}, preaggregated{false};
  bool has_preagg_int_scalars{false}, has_preagg_str_scalars{false};
  bool preagg_two_int_key{false}, preagg_empty_has_row{false};
  FlatIntKeyMap<Value> preagg_int_scalars{};
  FlatIntKeyMap<uint8_t> preagg_seen_keys{};
  std::unordered_map<std::string, Value, TransparentStringHash,
                     TransparentStringEqual>
      preagg_str_scalars{};
  std::unordered_set<std::string, TransparentStringHash, TransparentStringEqual>
      preagg_seen_str_keys{};
  size_t preagg_distinct_keys{0};
  Value preagg_empty_scalar{};
  std::unordered_set<int64_t> exists_keys;
  bool exists_key_set{false};
  using IntRowVec = std::vector<std::pair<int64_t, Row>>;
  IntRowVec int_rows;
  std::shared_ptr<const IntRowVec> shared_int_rows;
  [[nodiscard]] const IntRowVec& ExistRows() const {
    return shared_int_rows != nullptr ? *shared_int_rows : int_rows;
  }
  std::vector<Expression> exists_residual_predicates;
  bool exists_residual_fast_path{false};
  const void* outer_filter_relation{nullptr};
  uint64_t outer_filter_serial{0};
  const Schema* cached_outer_schema{nullptr};
  std::array<slot_t, 2> cached_outer_slots{};
  bool cached_outer_slots_valid{false};

  // Lean proof: lean/TinylambOpt/ResearchProofs/QuantifiedRangeSummary.lean
  struct QuantifiedRangeSummaryEntry {
    bool has_non_null{false}, has_null{false};
    int64_t min_val{0}, max_val{0};
  };
  bool has_quantified_int_summaries{false};
  ValueType quantified_value_type{ValueType::kInt64};
  FlatIntKeyMap<QuantifiedRangeSummaryEntry> quantified_int_summaries;

  // Lean proof: lean/TinylambOpt/ResearchProofs/DemandScalar.lean
  struct DemandScalarHit {
    Value value;
    bool many{false};
  };
  bool has_demand_int_scalars{false};
  FlatIntKeyMap<DemandScalarHit> demand_int_scalars;

  // Lean proof: lean/TinylambOpt/ResearchProofs/IntervalCountSweep.lean
  struct IntervalCheckpoint {
    int64_t coord{0}, count{0};
  };
  bool has_interval_count_sweep{false};
  ValueType interval_point_type{ValueType::kInt64};
  ColumnName interval_outer_col;
  std::vector<IntervalCheckpoint> interval_checkpoints;
};

inline std::string TableKeyFilterKey(const SelectSource& source) {
  return source.alias.empty() ? source.table : source.alias;
}

struct TableKeyFilter {
  std::shared_ptr<const RuntimeFilterGroup> filter;
  ValueType type{ValueType::kInt64};
  size_t key_count{0};
  slot_t column{0};
  const SelectStatement* owner{nullptr};
  uint64_t owner_runtime_id{0};
  void SetOwner(const SelectStatement& statement) {
    owner = &statement;
    owner_runtime_id = statement.RuntimeId();
  }
  [[nodiscard]] bool OwnedBy(const SelectStatement& statement) const {
    return owner == &statement && owner_runtime_id == statement.RuntimeId();
  }
  bool exact_in{false};
  const ExpressionBase* source_expr{nullptr};

  [[nodiscard]] bool empty() const {
    return filter == nullptr || filter->empty();
  }
};

struct BaseRelationArena {
  size_t stride{0};
  std::vector<ValueType> slot_types;
  std::vector<int64_t> cells;
  std::vector<std::vector<uint64_t>> null_bits;
  struct VarcharRun {
    std::vector<uint8_t> bytes;
    std::vector<size_t> ends;

    void AppendEnd(size_t prefix_bytes, size_t relative_end) {
      ends.push_back(prefix_bytes + relative_end);
    }
  };
  std::vector<VarcharRun> varchars;
  size_t rows{0};
  bool published_rowsless{false}, rows_boxed{false};

 private:
  std::vector<size_t> varchar_ordinal_cache;
  [[nodiscard]] size_t VarcharOrdinalSlow(size_t column) const;

 public:
  void PrepareVarcharOrdinals();
  [[nodiscard]] bool IsNull(size_t row, size_t column) const {
    return ((null_bits[column][row >> 6] >> (row & 63)) & 1U) != 0U;
  }
  [[nodiscard]] size_t VarcharOrdinal(size_t column) const {
    return (varchar_ordinal_cache.size() == slot_types.size() &&
            column < varchar_ordinal_cache.size())
               ? varchar_ordinal_cache[column]
               : VarcharOrdinalSlow(column);
  }
  [[nodiscard]] std::string_view Varchar(size_t row, size_t column) const {
    const VarcharRun& run = varchars[VarcharOrdinal(column)];
    const size_t begin = row == 0 ? 0 : run.ends[row - 1];
    return run.ends[row] == begin
               ? std::string_view{}
               : std::string_view{
                     reinterpret_cast<const char*>(run.bytes.data()) + begin,
                     run.ends[row] - begin};
  }
  void AppendRun(const int64_t* run_cells, const uint8_t* run_nulls,
                 size_t run_rows);
  void AppendTyped(const BaseRelationArena& run);
};

struct ExecutionRuntime {
  std::unordered_map<std::string, RelationPtr> base_relations;
  std::unordered_map<std::string, std::shared_ptr<BaseRelationArena>>
      base_relation_arenas;
  std::unordered_set<std::string> reusable_base_relations;
  std::unordered_map<std::string, std::vector<slot_t>> reusable_projections;
  std::unordered_map<std::string, TableKeyFilter> table_key_filters;
  const SelectStatement* root_statement{nullptr};
  ColumnLookupCache lookup_cache;
  std::unordered_map<const SelectStatement*, std::unique_ptr<CorrelatedIndex>>
      correlated_indexes;
  struct SharedExistsBuild {
    Schema schema;
    std::shared_ptr<const std::vector<std::pair<int64_t, Row>>> rows;
    const void* outer_filter_relation{nullptr};
    uint64_t outer_filter_serial{0};
  };
  static constexpr size_t kMaxSharedExistsBuilds = 32;
  static constexpr size_t kMaxSharedExistsRetainedRows = 4'000'000;
  std::unordered_map<std::string, SharedExistsBuild> shared_exists_builds;
  size_t shared_exists_retained_rows{0}, shared_exists_build_reuses{0};
  std::unordered_set<const SelectStatement*> unindexable_queries;
  std::unordered_map<const SelectStatement*, RelationPtr> uncorrelated_results;
  std::unordered_map<std::string, RelationPtr>
      uncorrelated_results_by_fingerprint;
  struct CteSubqueryResult {
    CteMap bindings;
    RelationPtr result;
  };
  std::unordered_map<std::string, CteSubqueryResult> cte_subquery_results;
  struct UncorrelatedMembership {
    std::unordered_set<Value> values;
    bool contains_null{false};
    const Relation* source_relation{nullptr};
    bool uniform_domain{true}, has_domain{false};
    Value domain_sample;
    bool struct_built{false}, struct_hash_eligible{false};
    std::unordered_set<std::string> struct_exact_keys;
    std::vector<Value> struct_exact_rows, struct_null_rows;
    std::unordered_map<std::string, bool> struct_null_probe_cache;
  };
  std::unordered_map<const void*, UncorrelatedMembership>
      uncorrelated_membership_by_node;
  struct DirectIntMembershipEntry {
    uint64_t runtime_id{0};
    std::shared_ptr<void> values;
    bool contains_null{false}, has_domain{false};
    ValueType domain_type{ValueType::kNull};
    bool domain_unsigned{false};
  };
  std::unordered_map<const SelectStatement*, DirectIntMembershipEntry>
      direct_int_membership_by_stmt;
  std::unordered_map<const void*, Value> uncorrelated_scalar_by_node;
  static constexpr size_t kMaxCorrelatedApplyEntries = 4096;
  std::unordered_map<std::string, RelationPtr> correlated_apply_results;
  size_t correlated_apply_bytes{0};
  QueryMemoryCharge correlated_apply_charge;
  std::unordered_set<const SelectStatement*> noncacheable_queries;
  std::unordered_map<const SelectStatement*, std::pair<uint64_t, bool>>
      volatile_memo;
  std::vector<std::shared_ptr<const SelectStatement>> retained_statements;
  std::unordered_map<const SelectStatement*, std::string> cache_fingerprints;
  std::unordered_map<const SelectStatement*, std::pair<uint64_t, std::string>>
      fingerprint_memo, uncorrelated_key_memo;
  size_t correlated_index_builds{0}, prebuilt_exists_index_builds{0};
  size_t prebuilt_exists_index_rows{0}, prebuilt_exists_keys{0};
  size_t correlated_index_probes{0}, correlated_result_cache_hits{0};
  size_t uncorrelated_cache_hits{0}, uncorrelated_hash_builds{0};
  size_t uncorrelated_hash_probes{0}, exists_short_circuit_queries{0};
  double scan_ms{0}, filter_ms{0}, join_ms{0}, project_ms{0}, sort_ms{0};
  double execute_ms{0}, boundary_ms{0}, build_input_ms{0}, window_ms{0};
  double window_layout_ms{0}, deferred_materialize_ms{0};
  size_t window_input_rows{0}, rank_bounds{0}, topn_finish_uses{0};
  size_t topn_finish_capacity{0}, topn_finish_input_rows{0};
  size_t base_scan_cache_hits{0}, aggregate_input_rows{0};
  size_t aggregate_groups{0}, aggregate_updates{0};
  double aggregate_ms{0}, planning_ms{0}, join_estimate_ms{0};
  size_t partitioned_aggregate_merges{0}, partitioned_numeric_aggregations{0};
  size_t dictionary_aggregations{0}, dictionary_summary_aggregations{0};
  size_t dictionary_aggregate_rows{0}, partitioned_dictionary_aggregations{0};
  size_t typed_parallel_aggregations{0}, grouped_join_fusions{0};
  size_t pushed_group_rows{0}, pushed_group_joins{0};
  size_t transfer_seed_rows{0}, transfer_scan_tested{0};
  size_t transfer_scan_rejected{0}, streamed_grouped_joins{0};
  size_t selective_index_scans{0}, selective_index_rows{0};
  size_t search_index_scans{0}, search_index_candidates{0};
  size_t search_index_fallbacks{0}, search_index_postings{0};
  double search_index_posting_ms{0}, search_index_fetch_ms{0};
  size_t scan_rows{0}, scan_output_rows{0};
  size_t scan_values_decoded{0}, scan_values_available{0}, relation_spills{0};
  struct ScopedExtraTableRf {
    std::string table_name, source_alias, column_name;
    std::shared_ptr<const RuntimeFilterGroup> group;
  };
  std::vector<ScopedExtraTableRf> scoped_extra_table_rfs;
  std::vector<std::shared_ptr<const void>> retained_scan_stores;
  size_t inner_hash_build_rows{0}, inner_hash_index_estimate_bytes{0};
  size_t inner_hash_left_builds{0}, inner_hash_spilled_probe_rows{0};
  size_t key_filter_scans{0}, key_filter_keys{0};
  size_t key_filter_rejected{0}, key_filter_null_rejected{0};
  size_t key_filter_minmax{0}, key_filter_bloom{0}, key_filter_bytes{0};
  bool empty_build_short_circuit{false};
  bool null_aware_anti_build_contains_null{false};
  const Relation* correlated_outer_relation{nullptr};
  uint64_t correlated_outer_serial{0}, correlated_outer_serials{0};
  size_t correlated_domain_filter_builds{0};
  struct GroupingRankLimit {
    std::string partition_name, order_name;
    size_t limit{0};
  };
  std::optional<GroupingRankLimit> grouping_rank_limit;
  std::shared_ptr<SharedBaseRelationCache> shared_base_cache;
};

double ElapsedMs(std::chrono::steady_clock::time_point begin);
void MaterializeArenaRange(const BaseRelationArena& arena, const Schema& schema,
                           size_t begin, size_t end, std::vector<Row>* rows);
void MaterializeCacheRowsIfNeeded(const std::string& cache_key,
                                  Relation* cached, ExecutionRuntime* runtime);
[[nodiscard]] Status MaterializeCacheRowsParallel(const std::string& cache_key,
                                                  Relation* cached,
                                                  ExecutionRuntime* runtime);
std::string UncorrelatedCacheKey(const SelectStatement& statement,
                                 const CteMap& ctes, bool exists_only);
StatusOr<std::string> CorrelatedApplyCacheKey(const SelectStatement& statement,
                                              const Scope* outer,
                                              const CteMap& ctes,
                                              bool exists_only);
bool StatementContainsVolatileFunction(const SelectStatement& statement);
bool StatementContainsVolatileFunctionCached(ExecutionRuntime* runtime,
                                             const SelectStatement& statement);
void CountStatementTables(const SelectStatement& statement,
                          std::unordered_map<std::string, size_t>* counts);
void EnsureReusableProjections(TransactionContext& context,
                               ExecutionRuntime* runtime);
const std::vector<slot_t>* ReusableProjection(TransactionContext& context,
                                              std::string_view table);
std::shared_ptr<SelectStatement> PushSharedGroupedCtePredicates(
    TransactionContext& context, const SelectStatement& consumer,
    const std::string& name);
std::shared_ptr<SelectStatement> PushGroupedCteJoinDomains(
    TransactionContext& context, const SelectStatement& consumer,
    const std::string& name, const CteMap& ctes);
std::shared_ptr<SelectStatement> GroupPresenceOnlyCte(
    const SelectStatement& consumer, const std::string& name,
    TransactionContext* context = nullptr);
std::shared_ptr<SelectStatement> PushSingleUseCtePredicates(
    TransactionContext& context, const SelectStatement& consumer,
    const std::string& name);
bool HasSelectiveIndexRange(TransactionContext& context,
                            const ::tinylamb::Table& table,
                            const ::tinylamb::TableStatistics& statistics,
                            const Schema& filter_schema,
                            const std::vector<slot_t>* projection,
                            const std::vector<Expression>& predicates);

class ScopedCorrelatedOuter {
 public:
  ScopedCorrelatedOuter(TransactionContext& context, const Relation& relation);
  ~ScopedCorrelatedOuter();
  ScopedCorrelatedOuter(const ScopedCorrelatedOuter&) = delete;
  ScopedCorrelatedOuter& operator=(const ScopedCorrelatedOuter&) = delete;
  ScopedCorrelatedOuter(ScopedCorrelatedOuter&&) = delete;
  ScopedCorrelatedOuter& operator=(ScopedCorrelatedOuter&&) = delete;

 private:
  TransactionContext* context_;
  const Relation* saved_relation_{nullptr};
  uint64_t saved_serial_{0};
};

std::optional<ScanRuntimeFilter> CorrelationDomainFilter(
    const Schema& source_schema, slot_t local_column,
    const ColumnName& outer_column, const std::vector<slot_t>& projection,
    const ExecutionRuntime& runtime);

struct GroupedOutputSink;
StatusOr<Relation> ExecuteQuery(TransactionContext& context,
                                const SelectStatement& statement,
                                const Scope* outer,
                                const CteMap& inherited_ctes,
                                GroupedOutputSink* output_sink = nullptr,
                                bool columnar_output = false);
StatusOr<Relation> ExecuteRecursiveCte(
    TransactionContext& context, const std::string& name,
    const SelectStatement& body, const Scope* outer,
    const CteMap& inherited_ctes,
    const RecursiveDepthSpec* depth_spec = nullptr);
void CollectStatementTableRefs(const SelectStatement& statement,
                               const std::unordered_set<std::string>& shadowed,
                               std::unordered_set<std::string>* names);
void CollectCteBodyOuterRefs(const SelectStatement& statement,
                             const std::string& entry_name,
                             std::unordered_set<std::string>* names);
Status CteCycleStatus(std::vector<std::string> names);
Status ValidateCteDependencies(const SelectStatement& statement);
std::shared_ptr<SelectStatement> OptimizeDerivedBoundaries(
    const SelectStatement& statement, const CteMap& inherited_ctes,
    TransactionContext* context = nullptr);
StatusOr<Relation> FinishQuery(TransactionContext& context,
                               const SelectStatement& statement, Relation input,
                               const Scope* outer, const CteMap& ctes,
                               bool apply_where = true,
                               size_t hidden_columns = 0);
std::shared_ptr<SelectStatement> ResolveGroupingAliases(
    const SelectStatement& statement, const Schema& input_schema);
Value ProjectSubqueryRow(const Row& row, bool as_struct,
                         const Schema* schema = nullptr);

struct QuantifiedProbeSpec {
  BinaryOperation op{BinaryOperation::kLessThan};
  QuantifierMode mode{QuantifierMode::kAny};
  Value test_value;
};

std::optional<Relation> ExecuteCorrelatedSingleSource(
    TransactionContext& context, const SelectStatement& statement,
    const Scope& outer, const CteMap& ctes, bool exists_only = false,
    std::optional<bool>* exists_answer = nullptr,
    std::optional<Value>* scalar_answer = nullptr,
    Status* scalar_error = nullptr,
    const QuantifiedProbeSpec* quantified_probe = nullptr,
    std::optional<Value>* quantified_answer = nullptr);
const Relation* ExecuteCachedUncorrelated(TransactionContext& context,
                                          const SelectStatement& statement,
                                          const CteMap& inherited_ctes,
                                          bool exists_only = false);
bool ExpressionUsesOnlyScopes(TransactionContext& context,
                              const Expression& expression,
                              const std::vector<Relation>& sources,
                              const CteMap& ctes);
bool StatementUsesOnlyScopes(TransactionContext& context,
                             const SelectStatement& statement,
                             const std::vector<Relation>& outer_sources,
                             const CteMap& ctes);
bool ContainsOnlyUncorrelatedQueries(TransactionContext& context,
                                     const Expression& expression,
                                     const CteMap& ctes);
bool ExpressionsAreLocal(TransactionContext& context,
                         const SelectStatement& statement,
                         const std::vector<Relation>& sources,
                         const CteMap& ctes);
bool CacheEntryIsCurrent(const SelectStatement& statement,
                         ExecutionRuntime& runtime);
void DropCacheEntry(ExecutionRuntime& runtime, const SelectStatement* key);

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_SUBQUERY_RUNTIME_HPP
