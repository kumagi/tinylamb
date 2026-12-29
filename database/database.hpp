/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_DATABASE_HPP
#define TINYLAMB_DATABASE_HPP

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <iosfwd>
#include <limits>
#include <list>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "database/catalog_reader.hpp"
#include "database/page_storage.hpp"
#include "database/transaction_context.hpp"
#include "index/hnsw_index.hpp"
#include "index/lsm_index.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "transaction/transaction.hpp"

namespace tinylamb {

class Function;
struct TlcsImportSource;

class Database final : public CatalogReader {
 public:
  static StatusOr<std::unique_ptr<Database>> Create(
      std::string_view dbname, size_t wal_sync_ms = 1,
      bool preallocate_new_wal = false);

  // Bookkeeping for exit-time cleanup of newly created database artifacts.
  static void RemoveCreatedDatabaseFiles();
  static void RemoveCreatedDatabaseFiles(
      const std::unordered_set<std::string>& preserve_bases);

  Database(const Database&) = delete;
  Database& operator=(const Database&) = delete;
  Database(Database&&) = delete;
  Database& operator=(Database&&) = delete;
  ~Database() override;

  TransactionContext BeginContext() { return {storage_->Begin(), this}; }
  TransactionContext BeginReadOnlyContext() {
    return {storage_->BeginReadOnly(), this};
  }
  void SetWalRereadThresholdBytesForTest(size_t bytes) {
    storage_->tm_->SetWalRereadThresholdBytesForTest(bytes);
  }
  void SetSynchronousCommit(bool enabled) {
    storage_->tm_->SetSynchronousCommit(enabled);
  }
  void SetCommitDrivenWalSync(bool enabled) {
    storage_->logger_->SetCommitDrivenSync(enabled);
  }
  [[nodiscard]] bool FixedSizeWal() const {
    return storage_->logger_->FixedSizeSegments();
  }
  Status WaitForCommitDurable(lsn_t target) {
    return storage_->tm_->WaitForWalDurable(target);
  }
  // Successful fdatasync frontier (BufferedLSN/CommittedLSN are not durability
  // proofs).
  [[nodiscard]] lsn_t DurableWalLSN() const {
    return storage_->logger_->DurableLSN();
  }
  void SetTransactionMetricsEnabled(bool enabled) {
    storage_->tm_->SetMetricsEnabled(enabled);
  }
  using DeadlockPolicy = TransactionManager::DeadlockPolicy;
  void SetDeadlockPolicy(DeadlockPolicy policy) {
    storage_->tm_->SetDeadlockPolicy(policy);
  }
  [[nodiscard]] DeadlockPolicy GetDeadlockPolicy() const {
    return storage_->tm_->GetDeadlockPolicy();
  }
  void SetWriteIntentWaitLimit(std::chrono::milliseconds limit) {
    storage_->tm_->SetWriteIntentWaitLimit(limit);
  }
  void SetMaxConcurrentIntentWaiters(size_t limit) {
    storage_->tm_->SetMaxConcurrentIntentWaiters(limit);
  }
  [[nodiscard]] TransactionRuntimeStats TransactionStats() const {
    return storage_->tm_->RuntimeStats();
  }
  [[nodiscard]] bool FailStopped() const {
    return storage_->tm_->FailStopped();
  }
  [[nodiscard]] uint64_t CacheHits() const noexcept;
  [[nodiscard]] uint64_t CacheMisses() const noexcept;
  [[nodiscard]] size_t PinnedPageCount() const noexcept;

  StatusOr<Table> CreateTable(TransactionContext& ctx, const Schema& schema);
  Status DropTable(TransactionContext& ctx, std::string_view schema_name);

  static constexpr std::string_view kMaterializedViewKeyPrefix =
      "__matview\x1e";
  static constexpr std::string_view kMaterializedViewMetaKeyPrefix =
      "__matview_meta\x1e";
  static constexpr std::string_view kTableDataEpochKeyPrefix =
      "__tinylamb_depoch__:";
  static constexpr size_t kMaxMvBaseDeps = 64;
  struct MaterializedViewBaseDep {
    std::string table_name;  // lowercase canonical
    page_id_t first_pid{0};
    uint64_t data_epoch{0};
  };
  struct MaterializedViewMeta {
    page_id_t self_first_pid{0};
    uint64_t self_data_epoch{0};
    std::vector<MaterializedViewBaseDep> base_deps;
  };
  Status PutMaterializedViewDefinition(TransactionContext& ctx,
                                       std::string_view name,
                                       std::string_view query_text);
  StatusOr<std::string> GetMaterializedViewDefinition(TransactionContext& ctx,
                                                      std::string_view name);
  Status PutMaterializedViewMeta(TransactionContext& ctx, std::string_view name,
                                 const MaterializedViewMeta& meta);
  StatusOr<MaterializedViewMeta> GetMaterializedViewMeta(
      TransactionContext& ctx, std::string_view name);
  StatusOr<uint64_t> GetTableDataEpoch(TransactionContext& ctx,
                                       page_id_t first_pid);
  Status BumpTableDataEpochInTxn(TransactionContext& ctx, page_id_t first_pid);
  [[nodiscard]] bool IsMvWatchedTable(page_id_t first_pid) const;
  [[nodiscard]] bool HasAnyMaterializedViews() const noexcept {
    return has_mv_watches_.load(std::memory_order_acquire);
  }
  StatusOr<bool> IsMaterializedViewFresh(
      TransactionContext& ctx, std::string_view name,
      MaterializedViewMeta* meta_out = nullptr);
  Status DeleteMaterializedViewDefinition(TransactionContext& ctx,
                                          std::string_view name);
  StatusOr<std::vector<std::string>> ListMaterializedViewDefinitions(
      TransactionContext& ctx);

  static constexpr std::string_view kViewKeyPrefix = "__view\x1e";
  static constexpr std::string_view kViewIndexKey = "__view_index\x1e";
  static constexpr std::string_view kExtStatKeyPrefix = "__tinylamb_extstat__:";
  static constexpr std::string_view kForeignKeyPrefix = "__tinylamb_fk__:";
  static constexpr std::string_view kCheckConstraintPrefix =
      "__tinylamb_chk__:";
  Status PutViewDefinition(TransactionContext& ctx, std::string_view name,
                           std::string_view query_text,
                           bool replace_existing = false);
  StatusOr<std::string> GetViewDefinition(TransactionContext& ctx,
                                          std::string_view name);
  Status DeleteViewDefinition(TransactionContext& ctx, std::string_view name);
  StatusOr<std::vector<std::string>> ListViewDefinitions(
      TransactionContext& ctx);

  Status CreateIndex(TransactionContext& ctx, std::string_view schema_name,
                     const IndexSchema& idx);
  Status CreateVectorIndex(TransactionContext& ctx,
                           std::string_view schema_name, const IndexSchema& idx,
                           const HnswParams& params = {});
  Status DropIndex(TransactionContext& ctx, std::string_view index_name,
                   std::string_view table_name = {});

  Status RenameTable(TransactionContext& ctx, std::string_view from_name,
                     std::string_view to_name);
  Status RenameColumn(TransactionContext& ctx, std::string_view table_name,
                      std::string_view old_column, std::string_view new_column);
  Status AddColumn(TransactionContext& ctx, std::string_view table_name,
                   const Column& col, bool if_not_exists = false);

  Status SetTableForeignKeys(TransactionContext& ctx,
                             std::string_view table_name,
                             std::vector<TableForeignKey> fks);
  Status SetTableCheckConstraints(TransactionContext& ctx,
                                  std::string_view table_name,
                                  std::vector<TableCheckConstraint> checks);

  StatusOr<Function> GetOrAddFunction(TransactionContext& ctx,
                                      std::string_view function_name,
                                      int argument_count) override;

  [[maybe_unused]] void DebugDump(Transaction& txn, std::ostream& o);
  friend std::ostream& operator<<(std::ostream& o, const Database& db);

  StatusOr<TableStatistics> GetStatistics(
      TransactionContext& ctx, std::string_view schema_name) override;
  Status UpdateStatistics(TransactionContext& ctx, std::string_view schema_name,
                          const TableStatistics& ts);
  Status RefreshStatistics(TransactionContext& ctx,
                           std::string_view schema_name,
                           const AnalyzeOptions& options = {});

  Status CreateExtendedStatistics(TransactionContext& ctx,
                                  const ExtendedStatDefinition& def,
                                  bool if_not_exists = false);
  StatusOr<std::string> DropExtendedStatistics(TransactionContext& ctx,
                                               std::string_view stat_name,
                                               bool if_exists = false);
  StatusOr<std::vector<ExtendedStatDefinition>> ListExtendedStatisticsForTable(
      TransactionContext& ctx, std::string_view table_name);

  // Registers a SQL-layer compiler callback used by RefreshStatistics and
  // Auto-ANALYZE to compile persisted expression statistics definitions
  // without introducing a database -> expression include edge.
  using ExprStatCompilerFn =
      std::function<StatusOr<Expression>(const Schema&, std::string_view)>;
  void SetExprStatCompiler(ExprStatCompilerFn fn);
  [[nodiscard]] bool HasExprStatCompiler() const noexcept {
    return has_expr_stat_compiler_.load(std::memory_order_acquire);
  }

  // 3B statistics freshness tracking & coalesced Auto-ANALYZE.
  void RecordTableDmlCommitted(std::string_view table_name,
                               uint64_t mutated_rows, bool is_delete = false);
  void RecordTableDmlOnCommit(TransactionContext& ctx,
                              std::string_view table_name,
                              uint64_t mutated_rows, bool is_delete = false);
  [[nodiscard]] bool TableNeedsAutoAnalyze(std::string_view table_name) const;
  [[nodiscard]] PendingMutationCounts TablePendingMutationCounts(
      std::string_view table_name) const override;
  [[nodiscard]] uint64_t TablePendingMutations(
      std::string_view table_name) const override;
  // Per-table statistics epoch (backed by analyze_generation; incremented on
  // commit only, never on rollback). Case-insensitive on `canonical`.
  [[nodiscard]] uint64_t TableStatsEpoch(std::string_view canonical) const;
  // Last analyzed row count for `canonical` (0 if unanalyzed).
  [[nodiscard]] uint64_t TableAnalyzedRows(std::string_view canonical) const;
  // Per-table template CE feedback drift epoch (bumped when committed DML
  // crosses the drift threshold or TRUNCATE clears the table).
  [[nodiscard]] uint64_t TableCeFeedbackDriftEpoch(
      std::string_view canonical) const;
  [[nodiscard]] uint64_t CeFeedbackDriftEvents() const noexcept {
    return ce_feedback_drift_events_.load(std::memory_order_acquire);
  }
  void BumpTableCeFeedbackDriftEpoch(std::string_view canonical);
  // Committed per-table layout epoch from PageManager (never bumped by
  // rolled-back DML). Defaults to 1 when no persisted metadata exists yet.
  [[nodiscard]] uint64_t TableLayoutEpoch(page_id_t first_pid) const override;
  // Persisted TLSTMET9 analyzed_at_ms for `canonical` (0 if unanalyzed).
  [[nodiscard]] int64_t TablePersistedAnalyzedAtMs(
      std::string_view canonical) const;
  [[nodiscard]] std::string TableLastAutoAnalyzeError(
      std::string_view table_name) const;
  struct AutoAnalyzePolicy {
    size_t max_tables{1};
    int64_t max_defer_ms{3000};
    int64_t busy_timeout_ms{5000};
    int64_t idle_timeout_ms{30000};
    bool allow_while_busy{true};
  };

  void SetAutoAnalyzeEnabled(bool enabled) noexcept {
    auto_analyze_enabled_.store(enabled, std::memory_order_release);
  }
  [[nodiscard]] bool IsAutoAnalyzeEnabled() const noexcept {
    return auto_analyze_enabled_.load(std::memory_order_acquire);
  }
  Status RunAutoAnalyzeTable(std::string_view table_name);
  size_t RunPendingAutoAnalyze(size_t max_tables = 4);
  size_t MaybeTriggerAutoAnalyze(const AutoAnalyzePolicy& policy);
  size_t MaybeTriggerAutoAnalyzeIfIdle(size_t max_tables = 1);
  // Synchronous SELECT-boundary hook for severely stale referenced tables on a
  // strictly clean transaction context; preserves snapshot isolation by caching
  // freshly published stats only into `ctx` (clearing layout proofs on gen
  // mismatch).
  size_t MaybeTriggerAutoAnalyzeForTables(TransactionContext& ctx,
                                          std::span<const std::string> tables,
                                          size_t max_tables = 2);
  [[nodiscard]] bool HasPendingAutoAnalyze() const noexcept {
    return pending_auto_analyze_hint_.load(std::memory_order_relaxed) > 0;
  }

  // Database-scoped, bounded, LayoutGeneration-validated CE feedback sharing
  // and sidecar persistence (<db>.cefb, fail-closed per ADR-0011). Shared
  // catalog TableStatistics remain strictly immutable (docs/ir/74-lambir.md
  // §4.12). Pure data types keep database/ free of executor/detail/ edges.
  static constexpr size_t kMaxSharedCeFeedbackEntries = 4096;
  static constexpr size_t kMaxSharedCeFeedbackTablesPerEntry = 64;
  // Keep in sync with feedback::CeFeedbackCache::{kDmlDriftMinRows,
  // kDmlDriftDenominator} (database/ cannot include executor/detail/).
  static constexpr uint64_t kSharedCeDmlDriftMinRows = 64;
  static constexpr uint64_t kSharedCeDmlDriftDenominator = 10;
  struct SharedCeFeedbackTableMeta {
    std::string table;  // lowercase canonical
    page_id_t first_pid{0};
    uint64_t layout_epoch{1};
    uint64_t stats_epoch{0};
    int64_t analyzed_at_ms{0};
    uint64_t drift_epoch{0};
  };
  struct SharedCeFeedbackExactEntry {
    uint64_t plan_signature{0};
    uint64_t layout_generation{0};
    double observed_rows{0.0};
    double estimated_rows{0.0};
    uint64_t sample_count{0};
    std::vector<std::string> tables;
  };
  struct SharedCeFeedbackTemplateEntry {
    uint64_t plan_signature{0};
    uint64_t layout_generation{0};
    double log_ratio_ema{0.0};
    uint64_t sample_count{0};
    std::vector<std::string> tables;
  };
  struct SharedCeFeedbackSnapshot {
    bool has_schema_epoch{false};
    uint64_t schema_epoch{0};
    std::vector<SharedCeFeedbackTableMeta> table_metas;
    std::vector<SharedCeFeedbackExactEntry> exact_entries;
    std::vector<SharedCeFeedbackTemplateEntry> template_entries;
  };
  [[nodiscard]] SharedCeFeedbackSnapshot ExportSharedCeFeedback() const;
  void MergeSharedCeFeedback(const SharedCeFeedbackSnapshot& snap);
  void InvalidateSharedCeFeedbackTable(std::string_view canonical,
                                       bool exact_only = false);
  void InvalidateSharedCeFeedbackTables(std::span<const std::string> tables);
  void ClearSharedCeFeedback();
  Status PersistSharedCeFeedback();
  Status LoadSharedCeFeedback();

  StatusOr<bool> TableExists(TransactionContext& ctx,
                             std::string_view name) override;
  StatusOr<Table> GetTable(TransactionContext& ctx,
                           std::string_view schema_name) override;

  // Lightweight plan-cache validity probe (#1100).
  [[nodiscard]] bool IsCurrentIncarnation(
      std::string_view canonical_name,
      const std::shared_ptr<TableIncarnation>& state) const;

  std::vector<std::string> ListTables(TransactionContext& ctx);
  StatusOr<std::vector<std::string>> TryListTables(TransactionContext& ctx);

  // Terminal crash-emulation teardown; destroy and reopen via Create().
  void EmulateCrash();
  StatusOr<lsn_t> WriteCheckpoint(bool allow_auto_compaction = true);

  [[nodiscard]] OutOfLineStore* GetOutOfLineStore() noexcept;
  [[nodiscard]] const OutOfLineStore* GetOutOfLineStore() const noexcept;

  StatusOr<OutOfLineGcResult> CollectOutOfLineGarbage(
      size_t move_budget_bytes = OutOfLineStore::kDefaultGcMoveBudget,
      const std::unordered_set<uint64_t>& extra_pinned_segments = {});
  void SetBeforeOolGcTableScanHookForTest(std::function<void()> hook) {
    before_ool_gc_table_scan_hook_for_test_ = std::move(hook);
  }
  void SetBeforeCompactIndexCommitHookForTest(std::function<Status()> hook) {
    before_compact_index_commit_hook_for_test_ = std::move(hook);
  }
  void SetBeforeCreateIndexCatalogCommitHookForTest(
      std::function<void()> hook) {
    std::scoped_lock lock(test_hook_mu_);
    before_create_index_catalog_commit_hook_for_test_ = std::move(hook);
  }
  void SetBeforeDropTableDestroyHookForTest(std::function<void()> hook) {
    std::scoped_lock lock(test_hook_mu_);
    before_drop_table_destroy_hook_for_test_ = std::move(hook);
  }
  void SetBeforeAutoAnalyzePublishHookForTest(std::function<void()> hook) {
    std::scoped_lock lock(test_hook_mu_);
    before_auto_analyze_publish_hook_for_test_ = std::move(hook);
  }

  Status CompactTableToTlcs(TransactionContext& ctx,
                            std::string_view schema_name,
                            bool write_checkpoint = true,
                            bool refresh_statistics = true,
                            bool non_blocking_quiescence = false);

  using ImportRowReader = std::function<StatusOr<bool>(Row&)>;
  Status ImportOfflineTable(TransactionContext& ctx, std::string_view name,
                            const ImportRowReader& next);
  Status ImportOfflineTable(TransactionContext& ctx, std::string_view name,
                            const TlcsImportSource& source);
  Status CompactAllTablesToTlcs();
  bool AutoCompactTableForAnalyze(TransactionContext& ctx,
                                  std::string_view schema_name);
  void OnBulkInsertCommitted(std::string_view table_name) override;
  Status RewriteSameTxnStatsLayoutGen(TransactionContext& ctx,
                                      std::string_view canonical,
                                      page_id_t first_pid,
                                      uint64_t analyzed_gen,
                                      uint64_t* published_gen_out) override;

  Status TryDeleteAll();
  void DeleteAll();

  [[nodiscard]] uint64_t SchemaEpoch() const noexcept {
    return schema_epoch_.load(std::memory_order_acquire);
  }
  [[nodiscard]] uint64_t CatalogEpoch() const noexcept override {
    return SchemaEpoch();
  }
  [[nodiscard]] uint64_t LastCatalogCommitTimestamp() const noexcept override {
    return last_catalog_commit_ts_.load(std::memory_order_acquire);
  }
  [[nodiscard]] uint64_t StatsPublishEpoch() const noexcept override {
    return stats_publish_epoch_.load(std::memory_order_acquire);
  }
  [[nodiscard]] uint64_t LastStatsCommitTimestamp() const noexcept override {
    return last_stats_commit_ts_.load(std::memory_order_acquire);
  }
  [[nodiscard]] uint64_t DmlMutationEpoch() const noexcept override {
    return dml_mutation_epoch_.load(std::memory_order_acquire);
  }
  [[nodiscard]] bool TracksCatalogCommitTimestamp() const noexcept override {
    return true;
  }
  void RecordCatalogCommitTimestamp(uint64_t commit_ts) noexcept {
    uint64_t current = last_catalog_commit_ts_.load(std::memory_order_relaxed);
    while (current < commit_ts &&
           !last_catalog_commit_ts_.compare_exchange_weak(
               current, commit_ts, std::memory_order_release,
               std::memory_order_relaxed)) {
    }
  }
  void RecordStatsCommitTimestamp(uint64_t commit_ts) noexcept {
    uint64_t current = last_stats_commit_ts_.load(std::memory_order_relaxed);
    while (current < commit_ts &&
           !last_stats_commit_ts_.compare_exchange_weak(
               current, commit_ts, std::memory_order_release,
               std::memory_order_relaxed)) {
    }
  }
  uint64_t BumpSchemaEpoch() noexcept;
  uint64_t BumpStatsPublishEpoch() noexcept {
    return stats_publish_epoch_.fetch_add(1, std::memory_order_acq_rel) + 1;
  }
  void BumpCatalogEpoch() noexcept override { BumpSchemaEpoch(); }

 private:
  Status CheckRelationAbsent(TransactionContext& ctx, std::string_view name,
                             bool check_ctx_table, bool check_committed_table,
                             bool check_view, bool check_matview);
  void EraseMatchingIncarnation(
      std::string_view canonical,
      const std::shared_ptr<TableIncarnation>& incarnation);
  Status CheckNoForeignKeyReferencesImpl(
      Transaction& scan_txn, std::string_view action,
      std::string_view canonical, std::optional<std::string_view> column_filter,
      std::optional<txn_id_t> skip_dropped_by_txn);
  Status CheckNoForeignKeyReferences(
      TransactionContext& ctx, std::string_view action,
      std::string_view canonical,
      std::optional<std::string_view> column_filter = std::nullopt);
  Status CheckNoViewsReferencing(
      TransactionContext& ctx, std::string_view action,
      std::string_view canonical,
      std::optional<std::string_view> column_filter = std::nullopt);
  Status CheckPreBuildCatalogMatches(
      std::string_view canonical, const Table& tbl,
      uint64_t pre_build_incarnation, size_t added_indexes, size_t added_search,
      size_t added_vector, std::string_view retry_ctx,
      std::optional<std::string_view> dup_check_name = std::nullopt);
  StatusOr<bool> HasTableCaseInsensitive(Transaction& txn,
                                         std::string_view name,
                                         bool check_direct_read);
  static void UpdateCtxTableCache(TransactionContext& ctx,
                                  std::string_view canonical, Table tbl);
  void RecordTlcsProbed(page_id_t first_pid,
                        const std::shared_ptr<TableIncarnation>& incarnation);
  Status FinalizeIndexCatalogUpdate(
      TransactionContext& ctx, Table& tbl, const std::string& canonical,
      uint64_t before_schema_epoch, uint64_t pre_build_incarnation,
      const std::shared_ptr<TableIncarnation>& incarnation,
      size_t added_regular, size_t added_search, size_t added_vector,
      std::string_view retry_ctx,
      std::optional<std::string_view> dup_check_name,
      bool check_incarnation_live, bool* catalog_updated_out,
      const std::function<void()>& after_catalog_update);
  void PersistVectorArtifactsForTable(const std::string& name,
                                      const Table& tbl);
  enum class CompactStats { kRefresh, kInline, kCallerWillRefresh };
  Status CompactTableImpl(TransactionContext& ctx, std::string_view schema_name,
                          bool write_checkpoint, CompactStats stats,
                          bool non_blocking_quiescence,
                          const ImportRowReader& next,
                          const TlcsImportSource* chunks = nullptr);
  Status BindTableIncarnation(Table& table);
  friend class TransactionContext;

  [[nodiscard]] static StatusOr<uint64_t> TryNextDatabaseEpochBase();

  BPlusTree catalog_;
  BPlusTree statistics_;
  BPlusTree functions_;
  // Guards catalog read->insert sequences to prevent orphan page allocation.
  std::mutex catalog_mu_;

  mutable std::shared_mutex table_incarnations_mu_;
  struct StringViewNameHash {
    using is_transparent = void;
    [[nodiscard]] size_t operator()(std::string_view sv) const noexcept {
      return std::hash<std::string_view>{}(sv);
    }
  };
  mutable std::unordered_map<std::string, std::shared_ptr<TableIncarnation>,
                             StringViewNameHash, std::equal_to<>>
      table_incarnations_;
  struct PendingIncarnationRestore {
    std::optional<std::shared_ptr<TableIncarnation>> original;
    std::shared_ptr<TableIncarnation> latest;
  };
  std::unordered_map<txn_id_t,
                     std::unordered_map<std::string, PendingIncarnationRestore>>
      pending_incarnation_restores_;
  void BindPendingIncarnation(Transaction& txn, std::string_view name,
                              std::shared_ptr<TableIncarnation> incarnation);

  mutable std::shared_mutex tlcs_attach_mu_;
  std::unordered_set<page_id_t> tlcs_probed_pids_;

  mutable std::shared_mutex shared_table_cache_mu_;
  uint64_t shared_table_cache_epoch_{0};
  uint64_t shared_table_cache_commit_ts_{0};
  detail::BoundedLruCache<Table, detail::CaseInsensitiveHash,
                          detail::CaseInsensitiveEqual>
      shared_table_cache_{512};

  // Database-scoped byte-bounded LRU of deserialized TableStatistics (shares
  // immutable shared_ptr payloads across threads instead of duplicating
  // row_sample_/HllSketch per thread). Strict leaf lock.
  static constexpr size_t kMaxSharedStatsCacheEntries = 256;
  static constexpr size_t kMaxSharedStatsCacheBytes = size_t{32} << 20;
  static constexpr size_t kMaxSharedStatsTableVersions = 4096;
  struct SharedStatsCacheEntry {
    std::string key;
    std::string canonical;
    TableStatistics stats;
    size_t bytes{0};
    uint64_t commit_ts{0};
  };
  struct SharedStatsTableVersion {
    uint64_t version{0};
    uint64_t commit_ts{0};
  };
  void InvalidateSharedStatsCache(uint64_t commit_ts,
                                  std::span<const std::string> tables);
  mutable std::mutex shared_stats_cache_mu_;
  uint64_t shared_stats_cache_epoch_{0};
  uint64_t shared_stats_cache_commit_ts_{0};
  uint64_t shared_stats_cache_gen_{0};
  uint64_t shared_stats_cache_min_commit_ts_{0};
  uint64_t shared_stats_cache_max_commit_ts_{0};
  size_t shared_stats_cache_bytes_{0};
  std::list<SharedStatsCacheEntry> shared_stats_cache_lru_;
  std::unordered_map<std::string, std::list<SharedStatsCacheEntry>::iterator>
      shared_stats_cache_index_;
  std::unordered_map<std::string, SharedStatsTableVersion>
      shared_stats_table_versions_;

  StatusOr<std::string> ReadTableCatalogEntry(TransactionContext& ctx,
                                              std::string_view name);
  StatusOr<StatisticsMetaV9> ReadStatisticsMeta(TransactionContext& ctx,
                                                std::string_view canonical);
  Status MaybeAttachBackingTlcs(Table& table);
  Status ReconcileVersionMismatchedTlcsOnOpen();
  static void MarkCatalogMutated(TransactionContext& ctx);

  // Per-DB disjoint epoch base so new DBs never replay stale cached plans.
  std::atomic<uint64_t> schema_epoch_{0};
  std::atomic<uint64_t> last_catalog_commit_ts_{0};
  std::atomic<uint64_t> stats_publish_epoch_{0};
  std::atomic<uint64_t> last_stats_commit_ts_{0};
  std::atomic<bool> auto_tlcs_in_progress_{false};
  std::function<void()> before_ool_gc_table_scan_hook_for_test_;
  std::function<Status()> before_compact_index_commit_hook_for_test_;
  mutable std::mutex test_hook_mu_;
  std::function<void()> before_create_index_catalog_commit_hook_for_test_;
  std::function<void()> before_drop_table_destroy_hook_for_test_;
  std::function<void()> before_auto_analyze_publish_hook_for_test_;

  bool TryAutoCompactTable(TransactionContext& ctx,
                           std::string_view schema_name,
                           CompactStats stats = CompactStats::kInline);

  struct TableStatsFreshness {
    page_id_t first_pid{0};
    uint64_t analyzed_rows{0};
    uint64_t committed_mutations{0};
    uint64_t committed_deleted_mutations{0};
    uint64_t analyze_generation{0};
    uint64_t ce_feedback_drift_epoch{0};
    uint64_t ce_drift_base_mutations{0};
    uint64_t ce_drift_base_deleted{0};
    uint64_t layout_generation{0};
    int64_t persisted_analyzed_at_ms{0};
    // Monotonic (steady_clock) timestamp in ms; may be negative after reopen
    // when persisted wall-clock age exceeds current host uptime.
    int64_t last_analyzed_steady_ms{0};
    int64_t pending_since_steady_ms{0};
    int64_t next_retry_ms{0};
    uint64_t last_attempt_seq{0};
    uint64_t in_flight_token{0};
    uint64_t pending_publish_run_token{0};
    uint64_t pending_publish_captured_mods{0};
    uint64_t pending_publish_captured_del_mods{0};
    uint32_t consecutive_failures{0};
    uint32_t consecutive_timeouts{0};
    std::string last_failure_reason;
    bool has_last_analyzed{false};
    bool needs_auto_analyze{false};
    bool in_flight{false};
  };
  struct TableCeFreshnessSnapshot {
    uint64_t analyzed_rows{0};
    uint64_t committed_mutations{0};
    uint64_t committed_deleted_mutations{0};
    uint64_t stats_epoch{0};
    uint64_t drift_epoch{0};
    int64_t analyzed_at_ms{0};
  };
  [[nodiscard]] TableCeFreshnessSnapshot ReadTableCeFreshness(
      std::string_view canonical) const;

  void MarkTableStatsPublished(std::string_view canonical_name,
                               page_id_t first_pid, uint64_t layout_generation,
                               uint64_t rows,
                               uint64_t auto_analyze_run_token = 0,
                               int64_t analyzed_at_ms = 0);
  Status UpdateStatisticsInternal(TransactionContext& ctx,
                                  std::string_view schema_name,
                                  const TableStatistics& ts,
                                  uint64_t auto_analyze_run_token,
                                  bool bump_same_ms_analyzed_at = false);
  Status RunAutoAnalyzeTableWithPolicy(
      std::string_view table_name, const AutoAnalyzePolicy& policy,
      bool is_busy, std::optional<TableStatistics>* published_out = nullptr,
      page_id_t* published_pid_out = nullptr);
  std::vector<std::string> SelectAutoAnalyzeCandidates(
      const AutoAnalyzePolicy& policy, bool is_busy, int64_t now_ms);
  void MarkTableStatsMetaChanged(std::string_view canonical_name,
                                 bool mark_needs_auto_analyze);
  void FlushPendingStatsModificationCounts();

  Status DeleteExtendedStatisticsForTableLocked(TransactionContext& ctx,
                                                std::string_view canonical,
                                                bool* any_mutated = nullptr);
  Status RenameExtendedStatisticsTableLocked(TransactionContext& ctx,
                                             std::string_view old_canonical,
                                             std::string_view new_canonical);
  Status RenameExtendedStatisticsColumnLocked(TransactionContext& ctx,
                                              std::string_view canonical,
                                              std::string_view old_column,
                                              std::string_view new_column);

  Status LoadTableForeignKeys(Transaction& txn, Table* table) const;
  Status DeleteForeignKeysForDroppedTableLocked(TransactionContext& ctx,
                                                std::string_view canonical,
                                                bool* any_mutated = nullptr);
  Status RenameForeignKeysTableLocked(TransactionContext& ctx,
                                      std::string_view old_canonical,
                                      std::string_view new_canonical);
  Status RenameForeignKeysColumnLocked(TransactionContext& ctx,
                                       std::string_view canonical,
                                       std::string_view old_column,
                                       std::string_view new_column);

  Status LoadTableCheckConstraints(Transaction& txn, Table* table) const;
  Status DeleteCheckConstraintsForTableLocked(TransactionContext& ctx,
                                              std::string_view canonical,
                                              bool* any_mutated = nullptr);
  Status RenameCheckConstraintsTableLocked(TransactionContext& ctx,
                                           std::string_view old_canonical,
                                           std::string_view new_canonical);

  void AddMvWatchedTables(page_id_t self_first_pid,
                          const std::vector<MaterializedViewBaseDep>& deps);
  StatusOr<uint64_t> GetTableDataEpochLocked(TransactionContext& ctx,
                                             page_id_t first_pid);

  void CompileExtendedStatExprs(
      const Schema& schema, std::vector<ExtendedStatDefinition>* defs) const;
  [[nodiscard]] std::optional<uint64_t> TableUnanalyzedDeltaUpper(
      std::string_view canonical, uint64_t stats_layout_gen) const noexcept;

  mutable std::mutex expr_compiler_mu_;
  ExprStatCompilerFn expr_stat_compiler_;
  std::atomic<bool> has_expr_stat_compiler_{false};

  mutable std::mutex mv_watch_mu_;
  // Conservative superset of immutable first_pids for MVs and MV base tables;
  // never shrunk on uncommitted drop/rollback so DML/RENAME never skips bumps.
  std::unordered_set<page_id_t> mv_watched_pids_;
  std::atomic<bool> has_mv_watches_{false};

  mutable std::mutex temp_meta_mu_;
  // Keyed by "<scope>:<lower_stat_name>" for TEMP tables (never persisted).
  std::unordered_map<std::string, ExtendedStatDefinition> temp_ext_stats_;
  // Keyed by lower physical TEMP table name (never persisted).
  std::unordered_map<std::string, std::vector<TableForeignKey>>
      temp_foreign_keys_;
  std::unordered_map<std::string, std::vector<TableCheckConstraint>>
      temp_check_constraints_;

  mutable std::mutex stats_freshness_mu_;
  std::condition_variable stats_freshness_cv_;
  std::unordered_map<std::string, TableStatsFreshness> stats_freshness_;
  uint64_t next_auto_analyze_token_{0};
  uint64_t next_auto_analyze_attempt_seq_{0};
  std::atomic<uint64_t> pending_auto_analyze_hint_{0};
  std::atomic<uint64_t> dirty_tables_hint_{0};
  std::atomic<uint64_t> dml_mutation_epoch_{0};
  std::atomic<uint64_t> ce_feedback_drift_events_{0};
  std::atomic<int64_t> last_idle_check_steady_ms_{0};
  std::atomic<bool> auto_analyze_running_{false};
  std::atomic<bool> auto_analyze_enabled_{true};
  std::atomic<bool> shutting_down_{false};

  mutable std::mutex shared_ce_feedback_io_mu_;
  std::atomic<uint64_t> ce_feedback_tmp_seq_{0};
  mutable std::mutex shared_ce_feedback_mu_;
  uint64_t shared_ce_feedback_schema_epoch_{0};
  uint64_t shared_ce_feedback_gen_{0};
  bool shared_ce_feedback_dirty_{false};
  std::list<SharedCeFeedbackExactEntry> shared_ce_exact_lru_;
  std::unordered_map<uint64_t, std::list<SharedCeFeedbackExactEntry>::iterator>
      shared_ce_exact_index_;
  std::list<SharedCeFeedbackTemplateEntry> shared_ce_template_lru_;
  std::unordered_map<uint64_t,
                     std::list<SharedCeFeedbackTemplateEntry>::iterator>
      shared_ce_template_index_;
  struct SharedCeDmlDelta {
    uint64_t total{0};
    uint64_t deleted{0};
  };
  bool RecordSharedCeFeedbackDml(std::string_view canonical,
                                 uint64_t mutated_rows, uint64_t baseline_rows,
                                 bool is_delete,
                                 bool force_evict_templates = false);
  std::unordered_map<std::string, SharedCeFeedbackTableMeta>
      shared_ce_table_metas_;
  std::unordered_map<std::string, SharedCeDmlDelta> shared_ce_dml_deltas_;

  std::unique_ptr<PageStorage> storage_;

  Database(std::string_view dbname, std::unique_ptr<PageStorage> storage);
};

}  // namespace tinylamb

#endif  // TINYLAMB_DATABASE_HPP
