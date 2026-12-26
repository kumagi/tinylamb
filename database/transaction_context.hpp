/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_TRANSACTION_CONTEXT_HPP
#define TINYLAMB_TRANSACTION_CONTEXT_HPP

#include <atomic>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/string_util.hpp"
#include "database/catalog_reader.hpp"
#include "transaction/transaction.hpp"

namespace tinylamb {

// Physical catalog prefix for session-scoped TEMP TABLEs (#38288).
inline constexpr std::string_view kTempTablePhysicalPrefix = "__tinylamb_temp_";

inline bool IsTempTablePhysicalName(std::string_view name) noexcept {
  return name.size() >= kTempTablePhysicalPrefix.size() &&
         IdentifierEquals(name.substr(0, kTempTablePhysicalPrefix.size()),
                          kTempTablePhysicalPrefix);
}

using TempTableRegistryMap = std::unordered_map<std::string, std::string>;

uint64_t TempTableSessionScope() noexcept;
void SetTempTableSessionScope(uint64_t session_id) noexcept;
uint64_t ActiveTempTableDatabaseId() noexcept;
void SetActiveTempTableDatabaseId(uint64_t db_instance_id) noexcept;

class ScopedActiveTempTableDb {
 public:
  explicit ScopedActiveTempTableDb(uint64_t db_instance_id) noexcept
      : previous_(ActiveTempTableDatabaseId()) {
    SetActiveTempTableDatabaseId(db_instance_id);
  }
  ~ScopedActiveTempTableDb() noexcept {
    SetActiveTempTableDatabaseId(previous_);
  }
  ScopedActiveTempTableDb(const ScopedActiveTempTableDb&) = delete;
  ScopedActiveTempTableDb& operator=(const ScopedActiveTempTableDb&) = delete;
  ScopedActiveTempTableDb(ScopedActiveTempTableDb&&) = delete;
  ScopedActiveTempTableDb& operator=(ScopedActiveTempTableDb&&) = delete;

 private:
  uint64_t previous_;
};

struct ZeroScopeRegistry;

std::shared_ptr<ZeroScopeRegistry> CaptureZeroScopeTempRegistry();
std::optional<std::string> ResolveZeroScopeTempTable(
    const ZeroScopeRegistry& registry, uint64_t db_instance_id,
    std::string_view logical_name);
void SetZeroScopeTempTable(const std::shared_ptr<ZeroScopeRegistry>& registry,
                           uint64_t db_instance_id,
                           std::string_view logical_name,
                           std::string_view physical_name);
bool EraseZeroScopeTempTable(const std::shared_ptr<ZeroScopeRegistry>& registry,
                             uint64_t db_instance_id,
                             std::string_view logical_name);

std::string MakeTempTablePhysicalName(uint64_t session_id,
                                      std::string_view logical_name);
bool ConsumeMintedTempTablePhysicalName(std::string_view physical_name);
TempTableRegistryMap& TempTableRegistry(uint64_t db_instance_id);
TempTableRegistryMap SnapshotSessionTempTables(uint64_t db_instance_id);
TempTableRegistryMap SnapshotSessionTempTables(uint64_t session_id,
                                               uint64_t db_instance_id);
std::optional<std::string> ResolveSessionTempTable(
    uint64_t db_instance_id, std::string_view logical_name);
std::optional<std::string> ResolveSessionTempTable(
    uint64_t session_id, uint64_t db_instance_id,
    std::string_view logical_name);
void SetSessionTempTable(uint64_t db_instance_id, std::string_view logical_name,
                         std::string_view physical_name);
void SetSessionTempTable(uint64_t session_id, uint64_t db_instance_id,
                         std::string_view logical_name,
                         std::string_view physical_name);
bool EraseSessionTempTable(uint64_t db_instance_id,
                           std::string_view logical_name);
bool EraseSessionTempTable(uint64_t session_id, uint64_t db_instance_id,
                           std::string_view logical_name);
bool HasAnySessionTempTables() noexcept;
std::vector<std::string> CollectAndClearSessionTempTables(
    uint64_t db_instance_id);
void ClearSessionTempTables();

class PageManager;
class CatalogReader;
class Table;
class TableStatistics;
namespace relational_detail {
struct ExecutionRuntime;
}
// Forward-declared so database/ keeps no include edge to expression/.
class EvaluationContext;

class TransactionContext {
 public:
  ~TransactionContext() {
    if (!txn_.IsFinished() && txn_.IsCatalogDirty() &&
        txn_.IsManagerAttached()) {
      const Status ignored = Abort();
      (void)ignored;
    }
  }
  TransactionContext(Transaction&& txn, CatalogReader* catalog)
      : txn_(std::move(txn)),
        catalog_(catalog),
        catalog_alive_(catalog != nullptr ? catalog->AliveToken()
                                          : std::weak_ptr<const uint8_t>{}),
        temp_session_scope_(TempTableSessionScope()),
        zero_scope_registry_(temp_session_scope_ == 0
                                 ? CaptureZeroScopeTempRegistry()
                                 : nullptr) {}
  TransactionContext(const TransactionContext&) = delete;
  TransactionContext& operator=(const TransactionContext&) = delete;
  TransactionContext(TransactionContext&& o) noexcept
      : txn_(std::move(o.txn_)),
        catalog_(std::exchange(o.catalog_, nullptr)),
        tables_(std::move(o.tables_)),
        stats_(std::move(o.stats_)),
        catalog_alive_(std::move(o.catalog_alive_)),
        temp_session_scope_(std::exchange(o.temp_session_scope_, 0)),
        zero_scope_registry_(std::move(o.zero_scope_registry_)),
        evaluation_context_(std::exchange(o.evaluation_context_, nullptr)),
        execution_runtime_(std::exchange(o.execution_runtime_, nullptr)),
        bulk_insert_tables_(std::move(o.bulk_insert_tables_)),
        pending_stats_rewrites_(std::move(o.pending_stats_rewrites_)) {
    o.catalog_alive_.reset();
    o.tables_.clear();
    o.stats_.clear();
    o.bulk_insert_tables_.clear();
    o.pending_stats_rewrites_.clear();
  }
  TransactionContext& operator=(TransactionContext&& o) noexcept {
    if (this == &o) {
      return *this;
    }
    if (!txn_.IsFinished() && txn_.IsCatalogDirty()) {
      const Status ignored = Abort();
      (void)ignored;
    }
    txn_ = std::move(o.txn_);
    catalog_ = std::exchange(o.catalog_, nullptr);
    catalog_alive_ = std::move(o.catalog_alive_);
    temp_session_scope_ = std::exchange(o.temp_session_scope_, 0);
    zero_scope_registry_ = std::move(o.zero_scope_registry_);
    o.catalog_alive_.reset();
    tables_.clear();
    stats_.clear();
    o.tables_.clear();
    o.stats_.clear();
    evaluation_context_ = std::exchange(o.evaluation_context_, nullptr);
    execution_runtime_ = std::exchange(o.execution_runtime_, nullptr);
    bulk_insert_tables_ = std::move(o.bulk_insert_tables_);
    o.bulk_insert_tables_.clear();
    pending_stats_rewrites_ = std::move(o.pending_stats_rewrites_);
    o.pending_stats_rewrites_.clear();
    return *this;
  }
  CatalogReader* GetCatalog() const { return catalog_; }
  // Committed layout epoch for `table` when backed by a CatalogReader that
  // tracks it (never bumped by rolled-back DML), falling back to the volatile
  // Table::LayoutGeneration() for catalog-less or synthetic tables.
  [[nodiscard]] uint64_t TableLayoutEpoch(const Table& table) const {
    if (catalog_ != nullptr && table.FirstPageId() != 0) {
      if (const uint64_t epoch =
              catalog_->TableLayoutEpoch(table.FirstPageId());
          epoch != 0) {
        return epoch;
      }
    }
    return table.LayoutGeneration();
  }
  std::mutex& CacheMutex() const { return cache_mutex_; }
  void EraseCachedRelation(std::string_view name);
  StatusOr<bool> TableExists(std::string_view name);
  StatusOr<std::shared_ptr<Table>> GetTable(std::string_view table_name);
  StatusOr<std::shared_ptr<TableStatistics>> GetStats(
      std::string_view table_name);
  void CacheStats(std::string_view table_name,
                  std::shared_ptr<TableStatistics> stats);

  Status PreCommit() {
    return FinishWithInvalidation([&] { return txn_.PreCommit(); },
                                  /*always_invalidate=*/false);
  }
  StatusOr<lsn_t> PrepareCommitForDurableReply() {
    return FinishWithInvalidation(
        [&] { return txn_.PrepareCommitForDurableReply(); },
        /*always_invalidate=*/false);
  }
  Status Abort() {
    return FinishWithInvalidation([&] { return txn_.Abort(); },
                                  /*always_invalidate=*/true);
  }
  void NoteBulkInsertTable(std::string_view table_name) {
    if (table_name.empty() || IsTempTablePhysicalName(table_name)) {
      return;
    }
    for (const std::string& existing : bulk_insert_tables_) {
      if (IdentifierEquals(existing, table_name)) {
        return;
      }
    }
    bulk_insert_tables_.emplace_back(table_name);
  }
  void NotePendingStatsGenRewrite(std::string canonical, page_id_t first_pid,
                                  uint64_t analyzed_gen,
                                  std::shared_ptr<uint64_t> published_gen) {
    if (canonical.empty() || first_pid == 0 || analyzed_gen == 0 ||
        published_gen == nullptr) {
      return;
    }
    for (auto& existing : pending_stats_rewrites_) {
      if (existing.first_pid == first_pid) {
        existing.canonical = std::move(canonical);
        existing.analyzed_gen = analyzed_gen;
        existing.published_gen = std::move(published_gen);
        return;
      }
    }
    pending_stats_rewrites_.push_back(PendingStatsGenRewrite{
        .canonical = std::move(canonical),
        .first_pid = first_pid,
        .analyzed_gen = analyzed_gen,
        .published_gen = std::move(published_gen),
    });
  }
  [[nodiscard]] bool IsFinished() const { return txn_.IsFinished(); }
  [[nodiscard]] uint64_t TempSessionScope() const noexcept {
    return temp_session_scope_;
  }
  [[nodiscard]] bool HasUncommittedStatsUpdate() const noexcept {
    return !txn_.IsFinished() && txn_.IsStatsDirty();
  }
  [[nodiscard]] std::optional<std::string> ResolveTempTableName(
      std::string_view logical_name) const;

  void set_evaluation_context(EvaluationContext* context) {
    evaluation_context_ = context;
  }
  [[nodiscard]] EvaluationContext* evaluation_context() const {
    return evaluation_context_;
  }

  class ScopedRuntimeOverride {
   public:
    ScopedRuntimeOverride(const TransactionContext& owner,
                          relational_detail::ExecutionRuntime* runtime);
    ScopedRuntimeOverride(const ScopedRuntimeOverride&) = delete;
    ScopedRuntimeOverride& operator=(const ScopedRuntimeOverride&) = delete;
    ScopedRuntimeOverride(ScopedRuntimeOverride&&) = delete;
    ScopedRuntimeOverride& operator=(ScopedRuntimeOverride&&) = delete;
    ~ScopedRuntimeOverride();

   private:
    const TransactionContext& owner_;
    const TransactionContext* prev_owner_;
    relational_detail::ExecutionRuntime* prev_runtime_;
  };

  void set_execution_runtime(relational_detail::ExecutionRuntime* runtime) {
    execution_runtime_ = runtime;
  }
  [[nodiscard]] relational_detail::ExecutionRuntime* raw_execution_runtime()
      const {
    return execution_runtime_;
  }
  [[nodiscard]] relational_detail::ExecutionRuntime* execution_runtime() const {
    if (runtime_override_depth_.load(std::memory_order_acquire) != 0) {
      relational_detail::ExecutionRuntime* overridden = nullptr;
      if (LookupThreadRuntimeOverride(this, &overridden)) {
        return overridden;
      }
    }
    return execution_runtime_;
  }

  friend std::ostream& operator<<(std::ostream& o,
                                  const TransactionContext& ctx);

  Transaction txn_;
  CatalogReader* catalog_;
  std::unordered_map<std::string, std::shared_ptr<Table>> tables_;
  std::unordered_map<std::string, std::shared_ptr<TableStatistics>> stats_;

 private:
  struct PendingStatsGenRewrite {
    std::string canonical;
    page_id_t first_pid{0};
    uint64_t analyzed_gen{0};
    std::shared_ptr<uint64_t> published_gen;
  };
  template <typename Fn>
  std::invoke_result_t<Fn> FinishWithInvalidation(Fn&& fn,
                                                  bool always_invalidate) {
    const bool manager_attached = txn_.IsManagerAttached();
    if (!always_invalidate && !pending_stats_rewrites_.empty() &&
        !txn_.IsFinished() && !txn_.IsReadOnly() && catalog_ != nullptr &&
        !catalog_alive_.expired()) {
      std::vector<PendingStatsGenRewrite> rewrites =
          std::move(pending_stats_rewrites_);
      pending_stats_rewrites_.clear();
      for (const PendingStatsGenRewrite& req : rewrites) {
        const Status st = catalog_->RewriteSameTxnStatsLayoutGen(
            *this, req.canonical, req.first_pid, req.analyzed_gen,
            req.published_gen.get());
        if (!st.ok()) {
          if (!txn_.IsFinished()) {
            const Status ignored = txn_.Abort();
            (void)ignored;
          }
          bulk_insert_tables_.clear();
          InvalidateAfterAbort(txn_.IsCatalogDirty(), manager_attached);
          return std::invoke_result_t<Fn>(st);
        }
      }
    } else {
      pending_stats_rewrites_.clear();
    }
    const bool catalog_dirty = txn_.IsCatalogDirty();
    auto res = fn();
    bool ok = false;
    if constexpr (std::is_same_v<decltype(res), Status>) {
      ok = (res == Status::kSuccess);
    } else {
      ok = res.HasValue();
    }
    if (always_invalidate || !ok) {
      bulk_insert_tables_.clear();
      InvalidateAfterAbort(catalog_dirty, manager_attached);
    } else if (!bulk_insert_tables_.empty() && catalog_ != nullptr &&
               !catalog_alive_.expired()) {
      std::vector<std::string> tables = std::move(bulk_insert_tables_);
      bulk_insert_tables_.clear();
      for (const std::string& name : tables) {
        catalog_->OnBulkInsertCommitted(name);
      }
    }
    return res;
  }
  void InvalidateAfterAbort(bool catalog_dirty, bool manager_attached) {
    {
      std::scoped_lock lock(cache_mutex_);
      tables_.clear();
      stats_.clear();
    }
    // Bump epoch on rollback so vanished uncommitted catalog state isn't
    // reused; skip when detached during Database teardown (raw catalog_ may be
    // dead).
    if (catalog_dirty && manager_attached && catalog_ != nullptr &&
        !catalog_alive_.expired()) {
      catalog_->BumpCatalogEpoch();
    }
  }
  std::string_view ResolvePhysicalName(
      std::string_view name, std::optional<std::string>* storage) const;
  static bool LookupThreadRuntimeOverride(
      const TransactionContext* owner,
      relational_detail::ExecutionRuntime** out);

  std::weak_ptr<const uint8_t> catalog_alive_;
  uint64_t temp_session_scope_{0};
  std::shared_ptr<ZeroScopeRegistry> zero_scope_registry_;
  mutable std::mutex cache_mutex_;
  mutable std::atomic<uint32_t> runtime_override_depth_{0};
  EvaluationContext* evaluation_context_{nullptr};
  relational_detail::ExecutionRuntime* execution_runtime_{nullptr};
  std::vector<std::string> bulk_insert_tables_;
  std::vector<PendingStatsGenRewrite> pending_stats_rewrites_;
};

namespace detail {

struct CaseInsensitiveHash {
  using is_transparent = void;
  [[nodiscard]] size_t operator()(std::string_view sv) const noexcept {
    size_t h = 14695981039346656037ULL;
    for (unsigned char c : sv) {
      if (c >= 'A' && c <= 'Z') {
        c = static_cast<unsigned char>(c - 'A' + 'a');
      }
      h = (h ^ c) * 1099511628211ULL;
    }
    return h;
  }
};

struct CaseInsensitiveEqual {
  using is_transparent = void;
  [[nodiscard]] bool operator()(std::string_view a,
                                std::string_view b) const noexcept {
    return IdentifierEquals(a, b);
  }
};

template <typename Value, typename Hash = std::hash<std::string>,
          typename Equal = std::equal_to<std::string>>
class BoundedLruCache {
 public:
  explicit BoundedLruCache(size_t max_entries) : max_entries_(max_entries) {}
  void Clear() {
    entries_.clear();
    lru_.clear();
  }
  template <typename KeyLookup>
  const Value* Peek(const KeyLookup& key) const {
    const auto it = entries_.find(key);
    return it == entries_.end() ? nullptr : &it->second.value;
  }
  template <typename KeyLookup>
  const Value* Get(const KeyLookup& key) {
    const auto it = entries_.find(key);
    if (it == entries_.end()) {
      return nullptr;
    }
    Touch(it->second.lru_it);
    return &it->second.value;
  }
  template <typename KeyLookup>
  void Put(const KeyLookup& key, Value value) {
    if (const auto it = entries_.find(key); it != entries_.end()) {
      it->second.value = std::move(value);
      Touch(it->second.lru_it);
      return;
    }
    while (entries_.size() >= max_entries_ && !lru_.empty()) {
      entries_.erase(lru_.front());
      lru_.pop_front();
    }
    lru_.emplace_back(key);
    entries_.emplace(lru_.back(),
                     Entry{std::move(value), std::prev(lru_.end())});
  }
  template <typename KeyLookup>
  void PutIfAbsent(const KeyLookup& key, Value value) {
    if (!entries_.contains(key)) {
      Put(key, std::move(value));
    }
  }

 private:
  struct Entry {
    Value value;
    std::list<std::string>::iterator lru_it;
  };
  void Touch(std::list<std::string>::iterator it) {
    if (std::next(it) != lru_.end()) {
      lru_.splice(lru_.end(), lru_, it);
    }
  }
  size_t max_entries_;
  std::list<std::string> lru_;
  std::unordered_map<std::string, Entry, Hash, Equal> entries_;
};

}  // namespace detail

}  // namespace tinylamb

#endif  // TINYLAMB_TRANSACTION_CONTEXT_HPP
