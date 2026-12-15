/**
 * Copyright 2023 KUMAZAKI Hiroki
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
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/string_util.hpp"
#include "database/catalog_reader.hpp"
#include "transaction/transaction.hpp"
// #include "transaction/transaction_manager.hpp"

namespace tinylamb {

// Physical catalog prefix for session-scoped TEMP TABLEs (#38288).
// User-supplied table names with this prefix are rejected by DDL, and
// Database::Create() sweeps any leftover entries on startup/recovery.
inline constexpr std::string_view kTempTablePhysicalPrefix = "__tinylamb_temp_";

inline bool IsTempTablePhysicalName(std::string_view name) noexcept {
  if (name.size() < kTempTablePhysicalPrefix.size()) {
    return false;
  }
  for (size_t i = 0; i < kTempTablePhysicalPrefix.size(); ++i) {
    auto c = static_cast<unsigned char>(name[i]);
    if (c >= 'A' && c <= 'Z') {
      c = static_cast<unsigned char>(c - 'A' + 'a');
    }
    if (static_cast<char>(c) != kTempTablePhysicalPrefix[i]) {
      return false;
    }
  }
  return true;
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
// Legacy compatibility shims kept for database_extra_test; prefer the
// mutex-protected value-returning/mutating helpers below.
TempTableRegistryMap& TempTableRegistry(uint64_t db_instance_id);
const TempTableRegistryMap* FindTempTableRegistry(uint64_t db_instance_id);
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
// expression/evaluation_context.hpp; forward declared so the database layer
// keeps no include edge towards the expression layer.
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
        evaluation_context_(o.evaluation_context_),
        execution_runtime_(o.execution_runtime_) {
    o.catalog_alive_.reset();
    o.evaluation_context_ = nullptr;
    o.execution_runtime_ = nullptr;
    // A moved-from map is valid but its contents are unspecified; clear it so
    // this handle cannot observe stale snapshot-bound Table/Stats pointers.
    o.tables_.clear();
    o.stats_.clear();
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
    // Caches belong to the old context; the moved-in txn must not reuse them.
    // Clear the source too so a moved-from handle cannot observe stale
    // snapshot-bound Table/Stats shared_ptrs (the move ctor moves them).
    tables_.clear();
    stats_.clear();
    o.tables_.clear();
    o.stats_.clear();
    evaluation_context_ = o.evaluation_context_;
    execution_runtime_ = o.execution_runtime_;
    o.evaluation_context_ = nullptr;
    o.execution_runtime_ = nullptr;
    return *this;
  }
  CatalogReader* GetCatalog() const { return catalog_; }
  // Guards tables_/stats_; DDL-side cache mutation must take this lock too
  // (GetTable/GetStats already do) or it races parallel readers on the same
  // context.
  std::mutex& CacheMutex() const { return cache_mutex_; }
  // Drops both cached images for `name` under cache_mutex_. Cache keys are
  // always the lowercased resolved catalog (physical) name inserted by
  // GetTable/GetStats, so erasing both AsciiToLower(name) and any active
  // session temp physical name covers both logical and physical callers.
  void EraseCachedRelation(std::string_view name);
  StatusOr<bool> TableExists(std::string_view name);
  StatusOr<std::shared_ptr<Table>> GetTable(std::string_view table_name);
  StatusOr<std::shared_ptr<TableStatistics>> GetStats(
      std::string_view table_name);

  Status PreCommit() {
    const bool catalog_dirty = txn_.IsCatalogDirty();
    const bool manager_attached = txn_.IsManagerAttached();
    Status status = txn_.PreCommit();
    if (status != Status::kSuccess) {
      InvalidateAfterAbort(catalog_dirty, manager_attached);
    }
    return status;
  }
  StatusOr<lsn_t> PrepareCommitForDurableReply() {
    const bool catalog_dirty = txn_.IsCatalogDirty();
    const bool manager_attached = txn_.IsManagerAttached();
    StatusOr<lsn_t> result = txn_.PrepareCommitForDurableReply();
    if (!result.HasValue()) {
      InvalidateAfterAbort(catalog_dirty, manager_attached);
    }
    return result;
  }
  Status Abort() {
    const bool catalog_dirty = txn_.IsCatalogDirty();
    const bool manager_attached = txn_.IsManagerAttached();
    Status status = txn_.Abort();
    InvalidateAfterAbort(catalog_dirty, manager_attached);
    return status;
  }
  // True once the underlying transaction committed or aborted.
  [[nodiscard]] bool IsFinished() const { return txn_.IsFinished(); }

  // A1/S3 implementation hook: upper layers (query/) attach the
  // EvaluationContext that carries subquery execution and function
  // registration for this transaction.  Non-owning; the owner must outlive
  // the context.  Expression nodes only ever see the abstract
  // EvaluationContext interface, never this type.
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
  void InvalidateAfterAbort(bool catalog_dirty, bool manager_attached) {
    {
      std::scoped_lock lock(cache_mutex_);
      tables_.clear();
      stats_.clear();
    }
    // T485: the rollback revives (or drops) uncommitted catalog entries,
    // but the epoch counter never unwinds -- without the bump, a stamp
    // taken from the transaction-local view would keep claiming that
    // vanished state. Skip when the TransactionManager has already detached
    // this transaction during Database teardown/crash-reopen, because the raw
    // catalog_ pointer is no longer live.
    if (catalog_dirty && manager_attached && catalog_ != nullptr &&
        !catalog_alive_.expired()) {
      catalog_->BumpCatalogEpoch();
    }
  }
  std::optional<std::string> ResolveTempTableName(
      std::string_view logical_name) const;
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
      h ^= c;
      h *= 1099511628211ULL;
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
