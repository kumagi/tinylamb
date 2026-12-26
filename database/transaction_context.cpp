/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "database/transaction_context.hpp"

#include <algorithm>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <ostream>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/catalog_reader.hpp"

namespace tinylamb {

using DbTempTableMap = std::unordered_map<uint64_t, TempTableRegistryMap>;

struct ZeroScopeRegistry {
  mutable std::mutex mu;
  DbTempTableMap db_maps;
};

namespace {
thread_local const TransactionContext* tl_runtime_owner = nullptr;
thread_local relational_detail::ExecutionRuntime* tl_runtime_ptr = nullptr;
thread_local uint64_t tl_temp_table_session_scope = 0;
thread_local uint64_t tl_active_temp_table_db_id = 0;

std::shared_ptr<ZeroScopeRegistry>& ThreadLocalZeroScopeSlot() noexcept {
  static thread_local std::shared_ptr<ZeroScopeRegistry> registry;
  return registry;
}

std::shared_ptr<ZeroScopeRegistry> EnsureThreadLocalZeroScopeRegistry() {
  auto& reg = ThreadLocalZeroScopeSlot();
  if (reg == nullptr) {
    reg = std::make_shared<ZeroScopeRegistry>();
  }
  return reg;
}

struct SharedSessionTempRegistries {
  std::shared_mutex mu;
  std::unordered_map<uint64_t, std::unique_ptr<DbTempTableMap>> by_session;
};

SharedSessionTempRegistries& SharedSessionRegistries() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory)
  static auto* state = new SharedSessionTempRegistries();
  return *state;
}

struct MintedTempNameStore {
  static constexpr size_t kMaxMintedNames = 4096;
  std::mutex mu;
  std::deque<std::string> fifo;
  std::unordered_set<std::string> live;
};

MintedTempNameStore& MintedTempNames() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory)
  static auto* store = new MintedTempNameStore();
  return *store;
}

std::optional<std::string> LookupInDbMap(const DbTempTableMap& db_maps,
                                         uint64_t db_instance_id,
                                         std::string_view logical_name) {
  const auto db_it = db_maps.find(db_instance_id);
  if (db_it == db_maps.end() || db_it->second.empty()) {
    return std::nullopt;
  }
  const auto it = db_it->second.find(AsciiToLower(logical_name));
  return it == db_it->second.end() ? std::nullopt : std::optional(it->second);
}

bool EraseFromDbMap(DbTempTableMap& db_maps, uint64_t db_instance_id,
                    std::string_view logical_name) {
  const auto db_it = db_maps.find(db_instance_id);
  if (db_it == db_maps.end()) {
    return false;
  }
  const bool erased = db_it->second.erase(AsciiToLower(logical_name)) > 0;
  if (erased && db_it->second.empty()) {
    db_maps.erase(db_it);
  }
  return erased;
}

template <typename Fn>
decltype(auto) WithSessionScope(uint64_t session_id, bool create_zero,
                                Fn&& fn) {
  if (session_id == 0) {
    auto reg = create_zero ? EnsureThreadLocalZeroScopeRegistry()
                           : ThreadLocalZeroScopeSlot();
    if (reg == nullptr) {
      return fn(static_cast<DbTempTableMap*>(nullptr));
    }
    std::scoped_lock lk(reg->mu);
    return fn(&reg->db_maps);
  }
  auto& shared = SharedSessionRegistries();
  std::shared_lock lk(shared.mu);
  const auto sess_it = shared.by_session.find(session_id);
  return fn(sess_it == shared.by_session.end() ? nullptr
                                               : sess_it->second.get());
}

template <typename Fn>
decltype(auto) WithMutableSessionScope(uint64_t session_id, Fn&& fn) {
  if (session_id == 0) {
    auto reg = EnsureThreadLocalZeroScopeRegistry();
    std::scoped_lock lk(reg->mu);
    return fn(reg->db_maps);
  }
  auto& shared = SharedSessionRegistries();
  std::unique_lock lk(shared.mu);
  auto& db_map_ptr = shared.by_session[session_id];
  if (db_map_ptr == nullptr) {
    db_map_ptr = std::make_unique<DbTempTableMap>();
  }
  return fn(*db_map_ptr);
}

}  // namespace

std::shared_ptr<ZeroScopeRegistry> CaptureZeroScopeTempRegistry() {
  return EnsureThreadLocalZeroScopeRegistry();
}

std::optional<std::string> ResolveZeroScopeTempTable(
    const ZeroScopeRegistry& registry, uint64_t db_instance_id,
    std::string_view logical_name) {
  std::scoped_lock lk(registry.mu);
  return LookupInDbMap(registry.db_maps, db_instance_id, logical_name);
}

void SetZeroScopeTempTable(const std::shared_ptr<ZeroScopeRegistry>& registry,
                           uint64_t db_instance_id,
                           std::string_view logical_name,
                           std::string_view physical_name) {
  if (registry == nullptr) {
    return;
  }
  std::scoped_lock lk(registry->mu);
  registry->db_maps[db_instance_id][AsciiToLower(logical_name)] =
      std::string(physical_name);
}

bool EraseZeroScopeTempTable(const std::shared_ptr<ZeroScopeRegistry>& registry,
                             uint64_t db_instance_id,
                             std::string_view logical_name) {
  if (registry == nullptr) {
    return false;
  }
  std::scoped_lock lk(registry->mu);
  return EraseFromDbMap(registry->db_maps, db_instance_id, logical_name);
}

uint64_t TempTableSessionScope() noexcept {
  return tl_temp_table_session_scope;
}
void SetTempTableSessionScope(uint64_t session_id) noexcept {
  tl_temp_table_session_scope = session_id;
}
uint64_t ActiveTempTableDatabaseId() noexcept {
  return tl_active_temp_table_db_id;
}
void SetActiveTempTableDatabaseId(uint64_t db_instance_id) noexcept {
  tl_active_temp_table_db_id = db_instance_id;
}

std::string MakeTempTablePhysicalName(uint64_t session_id,
                                      std::string_view logical_name) {
  std::string out(kTempTablePhysicalPrefix);
  out += std::to_string(session_id);
  out.push_back('_');
  out += AsciiToLower(logical_name);
  auto& store = MintedTempNames();
  std::scoped_lock lk(store.mu);
  if (store.live.insert(out).second) {
    store.fifo.push_back(out);
    while (store.live.size() > MintedTempNameStore::kMaxMintedNames &&
           !store.fifo.empty()) {
      store.live.erase(store.fifo.front());
      store.fifo.pop_front();
    }
  }
  return out;
}

bool ConsumeMintedTempTablePhysicalName(std::string_view physical_name) {
  auto& store = MintedTempNames();
  std::scoped_lock lk(store.mu);
  const auto it = store.live.find(std::string(physical_name));
  if (it == store.live.end()) {
    return false;
  }
  store.live.erase(it);
  while (!store.fifo.empty() && !store.live.contains(store.fifo.front())) {
    store.fifo.pop_front();
  }
  return true;
}

TempTableRegistryMap& TempTableRegistry(uint64_t db_instance_id) {
  return WithMutableSessionScope(
      tl_temp_table_session_scope,
      [db_instance_id](DbTempTableMap& db_maps) -> TempTableRegistryMap& {
        return db_maps[db_instance_id];
      });
}

TempTableRegistryMap SnapshotSessionTempTables(uint64_t session_id,
                                               uint64_t db_instance_id) {
  return WithSessionScope(
      session_id, /*create_zero=*/false,
      [db_instance_id](DbTempTableMap* db_maps) -> TempTableRegistryMap {
        if (db_maps == nullptr) {
          return {};
        }
        const auto db_it = db_maps->find(db_instance_id);
        return db_it == db_maps->end() ? TempTableRegistryMap{} : db_it->second;
      });
}

TempTableRegistryMap SnapshotSessionTempTables(uint64_t db_instance_id) {
  return SnapshotSessionTempTables(tl_temp_table_session_scope, db_instance_id);
}

std::optional<std::string> ResolveSessionTempTable(
    uint64_t session_id, uint64_t db_instance_id,
    std::string_view logical_name) {
  return WithSessionScope(
      session_id, /*create_zero=*/false,
      [db_instance_id, logical_name](DbTempTableMap* db_maps) {
        return db_maps == nullptr
                   ? std::nullopt
                   : LookupInDbMap(*db_maps, db_instance_id, logical_name);
      });
}

std::optional<std::string> ResolveSessionTempTable(
    uint64_t db_instance_id, std::string_view logical_name) {
  return ResolveSessionTempTable(tl_temp_table_session_scope, db_instance_id,
                                 logical_name);
}

void SetSessionTempTable(uint64_t session_id, uint64_t db_instance_id,
                         std::string_view logical_name,
                         std::string_view physical_name) {
  WithMutableSessionScope(session_id, [&](DbTempTableMap& db_maps) {
    db_maps[db_instance_id][AsciiToLower(logical_name)] =
        std::string(physical_name);
  });
}

void SetSessionTempTable(uint64_t db_instance_id, std::string_view logical_name,
                         std::string_view physical_name) {
  SetSessionTempTable(tl_temp_table_session_scope, db_instance_id, logical_name,
                      physical_name);
}

bool EraseSessionTempTable(uint64_t session_id, uint64_t db_instance_id,
                           std::string_view logical_name) {
  if (session_id == 0) {
    return EraseZeroScopeTempTable(ThreadLocalZeroScopeSlot(), db_instance_id,
                                   logical_name);
  }
  auto& shared = SharedSessionRegistries();
  std::unique_lock lk(shared.mu);
  const auto sess_it = shared.by_session.find(session_id);
  if (sess_it == shared.by_session.end() || sess_it->second == nullptr) {
    return false;
  }
  const bool erased =
      EraseFromDbMap(*sess_it->second, db_instance_id, logical_name);
  if (erased && sess_it->second->empty()) {
    shared.by_session.erase(sess_it);
  }
  return erased;
}

bool EraseSessionTempTable(uint64_t db_instance_id,
                           std::string_view logical_name) {
  return EraseSessionTempTable(tl_temp_table_session_scope, db_instance_id,
                               logical_name);
}

bool HasAnySessionTempTables() noexcept {
  return WithSessionScope(tl_temp_table_session_scope, /*create_zero=*/false,
                          [](DbTempTableMap* db_maps) {
                            return db_maps != nullptr &&
                                   std::ranges::any_of(
                                       *db_maps, [](const auto& entry) {
                                         return !entry.second.empty();
                                       });
                          });
}

std::vector<std::string> CollectAndClearSessionTempTables(
    uint64_t db_instance_id) {
  std::vector<std::string> physical_names;
  auto collect_and_erase = [&](DbTempTableMap& db_maps) {
    const auto db_it = db_maps.find(db_instance_id);
    if (db_it == db_maps.end()) {
      return;
    }
    physical_names.reserve(db_it->second.size());
    for (const auto& [logical, physical] : db_it->second) {
      (void)logical;
      physical_names.push_back(physical);
    }
    db_maps.erase(db_it);
  };
  const uint64_t scope = tl_temp_table_session_scope;
  if (scope == 0) {
    if (const auto& zero_reg = ThreadLocalZeroScopeSlot();
        zero_reg != nullptr) {
      std::scoped_lock lk(zero_reg->mu);
      collect_and_erase(zero_reg->db_maps);
    }
    return physical_names;
  }
  auto& shared = SharedSessionRegistries();
  std::unique_lock lk(shared.mu);
  if (const auto sess_it = shared.by_session.find(scope);
      sess_it != shared.by_session.end() && sess_it->second != nullptr) {
    collect_and_erase(*sess_it->second);
    if (sess_it->second->empty()) {
      shared.by_session.erase(sess_it);
    }
  }
  return physical_names;
}

void ClearSessionTempTables() {
  const uint64_t scope = tl_temp_table_session_scope;
  if (scope == 0) {
    if (const auto& zero_reg = ThreadLocalZeroScopeSlot();
        zero_reg != nullptr) {
      std::scoped_lock lk(zero_reg->mu);
      zero_reg->db_maps.clear();
    }
    return;
  }
  auto& shared = SharedSessionRegistries();
  std::unique_lock lk(shared.mu);
  shared.by_session.erase(scope);
}

TransactionContext::ScopedRuntimeOverride::ScopedRuntimeOverride(
    const TransactionContext& owner,
    relational_detail::ExecutionRuntime* runtime)
    : owner_(owner),
      prev_owner_(tl_runtime_owner),
      prev_runtime_(tl_runtime_ptr) {
  owner_.runtime_override_depth_.fetch_add(1, std::memory_order_acq_rel);
  tl_runtime_owner = &owner_;
  tl_runtime_ptr = runtime;
}

TransactionContext::ScopedRuntimeOverride::~ScopedRuntimeOverride() {
  tl_runtime_owner = prev_owner_;
  tl_runtime_ptr = prev_runtime_;
  owner_.runtime_override_depth_.fetch_sub(1, std::memory_order_release);
}

bool TransactionContext::LookupThreadRuntimeOverride(
    const TransactionContext* owner,
    relational_detail::ExecutionRuntime** out) {
  if (tl_runtime_owner == owner) {
    *out = tl_runtime_ptr;
    return true;
  }
  return false;
}

std::optional<std::string> TransactionContext::ResolveTempTableName(
    std::string_view logical_name) const {
  if (catalog_ == nullptr) {
    return std::nullopt;
  }
  const uint64_t db_id = catalog_->CatalogInstanceId();
  if (temp_session_scope_ != 0) {
    return ResolveSessionTempTable(temp_session_scope_, db_id, logical_name);
  }
  if (const uint64_t thread_scope = TempTableSessionScope();
      thread_scope != 0) {
    return ResolveSessionTempTable(thread_scope, db_id, logical_name);
  }
  if (zero_scope_registry_ != nullptr) {
    return ResolveZeroScopeTempTable(*zero_scope_registry_, db_id,
                                     logical_name);
  }
  return ResolveSessionTempTable(0, db_id, logical_name);
}

std::string_view TransactionContext::ResolvePhysicalName(
    std::string_view name, std::optional<std::string>* storage) const {
  *storage = ResolveTempTableName(name);
  return storage->has_value() ? std::string_view(**storage) : name;
}

void TransactionContext::EraseCachedRelation(std::string_view name) {
  const std::optional<std::string> resolved_temp = ResolveTempTableName(name);
  std::scoped_lock lock(cache_mutex_);
  const std::string key = AsciiToLower(name);
  tables_.erase(key);
  stats_.erase(key);
  if (resolved_temp.has_value()) {
    if (const std::string physical_key = AsciiToLower(*resolved_temp);
        physical_key != key) {
      tables_.erase(physical_key);
      stats_.erase(physical_key);
    }
  }
}

StatusOr<bool> TransactionContext::TableExists(std::string_view name) {
  std::optional<std::string> buf;
  const std::string_view physical = ResolvePhysicalName(name, &buf);
  {
    std::scoped_lock lock(cache_mutex_);
    if (tables_.contains(AsciiToLower(physical))) {
      return true;
    }
  }
  return catalog_ == nullptr ? StatusOr<bool>(false)
                             : catalog_->TableExists(*this, physical);
}

StatusOr<std::shared_ptr<Table>> TransactionContext::GetTable(
    std::string_view table_name) {
  std::optional<std::string> buf;
  const std::string_view physical = ResolvePhysicalName(table_name, &buf);
  const std::string cache_key = AsciiToLower(physical);
  {
    std::scoped_lock lock(cache_mutex_);
    if (const auto it = tables_.find(cache_key); it != tables_.end()) {
      return it->second;
    }
  }
  if (catalog_ == nullptr) {
    return Status::kNotExists;
  }
  ASSIGN_OR_RETURN(Table, tbl, catalog_->GetTable(*this, physical));
  auto shared = std::make_shared<Table>(std::move(tbl));
  std::scoped_lock lock(cache_mutex_);
  return tables_.emplace(cache_key, std::move(shared)).first->second;
}

void TransactionContext::CacheStats(std::string_view table_name,
                                    std::shared_ptr<TableStatistics> stats) {
  if (!stats) {
    return;
  }
  std::optional<std::string> buf;
  const std::string_view physical = ResolvePhysicalName(table_name, &buf);
  const std::string cache_key = AsciiToLower(physical);
  std::scoped_lock lock(cache_mutex_);
  stats_.insert_or_assign(cache_key, std::move(stats));
}

StatusOr<std::shared_ptr<TableStatistics>> TransactionContext::GetStats(
    std::string_view table_name) {
  std::optional<std::string> buf;
  const std::string_view physical = ResolvePhysicalName(table_name, &buf);
  const std::string cache_key = AsciiToLower(physical);
  {
    std::scoped_lock lock(cache_mutex_);
    if (const auto it = stats_.find(cache_key); it != stats_.end()) {
      return it->second;
    }
  }
  if (catalog_ == nullptr) {
    return Status::kNotExists;
  }
  struct ThreadStatsCache {
    struct Entry {
      std::shared_ptr<TableStatistics> stats;
      uint64_t dml_epoch{0};
    };
    CatalogReader* owner{nullptr};
    uint64_t owner_id{0};
    uint64_t epoch{0};
    uint64_t catalog_commit_ts{0};
    uint64_t stats_epoch{0};
    uint64_t stats_commit_ts{0};
    uint64_t snapshot{0};
    bool tracks_commit_ts{false};
    detail::BoundedLruCache<Entry> lru{256};

    void Sync(CatalogReader* new_owner, uint64_t new_owner_id,
              uint64_t new_epoch, uint64_t new_commit_ts,
              uint64_t new_stats_epoch, uint64_t new_stats_commit_ts,
              uint64_t new_snapshot, bool new_tracks_commit_ts) {
      const bool matches =
          owner == new_owner && owner_id == new_owner_id &&
          epoch == new_epoch && stats_epoch == new_stats_epoch &&
          tracks_commit_ts == new_tracks_commit_ts &&
          (new_tracks_commit_ts ? (catalog_commit_ts == new_commit_ts &&
                                   stats_commit_ts == new_stats_commit_ts)
                                : snapshot == new_snapshot);
      if (!matches) {
        owner = new_owner;
        owner_id = new_owner_id;
        epoch = new_epoch;
        catalog_commit_ts = new_commit_ts;
        stats_epoch = new_stats_epoch;
        stats_commit_ts = new_stats_commit_ts;
        snapshot = new_snapshot;
        tracks_commit_ts = new_tracks_commit_ts;
        lru.Clear();
      }
    }
  };
  static thread_local ThreadStatsCache cache;
  const bool catalog_dirty = txn_.IsCatalogDirty();
  const bool stats_dirty = txn_.IsStatsDirty();
  const uint64_t owner_id = catalog_->CatalogInstanceId();
  const uint64_t epoch = catalog_->CatalogEpoch();
  const uint64_t catalog_commit_ts = catalog_->LastCatalogCommitTimestamp();
  const uint64_t stats_epoch = catalog_->StatsPublishEpoch();
  const uint64_t stats_commit_ts = catalog_->LastStatsCommitTimestamp();
  const uint64_t dml_epoch = catalog_->DmlMutationEpoch();
  const bool tracks_commit_ts = catalog_->TracksCatalogCommitTimestamp();
  const uint64_t snapshot = txn_.SnapshotTimestamp();
  const bool cache_eligible =
      !catalog_dirty && !stats_dirty &&
      (!tracks_commit_ts ||
       (snapshot >= catalog_commit_ts && snapshot >= stats_commit_ts));
  if (cache_eligible) {
    cache.Sync(catalog_, owner_id, epoch, catalog_commit_ts, stats_epoch,
               stats_commit_ts, snapshot, tracks_commit_ts);
    if (const auto* cached = cache.lru.Get(cache_key)) {
      std::shared_ptr<TableStatistics> resolved = cached->stats;
      if (cached->dml_epoch != dml_epoch) {
        const CatalogReader::PendingMutationCounts live =
            catalog_->TablePendingMutationCounts(physical);
        if (live.committed_mutations > resolved->ModificationCount() ||
            (live.committed_mutations == resolved->ModificationCount() &&
             live.committed_deleted_mutations >
                 resolved->DeletedModificationCount())) {
          // Copy-on-write shallow header copy (histograms/samples stay shared)
          // so concurrent holders never observe in-place mutation.
          TableStatistics updated(*resolved);
          updated.SetModificationCount(live.committed_mutations);
          updated.SetDeletedModificationCount(live.committed_deleted_mutations);
          resolved = std::make_shared<TableStatistics>(std::move(updated));
        }
        cache.lru.Put(cache_key, ThreadStatsCache::Entry{resolved, dml_epoch});
      }
      std::scoped_lock lock(cache_mutex_);
      return stats_.emplace(cache_key, std::move(resolved)).first->second;
    }
  }
  ASSIGN_OR_RETURN(TableStatistics, tbl,
                   catalog_->GetStatistics(*this, physical));
  auto shared = std::make_shared<TableStatistics>(std::move(tbl));
  if (cache_eligible && catalog_->CatalogEpoch() == epoch &&
      catalog_->LastCatalogCommitTimestamp() == catalog_commit_ts &&
      catalog_->StatsPublishEpoch() == stats_epoch &&
      catalog_->LastStatsCommitTimestamp() == stats_commit_ts) {
    cache.Sync(catalog_, owner_id, epoch, catalog_commit_ts, stats_epoch,
               stats_commit_ts, snapshot, tracks_commit_ts);
    cache.lru.Put(cache_key, ThreadStatsCache::Entry{shared, dml_epoch});
  }
  std::scoped_lock lock(cache_mutex_);
  return stats_.emplace(cache_key, std::move(shared)).first->second;
}

std::ostream& operator<<(std::ostream& o, const TransactionContext& ctx) {
  std::scoped_lock lock(ctx.cache_mutex_);
  o << "TransactionContext(txn=" << ctx.txn_ << ", tables=[";
  for (const auto& [name, t] : ctx.tables_) {
    o << name << ": " << t << ", ";
  }
  o << "], stats=[";
  for (const auto& [name, s] : ctx.stats_) {
    o << name << ": " << s << ", ";
  }
  return o << "])";
}
}  // namespace tinylamb
