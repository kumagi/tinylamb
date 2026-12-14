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

//
// Created by kumagi on 22/05/09.
//

#include "database/transaction_context.hpp"

#include <algorithm>
#include <cstdint>
#include <deque>
#include <list>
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

// Thread-local shared registry for embedded/test sessions (session_id == 0).
// Held in a shared_ptr so TransactionContext and TransactionFinishHook capture
// the creating thread's map and access/mutate it safely under mu across
// threads.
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

// DB-06: Process-wide mutex-protected registry for explicit sessions
// (session_id != 0) so parallel query workers and cross-thread session
// teardown resolve and clean up temp tables consistently without leaking
// thread_local maps.
struct SharedSessionTempRegistries {
  std::shared_mutex mu;
  std::unordered_map<uint64_t, std::unique_ptr<DbTempTableMap>> by_session;
};

SharedSessionTempRegistries& SharedSessionRegistries() {
  static auto* state = new SharedSessionTempRegistries();
  return *state;
}

// DB-06: Bounded FIFO set (cap 4096) for minted temp table physical names so
// creating >64 temp tables never wipes active minted entries.
struct MintedTempNameStore {
  static constexpr size_t kMaxMintedNames = 4096;
  std::mutex mu;
  std::deque<std::string> fifo;
  std::unordered_set<std::string> live;
};

MintedTempNameStore& MintedTempNames() {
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
  if (it == db_it->second.end()) {
    return std::nullopt;
  }
  return it->second;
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
  const auto db_it = registry->db_maps.find(db_instance_id);
  if (db_it == registry->db_maps.end()) {
    return false;
  }
  const bool erased = db_it->second.erase(AsciiToLower(logical_name)) > 0;
  if (erased && db_it->second.empty()) {
    registry->db_maps.erase(db_it);
  }
  return erased;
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
  const uint64_t scope = tl_temp_table_session_scope;
  if (scope == 0) {
    auto zero_reg = EnsureThreadLocalZeroScopeRegistry();
    std::scoped_lock lk(zero_reg->mu);
    return zero_reg->db_maps[db_instance_id];
  }
  auto& shared = SharedSessionRegistries();
  std::unique_lock lk(shared.mu);
  auto& db_map_ptr = shared.by_session[scope];
  if (db_map_ptr == nullptr) {
    db_map_ptr = std::make_unique<DbTempTableMap>();
  }
  return (*db_map_ptr)[db_instance_id];
}

const TempTableRegistryMap* FindTempTableRegistry(uint64_t db_instance_id) {
  const uint64_t scope = tl_temp_table_session_scope;
  if (scope == 0) {
    const auto& zero_reg = ThreadLocalZeroScopeSlot();
    if (zero_reg == nullptr) {
      return nullptr;
    }
    std::scoped_lock lk(zero_reg->mu);
    const auto db_it = zero_reg->db_maps.find(db_instance_id);
    if (db_it == zero_reg->db_maps.end()) {
      return nullptr;
    }
    return &db_it->second;
  }
  auto& shared = SharedSessionRegistries();
  std::shared_lock lk(shared.mu);
  const auto sess_it = shared.by_session.find(scope);
  if (sess_it == shared.by_session.end() || sess_it->second == nullptr) {
    return nullptr;
  }
  const auto db_it = sess_it->second->find(db_instance_id);
  if (db_it == sess_it->second->end()) {
    return nullptr;
  }
  return &db_it->second;
}

TempTableRegistryMap SnapshotSessionTempTables(uint64_t session_id,
                                               uint64_t db_instance_id) {
  if (session_id == 0) {
    const auto& zero_reg = ThreadLocalZeroScopeSlot();
    if (zero_reg == nullptr) {
      return {};
    }
    std::scoped_lock lk(zero_reg->mu);
    const auto db_it = zero_reg->db_maps.find(db_instance_id);
    return db_it == zero_reg->db_maps.end() ? TempTableRegistryMap{}
                                            : db_it->second;
  }
  auto& shared = SharedSessionRegistries();
  std::shared_lock lk(shared.mu);
  const auto sess_it = shared.by_session.find(session_id);
  if (sess_it == shared.by_session.end() || sess_it->second == nullptr) {
    return {};
  }
  const auto db_it = sess_it->second->find(db_instance_id);
  return db_it == sess_it->second->end() ? TempTableRegistryMap{}
                                         : db_it->second;
}

TempTableRegistryMap SnapshotSessionTempTables(uint64_t db_instance_id) {
  return SnapshotSessionTempTables(tl_temp_table_session_scope, db_instance_id);
}

std::optional<std::string> ResolveSessionTempTable(
    uint64_t session_id, uint64_t db_instance_id,
    std::string_view logical_name) {
  if (session_id == 0) {
    const auto& zero_reg = ThreadLocalZeroScopeSlot();
    if (zero_reg == nullptr) {
      return std::nullopt;
    }
    return ResolveZeroScopeTempTable(*zero_reg, db_instance_id, logical_name);
  }
  auto& shared = SharedSessionRegistries();
  std::shared_lock lk(shared.mu);
  const auto sess_it = shared.by_session.find(session_id);
  if (sess_it == shared.by_session.end() || sess_it->second == nullptr) {
    return std::nullopt;
  }
  return LookupInDbMap(*sess_it->second, db_instance_id, logical_name);
}

std::optional<std::string> ResolveSessionTempTable(
    uint64_t db_instance_id, std::string_view logical_name) {
  return ResolveSessionTempTable(tl_temp_table_session_scope, db_instance_id,
                                 logical_name);
}

void SetSessionTempTable(uint64_t session_id, uint64_t db_instance_id,
                         std::string_view logical_name,
                         std::string_view physical_name) {
  if (session_id == 0) {
    SetZeroScopeTempTable(EnsureThreadLocalZeroScopeRegistry(), db_instance_id,
                          logical_name, physical_name);
    return;
  }
  auto& shared = SharedSessionRegistries();
  std::unique_lock lk(shared.mu);
  auto& db_map_ptr = shared.by_session[session_id];
  if (db_map_ptr == nullptr) {
    db_map_ptr = std::make_unique<DbTempTableMap>();
  }
  (*db_map_ptr)[db_instance_id][AsciiToLower(logical_name)] =
      std::string(physical_name);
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
  const auto db_it = sess_it->second->find(db_instance_id);
  if (db_it == sess_it->second->end()) {
    return false;
  }
  const bool erased = db_it->second.erase(AsciiToLower(logical_name)) > 0;
  if (erased && db_it->second.empty()) {
    sess_it->second->erase(db_it);
    if (sess_it->second->empty()) {
      shared.by_session.erase(sess_it);
    }
  }
  return erased;
}

bool EraseSessionTempTable(uint64_t db_instance_id,
                           std::string_view logical_name) {
  return EraseSessionTempTable(tl_temp_table_session_scope, db_instance_id,
                               logical_name);
}

bool HasAnySessionTempTables() noexcept {
  const uint64_t scope = tl_temp_table_session_scope;
  if (scope == 0) {
    const auto& zero_reg = ThreadLocalZeroScopeSlot();
    if (zero_reg == nullptr) {
      return false;
    }
    std::scoped_lock lk(zero_reg->mu);
    return std::ranges::any_of(zero_reg->db_maps, [](const auto& entry) {
      return !entry.second.empty();
    });
  }
  auto& shared = SharedSessionRegistries();
  std::shared_lock lk(shared.mu);
  const auto sess_it = shared.by_session.find(scope);
  if (sess_it == shared.by_session.end() || sess_it->second == nullptr) {
    return false;
  }
  return std::ranges::any_of(*sess_it->second, [](const auto& entry) {
    return !entry.second.empty();
  });
}

std::vector<std::string> CollectAndClearSessionTempTables(
    uint64_t db_instance_id) {
  std::vector<std::string> physical_names;
  const uint64_t scope = tl_temp_table_session_scope;
  if (scope == 0) {
    const auto& zero_reg = ThreadLocalZeroScopeSlot();
    if (zero_reg == nullptr) {
      return physical_names;
    }
    std::scoped_lock lk(zero_reg->mu);
    const auto db_it = zero_reg->db_maps.find(db_instance_id);
    if (db_it == zero_reg->db_maps.end()) {
      return physical_names;
    }
    physical_names.reserve(db_it->second.size());
    for (const auto& [logical, physical] : db_it->second) {
      (void)logical;
      physical_names.push_back(physical);
    }
    zero_reg->db_maps.erase(db_it);
    return physical_names;
  }
  auto& shared = SharedSessionRegistries();
  std::unique_lock lk(shared.mu);
  const auto sess_it = shared.by_session.find(scope);
  if (sess_it == shared.by_session.end() || sess_it->second == nullptr) {
    return physical_names;
  }
  const auto db_it = sess_it->second->find(db_instance_id);
  if (db_it == sess_it->second->end()) {
    return physical_names;
  }
  physical_names.reserve(db_it->second.size());
  for (const auto& [logical, physical] : db_it->second) {
    (void)logical;
    physical_names.push_back(physical);
  }
  sess_it->second->erase(db_it);
  if (sess_it->second->empty()) {
    shared.by_session.erase(sess_it);
  }
  return physical_names;
}

void ClearSessionTempTables() {
  const uint64_t scope = tl_temp_table_session_scope;
  if (scope == 0) {
    const auto& zero_reg = ThreadLocalZeroScopeSlot();
    if (zero_reg != nullptr) {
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
  const uint64_t thread_scope = TempTableSessionScope();
  if (thread_scope != 0) {
    return ResolveSessionTempTable(thread_scope, db_id, logical_name);
  }
  if (zero_scope_registry_ != nullptr) {
    return ResolveZeroScopeTempTable(*zero_scope_registry_, db_id,
                                     logical_name);
  }
  return ResolveSessionTempTable(0, db_id, logical_name);
}

void TransactionContext::EraseCachedRelation(std::string_view name) {
  const std::optional<std::string> resolved_temp = ResolveTempTableName(name);
  std::scoped_lock lock(cache_mutex_);
  const std::string key = AsciiToLower(name);
  tables_.erase(key);
  stats_.erase(key);
  if (resolved_temp.has_value()) {
    const std::string physical_key = AsciiToLower(*resolved_temp);
    if (physical_key != key) {
      tables_.erase(physical_key);
      stats_.erase(physical_key);
    }
  }
}

StatusOr<bool> TransactionContext::TableExists(std::string_view name) {
  const std::optional<std::string> resolved_temp = ResolveTempTableName(name);
  const std::string_view physical =
      resolved_temp.has_value() ? std::string_view(*resolved_temp) : name;
  {
    std::scoped_lock lock(cache_mutex_);
    if (tables_.contains(AsciiToLower(physical))) {
      return true;
    }
  }
  if (catalog_ == nullptr) {
    return false;
  }
  return catalog_->TableExists(*this, physical);
}

StatusOr<std::shared_ptr<Table>> TransactionContext::GetTable(
    std::string_view table_name) {
  const std::optional<std::string> resolved_temp =
      ResolveTempTableName(table_name);
  const std::string_view physical =
      resolved_temp.has_value() ? std::string_view(*resolved_temp) : table_name;
  const std::string cache_key = AsciiToLower(physical);
  {
    std::scoped_lock lock(cache_mutex_);
    auto it = tables_.find(cache_key);
    if (it != tables_.end()) {
      return it->second;
    }
  }
  if (catalog_ == nullptr) {
    return Status::kNotExists;
  }
  ASSIGN_OR_RETURN(Table, tbl, catalog_->GetTable(*this, physical));
  auto shared = std::make_shared<Table>(std::move(tbl));
  std::scoped_lock lock(cache_mutex_);
  auto result = tables_.emplace(cache_key, std::move(shared));
  return result.first->second;
}

StatusOr<std::shared_ptr<TableStatistics>> TransactionContext::GetStats(
    std::string_view table_name) {
  // Use the same resolved physical key as GetTable so callers can join the two
  // caches and physical-name DDL invalidations drop temp-table entries too.
  const std::optional<std::string> resolved_temp =
      ResolveTempTableName(table_name);
  const std::string_view physical =
      resolved_temp.has_value() ? std::string_view(*resolved_temp) : table_name;
  const std::string cache_key = AsciiToLower(physical);
  {
    std::scoped_lock lock(cache_mutex_);
    auto it = stats_.find(cache_key);
    if (it != stats_.end()) {
      return it->second;
    }
  }
  if (catalog_ == nullptr) {
    return Status::kNotExists;
  }
  const std::string& thread_cache_key = cache_key;
  constexpr size_t kMaxEntries = 256;
  struct ThreadStatsCache {
    struct Entry {
      std::shared_ptr<TableStatistics> stats;
      std::list<std::string>::iterator lru_it;
    };
    CatalogReader* owner{nullptr};
    uint64_t owner_id{0};
    uint64_t epoch{0};
    uint64_t catalog_commit_ts{0};
    uint64_t snapshot{0};
    bool tracks_commit_ts{false};
    std::list<std::string> lru;
    std::unordered_map<std::string, Entry> entries;

    void Reset(CatalogReader* new_owner, uint64_t new_owner_id,
               uint64_t new_epoch, uint64_t new_commit_ts,
               uint64_t new_snapshot, bool new_tracks_commit_ts) {
      owner = new_owner;
      owner_id = new_owner_id;
      epoch = new_epoch;
      catalog_commit_ts = new_commit_ts;
      snapshot = new_snapshot;
      tracks_commit_ts = new_tracks_commit_ts;
      entries.clear();
      lru.clear();
    }

    void Put(const std::string& key,
             const std::shared_ptr<TableStatistics>& value) {
      if (const auto it = entries.find(key); it != entries.end()) {
        it->second.stats = value;
        if (std::next(it->second.lru_it) != lru.end()) {
          lru.splice(lru.end(), lru, it->second.lru_it);
        }
        return;
      }
      while (entries.size() >= kMaxEntries && !lru.empty()) {
        entries.erase(lru.front());
        lru.pop_front();
      }
      lru.push_back(key);
      entries.emplace(key,
                      Entry{.stats = value, .lru_it = std::prev(lru.end())});
    }
  };
  thread_local ThreadStatsCache cache;
  const bool catalog_dirty = txn_.IsCatalogDirty();
  const uint64_t owner_id = catalog_->CatalogInstanceId();
  const uint64_t epoch = catalog_->CatalogEpoch();
  const uint64_t catalog_commit_ts = catalog_->LastCatalogCommitTimestamp();
  const bool tracks_commit_ts = catalog_->TracksCatalogCommitTimestamp();
  const uint64_t snapshot = txn_.SnapshotTimestamp();
  const bool cache_eligible =
      !catalog_dirty && (!tracks_commit_ts || snapshot >= catalog_commit_ts);
  auto cache_matches = [&]() noexcept {
    return cache.owner == catalog_ && cache.owner_id == owner_id &&
           cache.epoch == epoch && cache.tracks_commit_ts == tracks_commit_ts &&
           (tracks_commit_ts ? cache.catalog_commit_ts == catalog_commit_ts
                             : cache.snapshot == snapshot);
  };
  if (cache_eligible) {
    // Only clean transactions whose snapshot is at or after the latest
    // committed catalog/statistics timestamp may read or populate the
    // epoch-keyed thread-local cache (DB-07); CatalogReader mocks that do
    // not track commit timestamps stay keyed by snapshot timestamp. Bounded
    // LRU eviction prevents unbounded growth across temporary/dropped tables.
    if (!cache_matches()) {
      cache.Reset(catalog_, owner_id, epoch, catalog_commit_ts, snapshot,
                  tracks_commit_ts);
    }
    if (const auto cached = cache.entries.find(thread_cache_key);
        cached != cache.entries.end()) {
      if (std::next(cached->second.lru_it) != cache.lru.end()) {
        cache.lru.splice(cache.lru.end(), cache.lru, cached->second.lru_it);
      }
      std::scoped_lock lock(cache_mutex_);
      auto result = stats_.emplace(cache_key, cached->second.stats);
      return result.first->second;
    }
  }
  ASSIGN_OR_RETURN(TableStatistics, tbl,
                   catalog_->GetStatistics(*this, physical));
  auto shared = std::make_shared<TableStatistics>(std::move(tbl));
  if (cache_eligible && catalog_->CatalogEpoch() == epoch &&
      catalog_->LastCatalogCommitTimestamp() == catalog_commit_ts) {
    if (!cache_matches()) {
      cache.Reset(catalog_, owner_id, epoch, catalog_commit_ts, snapshot,
                  tracks_commit_ts);
    }
    cache.Put(thread_cache_key, shared);
  }
  std::scoped_lock lock(cache_mutex_);
  auto result = stats_.emplace(cache_key, std::move(shared));
  return result.first->second;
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
  o << "])";
  return o;
}
}  // namespace tinylamb
