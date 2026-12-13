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
namespace {
thread_local const TransactionContext* tl_runtime_owner = nullptr;
thread_local relational_detail::ExecutionRuntime* tl_runtime_ptr = nullptr;
thread_local uint64_t tl_temp_table_session_scope = 0;
thread_local uint64_t tl_active_temp_table_db_id = 0;

using DbTempTableMap = std::unordered_map<uint64_t, TempTableRegistryMap>;

// Thread-local fallback registry for legacy tests that do not assign a
// non-zero session scope (session_id == 0).
DbTempTableMap& ThreadLocalZeroScopeRegistries() {
  static thread_local DbTempTableMap registries;
  return registries;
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

std::optional<std::string> ResolveSessionTempTableForScope(
    uint64_t session_scope, uint64_t db_instance_id,
    std::string_view logical_name) {
  if (session_scope == 0) {
    const auto& reg_map = ThreadLocalZeroScopeRegistries();
    const auto db_it = reg_map.find(db_instance_id);
    if (db_it == reg_map.end() || db_it->second.empty()) {
      return std::nullopt;
    }
    const auto it = db_it->second.find(AsciiToLower(logical_name));
    if (it == db_it->second.end()) {
      return std::nullopt;
    }
    return it->second;
  }
  auto& shared = SharedSessionRegistries();
  std::shared_lock lk(shared.mu);
  const auto sess_it = shared.by_session.find(session_scope);
  if (sess_it == shared.by_session.end() || sess_it->second == nullptr) {
    return std::nullopt;
  }
  const auto db_it = sess_it->second->find(db_instance_id);
  if (db_it == sess_it->second->end() || db_it->second.empty()) {
    return std::nullopt;
  }
  const auto it = db_it->second.find(AsciiToLower(logical_name));
  if (it == db_it->second.end()) {
    return std::nullopt;
  }
  return it->second;
}
}  // namespace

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
    return ThreadLocalZeroScopeRegistries()[db_instance_id];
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
    const auto& all = ThreadLocalZeroScopeRegistries();
    const auto db_it = all.find(db_instance_id);
    if (db_it == all.end()) {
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

std::optional<std::string> ResolveSessionTempTable(
    uint64_t db_instance_id, std::string_view logical_name) {
  return ResolveSessionTempTableForScope(tl_temp_table_session_scope,
                                         db_instance_id, logical_name);
}

bool HasAnySessionTempTables() noexcept {
  const uint64_t scope = tl_temp_table_session_scope;
  if (scope == 0) {
    const auto& all = ThreadLocalZeroScopeRegistries();
    return std::ranges::any_of(
        all, [](const auto& entry) { return !entry.second.empty(); });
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
    auto& all = ThreadLocalZeroScopeRegistries();
    const auto db_it = all.find(db_instance_id);
    if (db_it == all.end()) {
      return physical_names;
    }
    physical_names.reserve(db_it->second.size());
    for (const auto& [logical, physical] : db_it->second) {
      (void)logical;
      physical_names.push_back(physical);
    }
    all.erase(db_it);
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
    ThreadLocalZeroScopeRegistries().clear();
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

void TransactionContext::EraseCachedRelation(std::string_view name) {
  std::optional<std::string> resolved_temp;
  if (catalog_ != nullptr) {
    const uint64_t scope = temp_session_scope_ != 0 ? temp_session_scope_
                                                    : TempTableSessionScope();
    resolved_temp = ResolveSessionTempTableForScope(
        scope, catalog_->CatalogInstanceId(), name);
  }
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
  std::optional<std::string> resolved_temp;
  if (catalog_ != nullptr) {
    const uint64_t scope = temp_session_scope_ != 0 ? temp_session_scope_
                                                    : TempTableSessionScope();
    resolved_temp = ResolveSessionTempTableForScope(
        scope, catalog_->CatalogInstanceId(), name);
  }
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
  std::optional<std::string> resolved_temp;
  if (catalog_ != nullptr) {
    const uint64_t scope = temp_session_scope_ != 0 ? temp_session_scope_
                                                    : TempTableSessionScope();
    resolved_temp = ResolveSessionTempTableForScope(
        scope, catalog_->CatalogInstanceId(), table_name);
  }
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
  std::optional<std::string> resolved_temp;
  if (catalog_ != nullptr) {
    const uint64_t scope = temp_session_scope_ != 0 ? temp_session_scope_
                                                    : TempTableSessionScope();
    resolved_temp = ResolveSessionTempTableForScope(
        scope, catalog_->CatalogInstanceId(), table_name);
  }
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
  struct ThreadStatsCache {
    CatalogReader* owner{nullptr};
    uint64_t owner_id{0};
    uint64_t epoch{0};
    uint64_t snapshot{0};
    std::unordered_map<std::string, std::shared_ptr<TableStatistics>> entries;
  };
  thread_local ThreadStatsCache cache;
  const bool catalog_dirty = txn_.IsCatalogDirty();
  if (!catalog_dirty) {
    const uint64_t owner_id = catalog_->CatalogInstanceId();
    const uint64_t epoch = catalog_->CatalogEpoch();
    const uint64_t snapshot = txn_.SnapshotTimestamp();
    // The live epoch can advance while this transaction still sees older
    // catalog rows. Cache each read under the catalog instance identity and
    // snapshot that produced it so address reuse across destroyed catalogs
    // cannot serve stale entries.
    if (cache.owner != catalog_ || cache.owner_id != owner_id ||
        cache.epoch != epoch || cache.snapshot != snapshot) {
      cache.owner = catalog_;
      cache.owner_id = owner_id;
      cache.epoch = epoch;
      cache.snapshot = snapshot;
      cache.entries.clear();
    }
    if (const auto cached = cache.entries.find(thread_cache_key);
        cached != cache.entries.end()) {
      std::scoped_lock lock(cache_mutex_);
      auto result = stats_.emplace(cache_key, cached->second);
      return result.first->second;
    }
  }
  ASSIGN_OR_RETURN(TableStatistics, tbl,
                   catalog_->GetStatistics(*this, physical));
  auto shared = std::make_shared<TableStatistics>(std::move(tbl));
  if (!catalog_dirty) {
    cache.entries.emplace(thread_cache_key, shared);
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
