/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_DATABASE_CATALOG_READER_HPP
#define TINYLAMB_DATABASE_CATALOG_READER_HPP

#include <atomic>
#include <cstdint>
#include <memory>
#include <string_view>

#include "common/status_or.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/function.hpp"

namespace tinylamb {

class TransactionContext;

// Catalog operations available through TransactionContext: table and
// statistics lookup, function registration, and cache invalidation. Table
// DDL, recovery, filesystem access, and database lifecycle live on Database.
// This interface owns no resources.
class CatalogReader {
 public:
  CatalogReader() noexcept : instance_id_(NextInstanceId()) {}
  virtual ~CatalogReader() = default;
  CatalogReader(const CatalogReader&) = delete;
  CatalogReader& operator=(const CatalogReader&) = delete;
  CatalogReader(CatalogReader&&) = delete;
  CatalogReader& operator=(CatalogReader&&) = delete;

  // Monotonic per-instance identity used to key caches alongside raw
  // CatalogReader* pointers so address reuse across destroyed catalogs cannot
  // serve stale entries.
  [[nodiscard]] uint64_t CatalogInstanceId() const noexcept {
    return instance_id_;
  }
  [[nodiscard]] std::weak_ptr<const uint8_t> AliveToken() const noexcept {
    return alive_token_;
  }

  [[nodiscard]] virtual uint64_t CatalogEpoch() const noexcept = 0;

  [[nodiscard]] virtual uint64_t LastCatalogCommitTimestamp() const noexcept {
    return 0;
  }

  // True when LastCatalogCommitTimestamp() monotonically tracks every
  // committed catalog/statistics mutation (enabling cross-snapshot sharing in
  // ThreadStatsCache when SnapshotTimestamp() >= LastCatalogCommitTimestamp()).
  [[nodiscard]] virtual bool TracksCatalogCommitTimestamp() const noexcept {
    return false;
  }

  // Invalidates caches stamped at the current schema epoch (T485). Only
  // readers that own a schema epoch implement this; the default is a no-op.
  virtual void BumpCatalogEpoch() noexcept {}

  virtual StatusOr<bool> TableExists(TransactionContext& context,
                                     std::string_view name) {
    const auto table = GetTable(context, name);
    if (table.HasValue()) {
      return true;
    }
    if (table.GetStatus() == Status::kNotExists) {
      return false;
    }
    return table.GetStatus();
  }
  virtual StatusOr<Table> GetTable(TransactionContext& context,
                                   std::string_view name) = 0;
  virtual StatusOr<TableStatistics> GetStatistics(TransactionContext& context,
                                                  std::string_view name) = 0;
  virtual StatusOr<Function> GetOrAddFunction(TransactionContext& context,
                                              std::string_view name,
                                              int argument_count) = 0;

 private:
  static uint64_t NextInstanceId() noexcept {
    static std::atomic<uint64_t> next_id{1};
    return next_id.fetch_add(1, std::memory_order_relaxed);
  }
  static std::shared_ptr<const uint8_t> MakeAliveToken() noexcept {
    try {
      return std::make_shared<const uint8_t>(0);
    } catch (...) {
      return {};
    }
  }

  uint64_t instance_id_;
  std::shared_ptr<const uint8_t> alive_token_{MakeAliveToken()};
};

}  // namespace tinylamb

#endif  // TINYLAMB_DATABASE_CATALOG_READER_HPP
