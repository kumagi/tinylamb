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

// Non-owning catalog lookup interface exposed through TransactionContext.
class CatalogReader {
 public:
  CatalogReader() noexcept : instance_id_(NextInstanceId()) {}
  virtual ~CatalogReader() = default;
  CatalogReader(const CatalogReader&) = delete;
  CatalogReader& operator=(const CatalogReader&) = delete;
  CatalogReader(CatalogReader&&) = delete;
  CatalogReader& operator=(CatalogReader&&) = delete;

  // Monotonic identity paired with raw CatalogReader* to defeat pointer reuse.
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
  [[nodiscard]] virtual uint64_t StatsPublishEpoch() const noexcept {
    return 0;
  }
  [[nodiscard]] virtual uint64_t LastStatsCommitTimestamp() const noexcept {
    return LastCatalogCommitTimestamp();
  }
  [[nodiscard]] virtual uint64_t DmlMutationEpoch() const noexcept { return 0; }
  struct PendingMutationCounts {
    uint64_t committed_mutations{0};
    uint64_t committed_deleted_mutations{0};
    bool operator==(const PendingMutationCounts&) const = default;
  };
  [[nodiscard]] virtual PendingMutationCounts TablePendingMutationCounts(
      std::string_view /*table_name*/) const {
    return {};
  }
  [[nodiscard]] virtual uint64_t TablePendingMutations(
      std::string_view table_name) const {
    return TablePendingMutationCounts(table_name).committed_mutations;
  }
  // Committed per-table layout epoch (never bumped by rolled-back DML).
  // Returns 0 when the reader does not track committed epochs (callers fall
  // back to Table::LayoutGeneration()); Database returns >= 1.
  [[nodiscard]] virtual uint64_t TableLayoutEpoch(
      page_id_t /*first_pid*/) const {
    return 0;
  }
  [[nodiscard]] virtual bool TracksCatalogCommitTimestamp() const noexcept {
    return false;
  }
  virtual void BumpCatalogEpoch() noexcept {}
  virtual void OnBulkInsertCommitted(std::string_view /*table_name*/) {}
  virtual Status RewriteSameTxnStatsLayoutGen(TransactionContext& /*context*/,
                                              std::string_view /*canonical*/,
                                              page_id_t /*first_pid*/,
                                              uint64_t /*analyzed_gen*/,
                                              uint64_t* /*published_gen_out*/) {
    return Status::kSuccess;
  }

  virtual StatusOr<bool> TableExists(TransactionContext& context,
                                     std::string_view name) {
    const auto table = GetTable(context, name);
    if (table.HasValue()) {
      return true;
    }
    return table.GetStatus() == Status::kNotExists ? StatusOr<bool>(false)
                                                   : table.GetStatus();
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
