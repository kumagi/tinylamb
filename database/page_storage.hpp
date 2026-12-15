/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PAGE_STORAGE_HPP
#define TINYLAMB_PAGE_STORAGE_HPP

#include "database/transaction_context.hpp"
#include "page/page_manager.hpp"
#include "recovery/checkpoint_manager.hpp"
#include "recovery/logger.hpp"
#include "recovery/recovery_manager.hpp"
#include "transaction/transaction_manager.hpp"

namespace tinylamb {

// NOLINTNEXTLINE(clang-analyzer-optin.performance.Padding)
class PageStorage {
 public:
  static StatusOr<std::unique_ptr<PageStorage>> Create(
      std::string_view dbname, size_t wal_sync_ms = 1,
      bool preallocate_new_wal = false);
  PageStorage(const PageStorage&) = delete;
  PageStorage& operator=(const PageStorage&) = delete;
  PageStorage(PageStorage&&) = delete;
  PageStorage& operator=(PageStorage&&) = delete;
  ~PageStorage() = default;

  Transaction Begin();
  Transaction BeginReadOnly();
  [[nodiscard]] std::string DBName() const;
  [[nodiscard]] std::string LogName() const;
  [[nodiscard]] std::string MasterRecordName() const;
  [[nodiscard]] lsn_t RecoveredWalEndLSN() const noexcept {
    return recovered_wal_end_lsn_;
  }
  [[nodiscard]] bool SnapshotWasCurrentAtOpen() const noexcept {
    return snapshot_was_current_at_open_;
  }

  // Stops the checkpoint worker and drops all in-memory pages without flushing;
  // callers must destroy this PageStorage and reopen via Create() to recover.
  void DiscardAllUpdates();

  friend std::ostream& operator<<(std::ostream& o, const PageStorage& ps);

 private:
  friend class Database;

  PageStorage(std::string_view dbname, std::unique_ptr<Logger> logger,
              std::unique_ptr<PageManager> pm,
              std::unique_ptr<RecoveryManager> rm,
              std::unique_ptr<TransactionManager> tm,
              std::unique_ptr<CheckpointManager> cm);

  std::string dbname_;
  // Load-bearing member order (destroyed in reverse):
  // - logger_ precedes rm_ (WAL must exist before RecoveryManager replays it).
  // - cm_ is LAST so ~CheckpointManager() joins its worker before
  // tm_/pm_/logger_ die.
  std::unique_ptr<Logger> logger_;
  std::unique_ptr<PageManager> pm_;
  std::unique_ptr<RecoveryManager> rm_;
  std::unique_ptr<TransactionManager> tm_;
  std::unique_ptr<CheckpointManager> cm_;
  lsn_t recovered_wal_end_lsn_{0};
  bool snapshot_was_current_at_open_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_PAGE_STORAGE_HPP
