/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PAGE_HPP
#define TINYLAMB_PAGE_HPP

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <ostream>
#include <shared_mutex>
#include <string_view>
#include <thread>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "page/page_type.hpp"
#include "page/row_page.hpp"

namespace tinylamb {

class Transaction;

// Logical row block container (unbounded in-memory/LSM block).
class Page {
 public:
  Page(page_id_t pid, PageType type) { PageInit(pid, type); }
  Page() = default;

  void PageInit(page_id_t pid, PageType type) {
    type_.store(type, std::memory_order_release);
    page_id_ = pid;
    page_lsn_ = 0;
    recovery_lsn_ = 0;
    evicted_.store(false, std::memory_order_release);
    referenced_.store(false, std::memory_order_relaxed);
    // Must not inherit stale eviction/latch state. Keep accounted_*_bytes_
    // (managed by PageManager's ledger).
    ClearExclusiveOwner();
    in_eviction_queue_ = false;
    body.row_page.Initialize();
  }

  StatusOr<std::string_view> Read(Transaction& txn, slot_t slot,
                                  bool resolve_head = true) const {
    return body.row_page.Read(page_id_, txn, slot, resolve_head);
  }
  StatusOr<slot_t> Insert(Transaction& txn, std::string_view record) {
    return body.row_page.Insert(page_id_, txn, record);
  }
  Status Update(Transaction& txn, slot_t slot, std::string_view record) {
    return body.row_page.Update(page_id_, txn, slot, record);
  }
  Status Delete(Transaction& txn, slot_t slot) {
    return body.row_page.Delete(page_id_, txn, slot);
  }

  [[nodiscard]] slot_t RowCount() const { return body.row_page.RowCount(); }

  Status SetNextPage(Transaction& txn, page_id_t next) {
    return body.row_page.SetNextPage(page_id_, txn, next);
  }
  Status SetPrevPage(Transaction& txn, page_id_t prev) {
    return body.row_page.SetPrevPage(page_id_, txn, prev);
  }

  [[nodiscard]] PageType Type() const {
    return type_.load(std::memory_order_acquire);
  }
  [[nodiscard]] page_id_t PageID() const { return page_id_; }
  [[nodiscard]] lsn_t PageLSN() const { return page_lsn_; }
  // Caller must hold PageRef latch while using setters.
  void SetPageLSN(lsn_t new_lsn) { page_lsn_ = new_lsn; }
  void SetRecLSN(lsn_t new_lsn) {
    recovery_lsn_ =
        recovery_lsn_ == 0 ? new_lsn : std::min(recovery_lsn_, new_lsn);
  }
  [[nodiscard]] bool IsValid() const { return Type() == PageType::kRowPage; }
  [[nodiscard]] std::shared_mutex* Latch() const { return &latch_; }
  void SetExclusiveOwner(std::thread::id id) const {
    exclusive_owner_.store(id, std::memory_order_release);
  }
  void ClearExclusiveOwner() const {
    exclusive_owner_.store(std::thread::id{}, std::memory_order_release);
  }
  [[nodiscard]] bool IsExclusivelyOwnedByCurrentThread() const {
    return exclusive_owner_.load(std::memory_order_acquire) ==
           std::this_thread::get_id();
  }

  void Dump(std::ostream& o, int indent = 0) const;
  friend std::ostream& operator<<(std::ostream& o, const Page& p) {
    p.Dump(o, 0);
    return o;
  }

  [[nodiscard]] bool IsEvicted() const noexcept {
    return evicted_.load(std::memory_order_acquire);
  }
  void SetEvicted(bool evicted) noexcept {
    evicted_.store(evicted, std::memory_order_release);
  }
  void MarkReferenced() noexcept {
    if (!referenced_.load(std::memory_order_relaxed)) {
      referenced_.store(true, std::memory_order_relaxed);
    }
  }
  bool TakeReferenced() noexcept {
    return referenced_.exchange(false, std::memory_order_relaxed);
  }

  std::atomic<PageType> type_{PageType::kUnknown};
  page_id_t page_id_{0};
  lsn_t page_lsn_{0};
  lsn_t recovery_lsn_{0};
  size_t accounted_bytes_{0};
  size_t accounted_emergency_bytes_{0};
  size_t accounted_untracked_bytes_{0};
  bool in_eviction_queue_{false};

  struct Body {
    RowPage row_page;
  } body;

 private:
  mutable std::shared_mutex latch_;
  mutable std::atomic<std::thread::id> exclusive_owner_{};
  std::atomic<bool> evicted_{false};
  std::atomic<bool> referenced_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_PAGE_HPP
