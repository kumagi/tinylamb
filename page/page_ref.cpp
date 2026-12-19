/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "page/page_ref.hpp"

#include <cstddef>
#include <cstdint>
#include <ostream>
#include <thread>
#include <vector>

#include "page/page.hpp"
#include "page/row_page.hpp"

namespace tinylamb {

namespace {

struct HeldSharedPageLatch {
  std::shared_mutex* mutex{nullptr};
  std::shared_lock<std::shared_mutex> lock;
  uint32_t refcount{0};
};

// Per-thread shared latch table so nested/overlapping shared PageRefs reuse
// one std::shared_lock safely across non-LIFO release orders.
thread_local std::vector<HeldSharedPageLatch> tls_held_shared_page_latches;

void AcquireTlsSharedPageLatch(std::shared_mutex* page_lock) {
  for (auto& entry : tls_held_shared_page_latches) {
    if (entry.mutex == page_lock) {
      ++entry.refcount;
      return;
    }
  }
  std::shared_lock<std::shared_mutex> lk(*page_lock);
  tls_held_shared_page_latches.push_back(HeldSharedPageLatch{
      .mutex = page_lock, .lock = std::move(lk), .refcount = 1U});
}

void ReleaseTlsSharedPageLatch(std::shared_mutex* page_lock) noexcept {
  for (size_t i = tls_held_shared_page_latches.size(); i > 0; --i) {
    auto& entry = tls_held_shared_page_latches[i - 1];
    if (entry.mutex == page_lock) {
      assert(entry.refcount > 0);
      if (--entry.refcount == 0) {
        entry.lock.unlock();
        tls_held_shared_page_latches.erase(
            tls_held_shared_page_latches.begin() +
            static_cast<std::ptrdiff_t>(i - 1));
      }
      return;
    }
  }
  assert(false && "PageRef shared latch released on a different thread");
}

}  // namespace

PageRef::PageRef(Page* page, std::shared_mutex* page_lock, bool shared)
    : PageRef({}, page, page_lock, shared) {}

PageRef::PageRef(std::shared_ptr<Page> owner, Page* page,
                 std::shared_mutex* page_lock, bool shared)
    : owner_(std::move(owner)), page_(page) {
  if (page_lock != nullptr) {
    if (shared) {
      if (page_ == nullptr || !page_->IsExclusivelyOwnedByCurrentThread()) {
        AcquireTlsSharedPageLatch(page_lock);
        shared_latch_mutex_ = page_lock;
      }
    } else {
      exclusive_page_lock_ = std::unique_lock<std::shared_mutex>(*page_lock);
      if (page_ != nullptr) {
        page_->SetExclusiveOwner(std::this_thread::get_id());
      }
    }
  }
}

RowPage& PageRef::GetRowPage() {
  assert(page_ != nullptr);
  return page_->body.row_page;
}

void PageRef::PageReleaseLatch() {
  if (exclusive_page_lock_.owns_lock()) {
    if (page_ != nullptr) {
      page_->ClearExclusiveOwner();
    }
    exclusive_page_lock_.unlock();
  }
  if (shared_latch_mutex_ != nullptr) {
    ReleaseTlsSharedPageLatch(shared_latch_mutex_);
    shared_latch_mutex_ = nullptr;
  }
}

void PageRef::PageUnlock() {
  PageReleaseLatch();
  page_ = nullptr;
  owner_.reset();
}

PageRef::~PageRef() {
  if (page_ != nullptr || shared_latch_mutex_ != nullptr ||
      exclusive_page_lock_.owns_lock()) {
    PageUnlock();
  }
}

std::ostream& operator<<(std::ostream& o, const PageRef& p) {
  if (p.IsNull()) {
    o << "PageRef(NULL)";
  } else {
    o << *p.page_;
  }
  return o;
}

}  // namespace tinylamb
