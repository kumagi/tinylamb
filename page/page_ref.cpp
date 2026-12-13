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

// Track shared page latches held on the current thread so nested or
// overlapping shared PageRefs for the same page reuse one underlying
// std::shared_lock rather than recursively calling lock_shared() on the same
// std::shared_mutex (UB in C++ and a fatal CHECK in TSan's deadlock detector).
// Storing the shared_lock in TLS also keeps the latch held until the last
// overlapping PageRef releases it even on non-LIFO release order.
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
  // Shared page latches are thread-affine and tracked in the acquiring
  // thread's TLS. Reaching here means a latched shared PageRef was released or
  // destroyed on a different thread than the one that acquired it.
  assert(false && "PageRef shared latch released on non-acquiring thread");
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
      assert(page_->IsExclusivelyOwnedByCurrentThread() &&
             "PageRef exclusive latch released on non-acquiring thread");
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
