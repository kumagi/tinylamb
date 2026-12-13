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

#ifndef TINYLAMB_PAGE_REF_HPP
#define TINYLAMB_PAGE_REF_HPP

#include <cassert>
#include <memory>
#include <mutex>
#include <ostream>
#include <shared_mutex>
#include <utility>

namespace tinylamb {

class Page;
class RowPage;
class PageManager;

// Move-only RAII page latch and ownership guard.
// Thread-affinity contract: a latched PageRef (shared or exclusive) MUST be
// unlocked/destroyed on the same thread that acquired its latch. Shared latches
// are reference-counted in thread-local storage to support re-entrant shared
// PageRefs on the same thread, and std::shared_mutex requires unlocking on the
// acquiring thread. Do not transfer a latched PageRef across threads.
class PageRef final {
 private:
  PageRef(Page* page, std::shared_mutex* page_lock, bool shared);
  PageRef(std::shared_ptr<Page> owner, Page* page, std::shared_mutex* page_lock,
          bool shared);

  PageRef() = default;

 public:
  Page& operator*() {
    assert(page_ != nullptr);
    return *page_;
  }
  const Page& operator*() const {
    assert(page_ != nullptr);
    return *page_;
  }
  Page* operator->() {
    assert(page_ != nullptr);
    return page_;
  }
  const Page* operator->() const {
    assert(page_ != nullptr);
    return page_;
  }

  void PageUnlock();
  // Drop the content latch but keep the owning shared_ptr and the page
  // pointer alive. Use when a callee must receive the raw Page* after the
  // latch is released (e.g. DestroyPage takes blocks_mu_ and must not run
  // under a page latch): PageUnlock() drops the owner and would leave the
  // pointer dangling. IsNull() and get() still report the page after this
  // call; they do not indicate whether its content latch is held. Use
  // PageUnlock() when the PageRef should also stop retaining the page.
  void PageReleaseLatch();
  RowPage& GetRowPage();
  [[nodiscard]] bool IsNull() const { return page_ == nullptr; }
  Page* get() { return page_; }
  [[nodiscard]] const Page* get() const { return page_; }

  ~PageRef();

  PageRef(const PageRef&) = delete;
  PageRef(PageRef&& o) noexcept
      : owner_(std::move(o.owner_)),
        page_(std::exchange(o.page_, nullptr)),
        exclusive_page_lock_(std::move(o.exclusive_page_lock_)),
        shared_latch_mutex_(std::exchange(o.shared_latch_mutex_, nullptr)) {}
  PageRef& operator=(const PageRef&) = delete;
  PageRef& operator=(PageRef&& o) noexcept {
    if (this != &o) {
      if (page_ != nullptr || shared_latch_mutex_ != nullptr ||
          exclusive_page_lock_.owns_lock()) {
        PageUnlock();
      }
      owner_ = std::move(o.owner_);
      page_ = std::exchange(o.page_, nullptr);
      exclusive_page_lock_ = std::move(o.exclusive_page_lock_);
      shared_latch_mutex_ = std::exchange(o.shared_latch_mutex_, nullptr);
    }
    return *this;
  }
  bool operator==(const PageRef& r) const { return page_ == r.page_; }
  [[nodiscard]] bool IsValid() const { return page_ != nullptr; }
  bool operator!=(const PageRef& r) const { return !operator==(r); }
  friend std::ostream& operator<<(std::ostream& o, const PageRef& p);

 private:
  friend class PageManager;
  std::shared_ptr<Page> owner_;
  Page* page_{nullptr};
  std::unique_lock<std::shared_mutex> exclusive_page_lock_;
  std::shared_mutex* shared_latch_mutex_{nullptr};
};

}  // namespace tinylamb

#endif  // TINYLAMB_PAGE_REF_HPP
