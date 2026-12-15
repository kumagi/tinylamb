/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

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
  // Drops content latch while retaining Page ownership (IsNull() stays false).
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
