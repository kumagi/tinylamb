#pragma once

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>

#include "common/scope_exit.hpp"

namespace distcomp {
struct JobResult {
  std::string response;
  bool cacheable = true;
};
// Bounded LRU + in-flight deduplication cache keyed by 64-bit job_id.
class JobDedupCache {
 public:
  static constexpr size_t kDefaultMaxEntries = 256;
  static constexpr size_t kDefaultMaxBytes = size_t{256} << 20;
  explicit JobDedupCache(size_t max_entries = kDefaultMaxEntries,
                         size_t max_bytes = kDefaultMaxBytes)
      : max_entries_(max_entries), max_bytes_(max_bytes) {}
  template <typename Fn>
  std::optional<std::string> ExecuteOrJoin(uint64_t job_id, Fn&& execute_fn) {
    std::shared_ptr<InFlight> entry;
    bool leader = false;
    {
      std::scoped_lock l(m_);
      if (auto it = completed_.find(job_id); it != completed_.end()) {
        lru_.splice(lru_.begin(), lru_, it->second);
        return it->second->second;
      }
      auto& slot = in_flight_[job_id];
      if (!slot) {
        slot = std::make_shared<InFlight>();
        leader = true;
      }
      entry = slot;
    }
    if (!leader) {
      std::unique_lock l(m_);
      entry->cv.wait(l, [&] { return entry->done; });
      return entry->ok ? std::optional(entry->response) : std::nullopt;
    }
    tinylamb::ScopeExit finish([&] {
      {
        std::scoped_lock l(m_);
        entry->done = true;
        in_flight_.erase(job_id);
      }
      entry->cv.notify_all();
    });
    std::optional<JobResult> res = execute_fn();
    if (!res) {
      return std::nullopt;
    }
    {
      std::scoped_lock l(m_);
      if (res->cacheable) {
        InsertLocked(job_id, res->response);
      }
      entry->response = res->response;
      entry->ok = true;
    }
    return std::move(res->response);
  }
  size_t CachedCount() const {
    std::scoped_lock l(m_);
    return completed_.size();
  }
  size_t CachedBytes() const {
    std::scoped_lock l(m_);
    return bytes_;
  }
  size_t InFlightCount() const {
    std::scoped_lock l(m_);
    return in_flight_.size();
  }

 private:
  using Entry = std::pair<uint64_t, std::string>;
  struct InFlight {
    std::condition_variable cv;
    bool done = false, ok = false;
    std::string response;
  };

  void InsertLocked(uint64_t job_id, const std::string& resp) {
    if (max_entries_ == 0 || resp.size() > max_bytes_) {
      return;
    }
    auto drop = [&](std::list<Entry>::iterator it) {
      bytes_ -= it->second.size();
      completed_.erase(it->first);
      lru_.erase(it);
    };
    if (auto it = completed_.find(job_id); it != completed_.end()) {
      drop(it->second);
    }
    while (!lru_.empty() && (completed_.size() >= max_entries_ ||
                             bytes_ > max_bytes_ - resp.size())) {
      drop(std::prev(lru_.end()));
    }
    lru_.emplace_front(job_id, resp);
    completed_.emplace(job_id, lru_.begin());
    bytes_ += resp.size();
  }
  size_t max_entries_, max_bytes_, bytes_ = 0;
  mutable std::mutex m_;
  std::unordered_map<uint64_t, std::shared_ptr<InFlight>> in_flight_;
  std::list<Entry> lru_;
  std::unordered_map<uint64_t, std::list<Entry>::iterator> completed_;
};
}  // namespace distcomp
