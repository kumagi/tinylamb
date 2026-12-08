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

namespace distcomp {

struct JobResult {
  std::string response;
  bool cacheable = true;
};

// Bounded LRU + in-flight deduplication cache keyed by 64-bit job_id.
//
// When a coordinator retries an ambiguous send/recv failure over a fresh TCP
// connection with the same job_id:
// - If the job is still running, the retry waits for the in-flight execution
//   and receives its response once it finishes.
// - If the job already completed and is still in the bounded LRU cache, the
//   cached response is replayed immediately without re-executing the compiler.
class JobDedupCache {
 public:
  static constexpr size_t kDefaultMaxEntries = 256;
  static constexpr size_t kDefaultMaxBytes = size_t{256} << 20;  // 256 MiB

  explicit JobDedupCache(size_t max_entries = kDefaultMaxEntries,
                         size_t max_bytes = kDefaultMaxBytes)
      : max_entries_(max_entries), max_bytes_(max_bytes) {}

  template <typename Fn>
  std::optional<std::string> ExecuteOrJoin(uint64_t job_id, Fn&& execute_fn) {
    std::shared_ptr<InFlightEntry> entry;
    bool is_leader = false;
    {
      std::scoped_lock lk(mu_);
      auto cit = completed_map_.find(job_id);
      if (cit != completed_map_.end()) {
        lru_list_.splice(lru_list_.begin(), lru_list_, cit->second);
        return cit->second->response;
      }
      auto iit = in_flight_.find(job_id);
      if (iit != in_flight_.end()) {
        entry = iit->second;
      } else {
        entry = std::make_shared<InFlightEntry>();
        in_flight_.emplace(job_id, entry);
        is_leader = true;
      }
    }

    if (!is_leader) {
      std::unique_lock lk(mu_);
      entry->cv.wait(lk, [&] { return entry->done; });
      if (!entry->has_response) {
        return std::nullopt;
      }
      return entry->response;
    }

    struct InFlightCleanup {
      JobDedupCache* cache;
      uint64_t id;
      std::shared_ptr<InFlightEntry> entry;
      bool committed = false;
      ~InFlightCleanup() {
        if (!committed) {
          {
            std::scoped_lock lk(cache->mu_);
            entry->has_response = false;
            entry->done = true;
            cache->in_flight_.erase(id);
          }
          entry->cv.notify_all();
        }
      }
    } cleanup{this, job_id, entry, false};

    std::optional<JobResult> result = execute_fn();
    if (!result.has_value()) {
      return std::nullopt;
    }

    {
      std::scoped_lock lk(mu_);
      entry->response = result->response;
      entry->has_response = true;
      entry->done = true;
      in_flight_.erase(job_id);
      if (result->cacheable) {
        InsertCompletedLocked(job_id, result->response);
      }
      cleanup.committed = true;
    }
    entry->cv.notify_all();
    return std::move(result->response);
  }

  [[nodiscard]] size_t CachedCount() const {
    std::scoped_lock lk(mu_);
    return completed_map_.size();
  }

  [[nodiscard]] size_t CachedBytes() const {
    std::scoped_lock lk(mu_);
    return current_bytes_;
  }

  [[nodiscard]] size_t InFlightCount() const {
    std::scoped_lock lk(mu_);
    return in_flight_.size();
  }

 private:
  struct InFlightEntry {
    std::condition_variable cv;
    bool done = false;
    bool has_response = false;
    std::string response;
  };

  struct CompletedEntry {
    uint64_t job_id = 0;
    std::string response;
  };

  void InsertCompletedLocked(uint64_t job_id, const std::string& response) {
    if (max_entries_ == 0 || response.size() > max_bytes_) {
      return;
    }
    auto existing = completed_map_.find(job_id);
    if (existing != completed_map_.end()) {
      current_bytes_ -= existing->second->response.size();
      lru_list_.erase(existing->second);
      completed_map_.erase(existing);
    }
    while (!lru_list_.empty() &&
           (completed_map_.size() >= max_entries_ ||
            current_bytes_ > max_bytes_ - response.size())) {
      const auto& back = lru_list_.back();
      current_bytes_ -= back.response.size();
      completed_map_.erase(back.job_id);
      lru_list_.pop_back();
    }
    lru_list_.push_front(
        CompletedEntry{.job_id = job_id, .response = response});
    completed_map_.emplace(job_id, lru_list_.begin());
    current_bytes_ += response.size();
  }

  size_t max_entries_;
  size_t max_bytes_;
  mutable std::mutex mu_;
  std::unordered_map<uint64_t, std::shared_ptr<InFlightEntry>> in_flight_;
  std::list<CompletedEntry> lru_list_;
  std::unordered_map<uint64_t, std::list<CompletedEntry>::iterator>
      completed_map_;
  size_t current_bytes_ = 0;
};

}  // namespace distcomp
