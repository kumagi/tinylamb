/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_JOIN_DRIVER_FILTER_HPP
#define TINYLAMB_EXECUTOR_DETAIL_JOIN_DRIVER_FILTER_HPP

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <new>
#include <span>
#include <utility>
#include <vector>

#include "common/runtime_filter.hpp"
#include "executor/detail/relation.hpp"

namespace tinylamb::relational_detail {

// Above the tracked-key limit, feed every key directly into a fixed-size
// Bloom filter. A truncated key list would incorrectly reject matching rows.
// The actual join still checks equality for every surviving candidate.
class JoinDriverFilterBuilder {
 public:
  [[nodiscard]] bool Reserve(size_t rows) try {
    constexpr size_t limit = RuntimeFilterBuilder::kMaxJoinTrackedKeys;
    if (rows <= limit) {
      tracked_.Reserve(rows);
      return true;
    }
    const size_t words = BlockedBloomRuntimeFilter::WordsForKeys(limit);
    charge_ = TryReserveQueryMemory(words * sizeof(uint64_t));
    if (!charge_) {
      return false;
    }
    blocks_.resize(words);
    return true;
  } catch (const std::bad_alloc&) {
    return false;
  }

  void ObserveNull() { tracked_.ObserveNull(); }
  [[nodiscard]] bool saw_null() const { return tracked_.saw_null(); }

  void Observe(int64_t key) {
    if (blocks_.empty()) {
      tracked_.Observe(key);
      return;
    }
    const uint64_t z = BlockedBloomRuntimeFilter::MixKey(key);
    blocks_[(z >> 32U) & (blocks_.size() - 1)] |=
        BlockedBloomRuntimeFilter::WordMask(z);
    low_ = std::min(low_, key);
    high_ = std::max(high_, key);
    ++keys_;
  }

  void Observe(std::span<const int64_t> keys) {
    if (blocks_.empty()) {
      tracked_.Observe(keys);
      return;
    }
    for (const int64_t key : keys) {
      Observe(key);
    }
  }

  [[nodiscard]] std::shared_ptr<const RuntimeFilterGroup> Finish() try {
    if (blocks_.empty()) {
      return tracked_.overflowed() ? nullptr : tracked_.Build(false, 65536);
    }
    if (keys_ == 0) {
      return nullptr;
    }
    std::vector<std::unique_ptr<RuntimeFilter>> parts;
    parts.push_back(std::make_unique<MinMaxRuntimeFilter>(low_, high_, keys_));
    parts.push_back(
        std::make_unique<BlockedBloomRuntimeFilter>(std::move(blocks_), keys_));
    // The scan may retain the filter after the driver cache is invalidated.
    struct Owner {
      Owner(std::shared_ptr<QueryMemoryCharge> reservation,
            std::vector<std::unique_ptr<RuntimeFilter>> filters)
          : charge(std::move(reservation)), group(std::move(filters)) {}
      std::shared_ptr<QueryMemoryCharge> charge;
      RuntimeFilterGroup group;
    };
    auto owner = std::make_shared<Owner>(std::move(charge_), std::move(parts));
    return {owner, &owner->group};
  } catch (const std::bad_alloc&) {
    return nullptr;
  }

 private:
  RuntimeFilterBuilder tracked_{RuntimeFilterBuilder::kMaxJoinTrackedKeys};
  std::shared_ptr<QueryMemoryCharge> charge_;
  std::vector<uint64_t> blocks_;
  int64_t low_{std::numeric_limits<int64_t>::max()};
  int64_t high_{std::numeric_limits<int64_t>::min()};
  size_t keys_{0};
};

}  // namespace tinylamb::relational_detail
#endif  // TINYLAMB_EXECUTOR_DETAIL_JOIN_DRIVER_FILTER_HPP
