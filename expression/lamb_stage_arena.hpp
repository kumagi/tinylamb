/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_LAMB_STAGE_ARENA_HPP
#define TINYLAMB_EXPRESSION_LAMB_STAGE_ARENA_HPP

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <span>
#include <string_view>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/query_grant.hpp"
#include "expression/data_chunk.hpp"
#include "expression/function_registry.hpp"
#include "type/numeric.hpp"

namespace tinylamb {

// One invocation owns the descriptors and their payloads through publication.
// Allocation failures stay sticky until the entire private batch is discarded.
class LambStageArena {
 public:
  LambStageArena() : LambStageArena(CurrentGrant()) {}
  explicit LambStageArena(QueryMemoryGrant* grant)
      : use_grant_(grant && !grant->Unlimited()),
        charge_(use_grant_ ? grant : nullptr, 0) {}
  LambStageArena(const LambStageArena&) = delete;
  LambStageArena& operator=(const LambStageArena&) = delete;
  ~LambStageArena() { Reset(); }

  [[nodiscard]] Status GetStatus() const { return status_; }
  void RecordFailure(StatusCode code) noexcept {
    if (status_ == StatusCode::kSuccess) status_ = code;
  }
  // No descriptor from this lane may escape. Retain a single charged slab.
  // With multiple slabs, release them together so Cursor predicts new growth
  // exactly and the grant never pays twice for a reused slab.
  void FinishLane() noexcept {
    if (status_ != StatusCode::kSuccess) return;
    if (slabs_.SlabCount() <= 1)
      slabs_.Reset();
    else
      Reset();
  }

  void Reset() noexcept {
    slabs_.Clear();
    charge_.ReleaseAll();
    if (reserved_) {
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kQuery, reserved_);
      reserved_ = 0;
    }
    status_ = StatusCode::kSuccess;
  }

  // Numeric lanes carry pointers until publication, never truncated words.
  [[nodiscard]] const Numeric128* StoreNumeric(Numeric128 value) noexcept {
    if (status_ != StatusCode::kSuccess) return nullptr;
    auto* slot = AllocateObject<Numeric128>(0);
    return slot ? std::construct_at(slot, value) : nullptr;
  }

  // Arguments are validated by LambScalar and evaluated only on demand.
  // A missing cutset differs from a supplied empty string. A successful
  // null pointer denotes SQL NULL. An empty string has a real descriptor.
  [[nodiscard]] StatusOr<const StringSlice*> TextResult(
      ScalarFunctionId id, bool bytes, std::string_view input,
      std::optional<std::string_view> second, int64_t arg,
      std::optional<int64_t> length,
      std::optional<std::string_view> replacement);

  // The caller keeps the backing frame, input column or temporary alive
  // through the last read. Only the descriptor needs new storage.
  [[nodiscard]] const StringSlice* Borrow(std::string_view text) noexcept {
    if (status_ != StatusCode::kSuccess) return nullptr;
    if (text.size() > UINT32_MAX) {
      status_ = StatusCode::kTooBigData;
      return nullptr;
    }
    auto* slice = AllocateObject<StringSlice>(0);
    if (!slice) return nullptr;
    return std::construct_at(
        slice, text.size() <= StringSlice::kInlineLimit
                   ? StringSlice::MakeInline(text)
                   : StringSlice::MakePointer(
                         text.data(), static_cast<uint32_t>(text.size())));
  }

  [[nodiscard]] const StringSlice* Concat(std::string_view lhs,
                                          std::string_view rhs) noexcept {
    if (status_ != StatusCode::kSuccess) return nullptr;
    if (lhs.size() > UINT32_MAX || rhs.size() > UINT32_MAX - lhs.size()) {
      status_ = StatusCode::kTooBigData;
      return nullptr;
    }
    return MakeSlice(lhs.size() + rhs.size(), [&](char* out) {
      if (!lhs.empty()) std::memcpy(out, lhs.data(), lhs.size());
      if (!rhs.empty()) std::memcpy(out + lhs.size(), rhs.data(), rhs.size());
    });
  }

  // E12: single-pass length sum (preserving kTooBigData) + 1 slab alloc +
  // direct writes for fused multi-argument CONCAT chains.
  [[nodiscard]] const StringSlice* ConcatMany(
      std::span<const std::string_view> parts) noexcept {
    if (status_ != StatusCode::kSuccess) return nullptr;
    size_t total = 0;
    for (std::string_view p : parts) {
      if (p.size() > UINT32_MAX || total > UINT32_MAX - p.size()) {
        status_ = StatusCode::kTooBigData;
        return nullptr;
      }
      total += p.size();
    }
    return MakeSlice(total, [&](char* out) {
      for (std::string_view p : parts) {
        if (!p.empty()) {
          std::memcpy(out, p.data(), p.size());
          out += p.size();
        }
      }
    });
  }

 private:
  template <class T>
  T* AllocateObject(size_t payload) noexcept {
    constexpr size_t overhead = sizeof(T) + alignof(T) - 1;
    if (payload > SIZE_MAX - overhead) {
      status_ = StatusCode::kTooBigData;
      return nullptr;
    }
    size_t available = overhead + payload;
    void* base = Allocate(available);
    if (!base) return nullptr;
    return static_cast<T*>(std::align(alignof(T), sizeof(T), base, available));
  }

  template <typename Fill>
  const StringSlice* MakeSlice(size_t length, Fill fill) {
    if (status_ != StatusCode::kSuccess) return nullptr;
    const bool small = length <= StringSlice::kInlineLimit;
    if (length > UINT32_MAX) {
      status_ = StatusCode::kTooBigData;
      return nullptr;
    }
    auto* slice = AllocateObject<StringSlice>(small ? 0 : length);
    if (!slice) return nullptr;
    char local[StringSlice::kInlineLimit];
    char* out =
        small ? local : reinterpret_cast<char*>(slice) + sizeof(StringSlice);
    fill(out);
    if (status_ != StatusCode::kSuccess) return nullptr;
    return std::construct_at(
        slice,
        small ? StringSlice::MakeInline({out, length})
              : StringSlice::MakePointer(out, static_cast<uint32_t>(length)));
  }

  static QueryMemoryGrant* CurrentGrant() noexcept {
    auto* scope = OocQueryScope::CurrentScope();
    return scope ? scope->Grant() : nullptr;
  }

  char* Allocate(size_t bytes) noexcept {
    const size_t growth = slabs_.Cursor().Consume(bytes);
    try {
      if (growth) {
        if (use_grant_ ? !charge_.Reserve(growth)
                       : !ProcessMemoryBudget::Global().TryReserve(growth)) {
          status_ = StatusCode::kMemoryLimitExceeded;
          return nullptr;
        }
        if (!use_grant_) reserved_ += growth;
      }
      return slabs_.Allocate(bytes);
    } catch (...) {
      // Retain the charge until Reset, just like earlier successful slabs.
      status_ = StatusCode::kMemoryLimitExceeded;
      return nullptr;
    }
  }

  bool use_grant_;
  QueryMemoryGrant::LocalBatchCache charge_;
  size_t reserved_{};
  StringArena slabs_;
  StatusCode status_{StatusCode::kSuccess};
};
}  // namespace tinylamb
#endif  // TINYLAMB_EXPRESSION_LAMB_STAGE_ARENA_HPP
