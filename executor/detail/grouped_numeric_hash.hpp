/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_GROUPED_NUMERIC_HASH_HPP
#define TINYLAMB_EXECUTOR_DETAIL_GROUPED_NUMERIC_HASH_HPP

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <span>
#include <string_view>
#include <vector>

#include "executor/detail/grouped_output_sink.hpp"
#include "executor/detail/relation.hpp"

namespace tinylamb::relational_detail {

// Retained grouped build tuples, populated directly by grouped-output pushes.
// Group indices are published incrementally as rows are pushed. Supports signed
// INT64, DATE, and binary-collated VARCHAR equality keys (plus numeric/DATE/
// binary-VARCHAR payloads); all other key domains decline the enclosing fast
// path rather than approximate SQL equality.
class GroupedNumericHash {
 public:
  static constexpr size_t kMaxKeys = 8;

  struct Cell {
    uint64_t bits{0};
    const char* str_data{nullptr};
    uint32_t str_size{0};
    ValueType type{ValueType::kNull};
    bool is_unsigned{false};
    uint8_t collation{0};

    [[nodiscard]] std::string_view StringView() const noexcept {
      return str_data != nullptr ? std::string_view(str_data, str_size)
                                 : std::string_view{};
    }

    [[nodiscard]] Value Get() const {
      if (type == ValueType::kNull) {
        return {};
      }
      if (type == ValueType::kDouble) {
        return Value(std::bit_cast<double>(bits));
      }
      if (type == ValueType::kDate) {
        return Value::DateFromDays(std::bit_cast<int64_t>(bits));
      }
      if (type == ValueType::kVarChar) {
        Value value;
        value.CopyFromStringView(StringView());
        if (collation != 0) {
          value.SetCollation(collation);
        }
        return value;
      }
      Value value(std::bit_cast<int64_t>(bits));
      if (is_unsigned) {
        value.SetUnsigned();
      }
      return value;
    }
  };
  static constexpr uint32_t kEnd = std::numeric_limits<uint32_t>::max();

  static bool IsSupportedKeyValue(const Value& v) noexcept {
    if (v.type == ValueType::kInt64) {
      return !v.IsUnsigned();
    }
    if (v.type == ValueType::kDate) {
      return true;
    }
    if (v.type == ValueType::kVarChar) {
      return !v.IsCaseInsensitive() && !v.IsInterval();
    }
    return false;
  }

  static bool IsSupportedPayloadValue(const Value& v) noexcept {
    if (v.IsNull() || v.type == ValueType::kInt64 ||
        v.type == ValueType::kDouble || v.type == ValueType::kDate) {
      return true;
    }
    if (v.type == ValueType::kVarChar) {
      return !v.IsCaseInsensitive() && !v.IsInterval();
    }
    return false;
  }

  explicit GroupedNumericHash(std::vector<size_t> keys,
                              bool track_matches = false)
      : keys_(std::move(keys)), track_matches_(track_matches) {}

  GroupedOutputSink Sink() {
    return {
        .begin = [this](const Schema& schema, size_t rows,
                        size_t workers) -> StatusOr<bool> {
          try {
            return Begin(schema, rows, workers);
          } catch (const std::bad_alloc&) {
            return Status::kNoSpace;
          }
        },
        .push =
            [this](size_t worker, size_t first, std::span<const Value> cells) {
              return Push(worker, first, cells);
            }};
  }

  [[nodiscard]] bool Supported() const {
    return supported_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] const Schema& OutputSchema() const { return schema_; }
  [[nodiscard]] size_t Width() const { return width_; }
  [[nodiscard]] size_t Size() const { return next_.size(); }
  [[nodiscard]] bool TrackMatches() const { return track_matches_; }
  [[nodiscard]] bool IsMatched(size_t row_index) const {
    return row_index < matched_.size() &&
           std::atomic_ref<uint8_t>(matched_[row_index])
                   .load(std::memory_order_acquire) != 0;
  }
  [[nodiscard]] std::span<const Cell> RowCells(size_t row_index) const {
    return {cells_.data() + (row_index * width_), width_};
  }
  [[nodiscard]] const std::vector<size_t>& KeyColumns() const { return keys_; }

  // Called after all build writers finish; excludes keys that cannot match.
  template <typename Fn>
  void ForEachKey(Fn&& consume) const {
    if (!Supported() || keys_.size() > kMaxKeys) {
      return;
    }
    std::array<int64_t, kMaxKeys> key{};
    for (size_t r = 0; r < Size(); ++r) {
      bool valid = true;
      for (size_t k = 0; k < keys_.size(); ++k) {
        const Cell& cell = cells_[(r * width_) + keys_[k]];
        valid &= cell.type == ValueType::kInt64 && !cell.is_unsigned;
        key[k] = std::bit_cast<int64_t>(cell.bits);
      }
      if (valid) {
        consume(std::span<const int64_t>(key).first(keys_.size()));
      }
    }
  }

  // Typed key iterator over signed INT64, DATE, and binary-collated VARCHAR
  // keys; excludes rows with any NULL or unsupported key cell.
  template <typename Fn>
  void ForEachKeyRow(Fn&& consume) const {
    if (!Supported() || keys_.size() > kMaxKeys) {
      return;
    }
    std::array<Cell, kMaxKeys> key{};
    for (size_t r = 0; r < Size(); ++r) {
      bool valid = true;
      for (size_t k = 0; k < keys_.size(); ++k) {
        const Cell& cell = cells_[(r * width_) + keys_[k]];
        if (cell.type == ValueType::kInt64) {
          valid &= !cell.is_unsigned;
        } else if (cell.type == ValueType::kVarChar) {
          valid &= cell.collation <= 1;
        } else if (cell.type != ValueType::kDate) {
          valid = false;
        }
        key[k] = cell;
      }
      if (valid) {
        consume(std::span<const Cell>(key).first(keys_.size()));
      }
    }
  }

  template <typename Fn>
  void Matches(std::span<const Value> probe, std::span<const size_t> keys,
               Fn&& consume) const {
    if (!Supported() || heads_.empty() || keys.size() != keys_.size()) {
      return;
    }
    for (size_t key : keys) {
      if (key >= probe.size() || probe[key].IsNull() ||
          !IsSupportedKeyValue(probe[key])) {
        return;
      }
    }
    size_t hash = Hash(probe, keys);
    uint32_t at = std::atomic_ref<uint32_t>(heads_[hash & mask_])
                      .load(std::memory_order_acquire);
    while (at != kEnd) {
      const Cell* row = cells_.data() + (static_cast<size_t>(at) * width_);
      bool equal = true;
      for (size_t k = 0; k < keys.size(); ++k) {
        const Cell& build_cell = row[keys_[k]];
        const Value& probe_val = probe[keys[k]];
        if (build_cell.type != probe_val.type) {
          equal = false;
          break;
        }
        if (build_cell.type == ValueType::kVarChar) {
          if (build_cell.StringView() != probe_val.AsStringView()) {
            equal = false;
            break;
          }
        } else if (std::bit_cast<int64_t>(build_cell.bits) !=
                   probe_val.value.int_value) {
          equal = false;
          break;
        }
      }
      if (equal) {
        if (track_matches_) {
          // One atomic RMW: another matcher may set the same bit between our
          // load and store, and a plain overwrite would lose that update.
          // acq_rel also publishes the build-side writes to a reader that
          // observes the flag (IsMatched loads with acquire).
          std::atomic_ref<uint8_t> matched_ref(matched_[at]);
          matched_ref.fetch_or(1, std::memory_order_acq_rel);
        }
        consume(std::span<const Cell>(row, width_));
      }
      at = std::atomic_ref<uint32_t>(next_[at]).load(std::memory_order_acquire);
    }
  }

 private:
  struct WorkerArena {
    // Charges die last, after the chunks they account for.
    std::vector<std::shared_ptr<QueryMemoryCharge>> charges;
    std::vector<std::vector<char>> chunks;
    char* cur{nullptr};
    size_t remaining{0};

    const char* Copy(std::string_view s) {
      if (s.empty()) {
        return "";
      }
      if (s.size() > std::numeric_limits<uint32_t>::max()) {
        return nullptr;
      }
      if (s.size() > remaining) {
        const size_t alloc_size = std::max<size_t>(65536, s.size());
        auto charge = TryReserveQueryMemory(alloc_size);
        if (!charge) {
          return nullptr;
        }
        std::vector<char> buf(alloc_size);
        cur = buf.data();
        remaining = alloc_size;
        charges.push_back(std::move(charge));
        chunks.push_back(std::move(buf));
      }
      char* dst = cur;
      std::memcpy(dst, s.data(), s.size());
      cur += s.size();
      remaining -= s.size();
      return dst;
    }
  };

  static uint64_t HashStringBytes(std::string_view key) noexcept {
    constexpr uint64_t kMul = 0xc6a4a7935bd1e995ULL;
    uint64_t h = 14695981039346656037ULL ^ (key.size() * kMul);
    const char* p = key.data();
    size_t n = key.size();
    while (n >= 8) {
      uint64_t w = 0;
      std::memcpy(&w, p, sizeof(w));
      w *= kMul;
      w ^= w >> 47;
      w *= kMul;
      h ^= w;
      h *= kMul;
      p += 8;
      n -= 8;
    }
    if (n > 0) {
      uint64_t tail = 0;
      for (size_t i = 0; i < n; ++i) {
        tail |= static_cast<uint64_t>(static_cast<unsigned char>(p[i]))
                << (i * 8);
      }
      tail *= kMul;
      tail ^= tail >> 47;
      tail *= kMul;
      h ^= tail;
      h *= kMul;
    }
    h ^= h >> 47;
    h *= kMul;
    h ^= h >> 47;
    return h;
  }

  static size_t Hash(std::span<const Value> cells,
                     std::span<const size_t> keys) {
    uint64_t hash = 0x9e3779b97f4a7c15ULL;
    for (size_t key : keys) {
      uint64_t value = 0;
      if (cells[key].type == ValueType::kVarChar) {
        value = HashStringBytes(cells[key].AsStringView());
      } else {
        value = static_cast<uint64_t>(cells[key].value.int_value);
        value ^= value >> 30;
        value *= 0xbf58476d1ce4e5b9ULL;
        value ^= value >> 27;
        value *= 0x94d049bb133111ebULL;
        value ^= value >> 31;
      }
      hash = (hash ^ value) * 0x100000001b3ULL;
    }
    return static_cast<size_t>(hash);
  }

  StatusOr<bool> Begin(const Schema& schema, size_t rows, size_t workers) {
    supported_.store(false, std::memory_order_relaxed);
    width_ = schema.ColumnCount();
    if (width_ == 0 || width_ > 32 || rows >= kEnd || keys_.empty()) {
      return false;
    }
    if (rows > (std::numeric_limits<size_t>::max() - 32) /
                   ((width_ * sizeof(Cell)) + 20)) {
      return false;
    }
    for (size_t key : keys_) {
      if (key >= width_) {
        return false;
      }
      const Column& col = schema.GetColumn(key);
      if (col.Type() == ValueType::kVarChar &&
          (col.IsInterval() || col.GetCollation() > 1 ||
           col.GetTextDomain() == TextDomain::kTimestamp)) {
        return false;
      }
    }
    size_t buckets = 8;
    while (buckets < rows * 2) {
      buckets *= 2;
    }
    const size_t bytes = (rows * ((width_ * sizeof(Cell)) + sizeof(uint32_t) +
                                  (track_matches_ ? sizeof(uint8_t) : 0))) +
                         (buckets * sizeof(uint32_t));
    charge_ = TryReserveQueryMemory(bytes);
    if (!charge_) {
      return false;
    }
    schema_ = schema;
    worker_arenas_.clear();
    worker_arenas_.resize(std::max<size_t>(1, workers));
    cells_.resize(rows * width_);
    next_.resize(rows, kEnd);
    if (track_matches_) {
      matched_.assign(rows, 0);
    } else {
      matched_.clear();
    }
    heads_.assign(buckets, kEnd);
    mask_ = buckets - 1;
    supported_.store(true, std::memory_order_relaxed);
    return true;
  }

  Status Push(size_t worker, size_t first, std::span<const Value> cells) {
    if (width_ == 0 || heads_.empty() || cells.size() % width_ != 0 ||
        first > Size() || cells.size() / width_ > Size() - first) {
      return Status::kInvalidArgument;
    }
    if (worker >= worker_arenas_.size()) {
      supported_.store(false, std::memory_order_relaxed);
      return Status::kSuccess;
    }
    WorkerArena& arena = worker_arenas_[worker];
    for (size_t r = 0; r < cells.size() / width_; ++r) {
      const auto input = cells.subspan(r * width_, width_);
      bool valid = true;
      bool null_key = false;
      for (size_t k : keys_) {
        null_key |= input[k].IsNull();
        valid &= input[k].IsNull() || IsSupportedKeyValue(input[k]);
      }
      const size_t index = first + r;
      for (size_t c = 0; c < width_; ++c) {
        const Value& v = input[c];
        Cell& cell = cells_[(index * width_) + c];
        cell.type = v.type;
        cell.is_unsigned = v.IsUnsigned();
        cell.collation = 0;
        cell.str_data = nullptr;
        cell.str_size = 0;
        if (v.IsNull()) {
          continue;
        }
        if (v.type == ValueType::kDouble) {
          cell.bits = std::bit_cast<uint64_t>(v.value.double_value);
        } else if (v.type == ValueType::kInt64 || v.type == ValueType::kDate) {
          cell.bits = static_cast<uint64_t>(v.value.int_value);
        } else if (v.type == ValueType::kVarChar && !v.IsCaseInsensitive() &&
                   !v.IsInterval()) {
          const std::string_view sv = v.AsStringView();
          const char* copied = arena.Copy(sv);
          if (copied == nullptr) {
            valid = false;
            continue;
          }
          cell.str_data = copied;
          cell.str_size = static_cast<uint32_t>(sv.size());
          cell.collation = v.Collation();
        } else {
          valid = false;
        }
      }
      if (!valid) {
        supported_.store(false, std::memory_order_relaxed);
        continue;
      }
      if (null_key) {
        continue;
      }
      std::atomic_ref<uint32_t> head(heads_[Hash(input, keys_) & mask_]);
      uint32_t previous = head.load(std::memory_order_relaxed);
      do {
        std::atomic_ref<uint32_t>(next_[index])
            .store(previous, std::memory_order_relaxed);
      } while (!head.compare_exchange_weak(
          previous, static_cast<uint32_t>(index), std::memory_order_release,
          std::memory_order_relaxed));
    }
    return Status::kSuccess;
  }

  // Charge dies last, after the buffers it accounts for.
  std::shared_ptr<QueryMemoryCharge> charge_;
  Schema schema_;
  std::vector<size_t> keys_;
  size_t width_{0};
  size_t mask_{0};
  std::vector<WorkerArena> worker_arenas_;
  std::vector<Cell> cells_;
  mutable std::vector<uint32_t> next_;
  mutable std::vector<uint32_t> heads_;
  bool track_matches_{false};
  mutable std::vector<uint8_t> matched_;
  std::atomic<bool> supported_{true};
};

}  // namespace tinylamb::relational_detail
#endif
