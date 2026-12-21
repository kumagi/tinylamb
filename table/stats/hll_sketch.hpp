/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TABLE_STATS_HLL_SKETCH_HPP
#define TINYLAMB_TABLE_STATS_HLL_SKETCH_HPP

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <utility>
#include <vector>

#include "common/decoder.hpp"
#include "common/encoder.hpp"

namespace tinylamb::stats {

// Sparse-to-dense HyperLogLog (p = 12, 4096 registers = 4 KiB dense).
// Sparse mode stores up to kSparseLimit strictly increasing 64-bit hashes;
// dense mode stores 4096 1-byte leading-zero-plus-one registers in [0, 53].
class HllSketch {
 public:
  static constexpr unsigned kPrecision = 12;
  static constexpr size_t kNumRegisters = size_t{1} << kPrecision;
  static constexpr size_t kSparseLimit = 256;
  static constexpr uint8_t kMaxRegisterValue =
      static_cast<uint8_t>(64U - kPrecision + 1U);
  // 1.04 / sqrt(4096) == 1.04 / 64.
  static constexpr double kRelativeStandardError = 1.04 / 64.0;

  HllSketch() = default;
  ~HllSketch() = default;
  HllSketch(HllSketch&&) noexcept = default;
  HllSketch& operator=(HllSketch&&) noexcept = default;

  HllSketch(const HllSketch& other) : sparse_(other.sparse_) {
    if (other.dense_ != nullptr) {
      dense_ =
          std::make_unique<std::array<uint8_t, kNumRegisters>>(*other.dense_);
    }
  }

  HllSketch& operator=(const HllSketch& other) {
    if (this == &other) {
      return *this;
    }
    sparse_ = other.sparse_;
    if (other.dense_ != nullptr) {
      if (dense_ == nullptr) {
        dense_ =
            std::make_unique<std::array<uint8_t, kNumRegisters>>(*other.dense_);
      } else {
        *dense_ = *other.dense_;
      }
    } else {
      dense_.reset();
    }
    return *this;
  }

  void AddHash(uint64_t hash) {
    if (!dense_) {
      const auto it = std::lower_bound(sparse_.begin(), sparse_.end(), hash);
      if (it != sparse_.end() && *it == hash) {
        return;
      }
      if (sparse_.size() < kSparseLimit) {
        sparse_.insert(it, hash);
        return;
      }
      PromoteToDense();
    }
    AddDense(hash);
  }

  void Merge(const HllSketch& other) {
    if (this == &other) {
      return;
    }
    if (!other.dense_) {
      for (const uint64_t h : other.sparse_) {
        AddHash(h);
      }
      return;
    }
    if (!dense_) {
      PromoteToDense();
    }
    for (size_t i = 0; i < kNumRegisters; ++i) {
      (*dense_)[i] = std::max((*dense_)[i], (*other.dense_)[i]);
    }
  }

  [[nodiscard]] static size_t EstimateUnion(const HllSketch& a,
                                            const HllSketch& b) {
    HllSketch merged(a);
    merged.Merge(b);
    return merged.Estimate();
  }

  [[nodiscard]] size_t Estimate() const noexcept {
    if (!dense_) {
      return sparse_.size();
    }
    constexpr double kM = static_cast<double>(kNumRegisters);
    constexpr double kAlphaM = 0.7213 / (1.0 + (1.079 / kM));
    double sum = 0.0;
    size_t zeros = 0;
    for (const uint8_t reg : *dense_) {
      zeros += reg == 0 ? 1 : 0;
      sum += reg == 0 ? 1.0 : std::ldexp(1.0, -static_cast<int>(reg));
    }
    const double raw = (kAlphaM * kM * kM) / sum;
    const double est = (raw <= 2.5 * kM && zeros > 0)
                           ? kM * std::log(kM / static_cast<double>(zeros))
                           : raw;
    if (!std::isfinite(est) || est <= 0.0) {
      return 0;
    }
    if (est >= static_cast<double>(std::numeric_limits<long long>::max())) {
      return std::numeric_limits<size_t>::max();
    }
    return static_cast<size_t>(std::llround(est));
  }

  [[nodiscard]] bool Empty() const noexcept {
    if (!dense_) {
      return sparse_.empty();
    }
    return std::ranges::all_of(*dense_, [](uint8_t r) { return r == 0; });
  }

  [[nodiscard]] bool IsDense() const noexcept { return dense_ != nullptr; }

  [[nodiscard]] size_t MemoryBytes() const noexcept {
    return sizeof(*this) + (sparse_.capacity() * sizeof(uint64_t)) +
           (dense_ != nullptr ? kNumRegisters : 0);
  }

  [[nodiscard]] bool operator==(const HllSketch& other) const noexcept {
    if ((dense_ != nullptr) != (other.dense_ != nullptr)) {
      return false;
    }
    return dense_ != nullptr ? (*dense_ == *other.dense_)
                             : (sparse_ == other.sparse_);
  }

  void Encode(Encoder& encoder) const {
    if (!dense_) {
      encoder << uint8_t{0} << static_cast<slot_t>(sparse_.size());
      for (const uint64_t h : sparse_) {
        encoder << h;
      }
      return;
    }
    encoder << uint8_t{1};
    for (const uint8_t reg : *dense_) {
      encoder << reg;
    }
  }

  void Decode(Decoder& decoder) {
    sparse_.clear();
    dense_.reset();
    uint8_t mode = 0;
    decoder >> mode;
    if (decoder.Failed()) {
      return;
    }
    if (mode == 0) {
      slot_t count = 0;
      decoder >> count;
      if (decoder.Failed() || count > kSparseLimit) {
        decoder.Fail();
        return;
      }
      sparse_.reserve(count);
      uint64_t prev = 0;
      for (slot_t i = 0; i < count; ++i) {
        uint64_t h = 0;
        decoder >> h;
        if (decoder.Failed() || (i > 0 && h <= prev)) {
          sparse_.clear();
          decoder.Fail();
          return;
        }
        sparse_.push_back(h);
        prev = h;
      }
      return;
    }
    if (mode == 1) {
      auto regs = std::make_unique<std::array<uint8_t, kNumRegisters>>();
      for (size_t i = 0; i < kNumRegisters; ++i) {
        uint8_t reg = 0;
        decoder >> reg;
        if (decoder.Failed() || reg > kMaxRegisterValue) {
          decoder.Fail();
          return;
        }
        (*regs)[i] = reg;
      }
      dense_ = std::move(regs);
      return;
    }
    decoder.Fail();
  }

  friend Encoder& operator<<(Encoder& encoder, const HllSketch& sketch) {
    sketch.Encode(encoder);
    return encoder;
  }

  friend Decoder& operator>>(Decoder& decoder, HllSketch& sketch) {
    sketch.Decode(decoder);
    return decoder;
  }

 private:
  void PromoteToDense() {
    dense_ = std::make_unique<std::array<uint8_t, kNumRegisters>>();
    dense_->fill(0);
    for (const uint64_t h : sparse_) {
      AddDense(h);
    }
    std::vector<uint64_t>().swap(sparse_);
  }

  void AddDense(uint64_t hash) noexcept {
    const auto idx = static_cast<size_t>(hash >> (64U - kPrecision));
    const uint64_t suffix =
        (hash << kPrecision) | (uint64_t{1} << (kPrecision - 1));
    const auto rho = static_cast<uint8_t>(std::countl_zero(suffix) + 1);
    (*dense_)[idx] = std::max((*dense_)[idx], rho);
  }

  std::vector<uint64_t> sparse_;
  std::unique_ptr<std::array<uint8_t, kNumRegisters>> dense_;
};

}  // namespace tinylamb::stats

#endif  // TINYLAMB_TABLE_STATS_HLL_SKETCH_HPP
