/**
 * Copyright 2026 KUMAZAKI Hiroki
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

#include "common/ultraloglog.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstdlib>

namespace tinylamb {
namespace {

std::atomic<uint64_t> g_ull_ndv_estimates{0};

inline uint64_t SplitMix64(uint64_t x) noexcept {
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

inline uint8_t MergeRegister(uint8_t a, uint8_t b) noexcept {
  if (a == 0) {
    return b;
  }
  if (b == 0) {
    return a;
  }
  uint8_t qa = a >> 2;
  uint8_t qb = b >> 2;
  if (qa < qb) {
    std::swap(a, b);
    std::swap(qa, qb);
  }
  const uint8_t diff = qa - qb;
  if (diff == 0) {
    return static_cast<uint8_t>(a | (b & 0x3U));
  }
  if (diff < 3) {
    const uint8_t shifted =
        static_cast<uint8_t>((((b & 0x3U) | 0x4U) >> diff) & 0x3U);
    return static_cast<uint8_t>(a | shifted);
  }
  return a;
}

}  // namespace

UltraLogLog::UltraLogLog(uint8_t precision)
    : precision_(std::clamp(precision, kMinPrecision, kMaxPrecision)),
      regs_(size_t{1} << precision_, 0) {}

void UltraLogLog::AddHash(uint64_t hash) noexcept {
  const uint32_t idx = static_cast<uint32_t>(hash >> (64U - precision_));
  // Sentinel bit guarantees nlz is in [1, 65 - precision_].
  const uint64_t w = (hash << precision_) | (uint64_t{1} << (precision_ - 1U));
  const uint8_t nlz =
      static_cast<uint8_t>(std::min<unsigned>(std::countl_zero(w) + 1U, 63U));

  uint8_t cur = regs_[idx];
  if (cur == 0) {
    regs_[idx] = static_cast<uint8_t>(nlz << 2);
    return;
  }
  const uint8_t cur_q = cur >> 2;
  if (nlz > cur_q) {
    const uint8_t diff = nlz - cur_q;
    const uint8_t hist =
        (diff < 3)
            ? static_cast<uint8_t>((((cur & 0x3U) | 0x4U) >> diff) & 0x3U)
            : 0U;
    regs_[idx] = static_cast<uint8_t>((nlz << 2) | hist);
  } else if (nlz < cur_q) {
    const uint8_t diff = cur_q - nlz;
    if (diff == 1) {
      regs_[idx] = static_cast<uint8_t>(cur | 0x2U);
    } else if (diff == 2) {
      regs_[idx] = static_cast<uint8_t>(cur | 0x1U);
    }
  }
}

void UltraLogLog::AddU64(uint64_t v) noexcept { AddHash(SplitMix64(v)); }

void UltraLogLog::AddBytes(std::string_view sv) noexcept {
  // Fast 64-bit FNV-1a + SplitMix64 avalanche for uniform bit distribution.
  uint64_t h = 14695981039346656037ULL;
  for (const unsigned char c : sv) {
    h ^= static_cast<uint64_t>(c);
    h *= 1099511628211ULL;
  }
  h ^= static_cast<uint64_t>(sv.size());
  AddHash(SplitMix64(h));
}

bool UltraLogLog::Merge(const UltraLogLog& other) noexcept {
  if (precision_ != other.precision_ || regs_.size() != other.regs_.size()) {
    return false;
  }
  for (size_t i = 0; i < regs_.size(); ++i) {
    regs_[i] = MergeRegister(regs_[i], other.regs_[i]);
  }
  return true;
}

double UltraLogLog::Estimate() const noexcept {
  const size_t m = regs_.size();
  const uint8_t max_q = static_cast<uint8_t>(64U - precision_ + 1U);

  // Accumulate exact Poisson MLE sufficient statistics:
  //   - `present[k]` = count of registers where level k (rate lambda * 2^-k)
  //     was observed at least once.
  //   - `absent_rate` = sum of 2^-k over all unobserved events across registers.
  std::array<uint32_t, 64> present{};
  double absent_rate = 0.0;
  uint32_t non_empty = 0;

  for (const uint8_t r : regs_) {
    if (r == 0) {
      absent_rate += 1.0;
      continue;
    }
    ++non_empty;
    const uint8_t q = r >> 2;
    const bool h1 = (r & 0x2U) != 0;
    const bool h2 = (r & 0x1U) != 0;

    // Level q was observed; all levels > q were not observed (combined rate
    // 2^-q, unless q reached the maximum representable rank).
    if (q < 64) {
      ++present[q];
    }
    if (q < max_q) {
      absent_rate += std::ldexp(1.0, -static_cast<int>(q));
    }
    // Level q - 1 (when q >= 2):
    if (q >= 2) {
      if (h1) {
        ++present[q - 1];
      } else {
        absent_rate += std::ldexp(1.0, -static_cast<int>(q - 1));
      }
    }
    // Level q - 2 (when q >= 3):
    if (q >= 3) {
      if (h2) {
        ++present[q - 2];
      } else {
        absent_rate += std::ldexp(1.0, -static_cast<int>(q - 2));
      }
    }
  }

  if (non_empty == 0) {
    return 0.0;
  }

  // Compact active levels into a tiny list (usually < 15 non-zero entries).
  struct LevelTerm {
    double weight;  // 2^-k
    double count;   // present[k]
  };
  std::array<LevelTerm, 64> terms{};
  size_t num_terms = 0;
  double total_present = 0.0;
  for (int k = 1; k < 64; ++k) {
    if (present[static_cast<size_t>(k)] > 0) {
      terms[num_terms++] = LevelTerm{
          .weight = std::ldexp(1.0, -k),
          .count = static_cast<double>(present[static_cast<size_t>(k)])};
      total_present += static_cast<double>(present[static_cast<size_t>(k)]);
    }
  }

  if (absent_rate <= 0.0) {
    return static_cast<double>(m) * std::ldexp(1.0, static_cast<int>(max_q));
  }

  // Solve g(lambda) = sum_k (count_k * w_k / (exp(lambda * w_k) - 1)) =
  // absent_rate. Because g(lambda) is strictly decreasing in lambda (and
  // log-convex), Newton-Raphson on u = log(lambda) converges quadratically in
  // ~6-10 iterations from a clean bracket.
  auto eval_g = [&](double lam) -> double {
    double s = 0.0;
    for (size_t i = 0; i < num_terms; ++i) {
      const double x = lam * terms[i].weight;
      if (x < 700.0) {
        const double denom = std::expm1(x);
        if (denom > 0.0) {
          s += (terms[i].count * terms[i].weight) / denom;
        }
      }
    }
    return s;
  };

  // Safe initial bracket: since g(lam) < total_present / lam, we have
  // lam_hi >= total_present / absent_rate.
  double lo = std::max(1e-12, 0.25 * total_present /
                                  std::max(absent_rate, 1e-12));
  double hi = std::max(lo * 4.0, 2.0 * total_present /
                                     std::max(absent_rate, 1e-12));
  while (eval_g(lo) < absent_rate && lo > 1e-15) {
    hi = lo;
    lo *= 0.25;
  }
  while (eval_g(hi) > absent_rate && hi < 1e20) {
    lo = hi;
    hi *= 4.0;
  }

  // Safeguarded Newton-Raphson in log-space (u = log(lam)).
  double lam = std::sqrt(lo * hi);
  for (int iter = 0; iter < 32; ++iter) {
    double g = 0.0;
    double dg_du = 0.0;  // lam * dg/dlam
    for (size_t i = 0; i < num_terms; ++i) {
      const double w = terms[i].weight;
      const double x = lam * w;
      if (x < 700.0) {
        const double em1 = std::expm1(x);
        if (em1 > 0.0) {
          const double term = (terms[i].count * w) / em1;
          g += term;
          // d/du (c*w / (e^x - 1)) = -term * x * e^x / (e^x - 1)
          dg_du -= term * x * (1.0 + 1.0 / em1);
        }
      }
    }
    const double diff = g - absent_rate;
    if (std::abs(diff) <= 1e-9 * absent_rate) {
      break;
    }
    if (diff > 0.0) {
      lo = lam;
    } else {
      hi = lam;
    }
    double next_lam = lam;
    if (dg_du < 0.0) {
      const double step = -diff / dg_du;
      if (std::abs(step) < 10.0) {
        next_lam = lam * std::exp(step);
      }
    }
    if (!(next_lam > lo && next_lam < hi)) {
      next_lam = std::sqrt(lo * hi);
    }
    if (std::abs(next_lam - lam) <= 1e-9 * lam) {
      lam = next_lam;
      break;
    }
    lam = next_lam;
  }

  return static_cast<double>(m) * lam;
}

void UltraLogLog::Reset() noexcept {
  std::fill(regs_.begin(), regs_.end(), 0);
}

bool UltraLogLog::NdvEnabled() noexcept {
  const char* env = std::getenv("TINYLAMB_DISABLE_ULTRALOGLOG_NDV");
  if (env == nullptr || env[0] == '\0') {
    return true;
  }
  return !(env[0] == '1' || env[0] == 't' || env[0] == 'T');
}

uint64_t UltraLogLog::NdvEstimatesComputed() noexcept {
  return g_ull_ndv_estimates.load(std::memory_order_relaxed);
}

void UltraLogLog::RecordNdvEstimate() noexcept {
  g_ull_ndv_estimates.fetch_add(1, std::memory_order_relaxed);
}

void UltraLogLog::ResetNdvStats() noexcept {
  g_ull_ndv_estimates.store(0, std::memory_order_relaxed);
}

}  // namespace tinylamb
