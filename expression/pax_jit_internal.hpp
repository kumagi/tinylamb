/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>

namespace tinylamb::pax_jit_detail {

// Runs `nworkers` indexed worker tasks; propagates any worker exception or
// parallel-dispatch error instead of silently returning partial results.
void RunPaxParallelWorkers(size_t nworkers,
                           const std::function<void(size_t)>& run_worker);

enum class ColReadKind : uint8_t {
  kForBp = 0,
  kBitWeave = 1,
  kPlain = 2,
  kConst = 3,
  kDict64 = 4,
};

// Both Q1 caches compare this key directly. Keep all 61 bits of the
// specialization (two byte widths, four 3-bit kinds + byte widths, one flag).
constexpr uint64_t Q1DoubleKey(uint8_t rf_cw, uint8_t ls_cw, ColReadKind qty_k,
                               uint8_t qty_w, ColReadKind ext_k, uint8_t ext_w,
                               ColReadKind disc_k, uint8_t disc_w,
                               ColReadKind tax_k, uint8_t tax_w,
                               bool all_inside) {
  uint64_t key = (uint64_t{rf_cw} << 8) | ls_cw;
  auto append = [&](ColReadKind kind, uint8_t width) {
    key = (key << 11) | (static_cast<uint64_t>(kind) << 8) | width;
  };
  append(qty_k, qty_w);
  append(ext_k, ext_w);
  append(disc_k, disc_w);
  append(tax_k, tax_w);
  return (key << 1) | static_cast<uint64_t>(all_inside);
}

}  // namespace tinylamb::pax_jit_detail
