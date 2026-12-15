/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#pragma once

#include <cstdint>

namespace tinylamb::pax_jit_detail {

enum class ColReadKind : uint8_t {
  kForBp = 0,
  kBitWeave = 1,
  kPlain = 2,
  kConst = 3,
  kDict64 = 4,
};

}  // namespace tinylamb::pax_jit_detail
