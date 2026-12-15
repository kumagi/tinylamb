/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "page_type.hpp"

#include <cstdint>
#include <ostream>

#include "common/decoder.hpp"
#include "common/encoder.hpp"

namespace tinylamb {

std::ostream& operator<<(std::ostream& o, const PageType& type) {
  switch (type) {
    case PageType::kUnknown:
      o << "UnknownPageType";
      break;
    case PageType::kRowPage:
      o << "RowPageType";
      break;
    default:
      o << "(unknown)";
      break;
  }
  return o;
}

Encoder& operator<<(Encoder& e, const PageType& type) {
  e << static_cast<uint64_t>(type);
  return e;
}

Decoder& operator>>(Decoder& d, PageType& type) {
  constexpr auto kMaxValid = static_cast<uint64_t>(PageType::kRowPage);
  uint64_t raw = 0;
  d >> raw;
  if (raw > kMaxValid) {
    d.Fail();
    return d;
  }
  type = static_cast<PageType>(raw);
  return d;
}

}  // namespace tinylamb
