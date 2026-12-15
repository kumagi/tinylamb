/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PAGE_TYPE_HPP
#define TINYLAMB_PAGE_TYPE_HPP

#include <cstdint>
#include <iosfwd>
#include <string>

namespace tinylamb {
class Encoder;
class Decoder;

enum class PageType : uint8_t {
  kUnknown = 0,
  kRowPage = 1,
};

std::ostream& operator<<(std::ostream& o, const PageType& type);
Encoder& operator<<(Encoder& e, const PageType& type);
Decoder& operator>>(Decoder& d, PageType& type);

}  // namespace tinylamb

#endif  // TINYLAMB_PAGE_TYPE_HPP
