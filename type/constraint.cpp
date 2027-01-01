/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "type/constraint.hpp"

#include <array>
#include <functional>
#include <ostream>

#include "common/decoder.hpp"
#include "common/encoder.hpp"

namespace tinylamb {
namespace {

constexpr bool HasValue(Constraint::ConstraintType t) noexcept {
  return t == Constraint::kDefault || t == Constraint::kForeign ||
         t == Constraint::kCheck || t == Constraint::kDefaultExpr;
}

}  // namespace

size_t Constraint::Size() const {
  std::string bytes;
  Encoder enc(bytes);
  enc << *this;
  return bytes.size();
}

bool Constraint::operator==(const Constraint& rhs) const {
  return ctype == rhs.ctype && (!HasValue(ctype) || value == rhs.value);
}

std::ostream& operator<<(std::ostream& o, const Constraint& c) {
  static constexpr std::array<std::string_view, 9> kNames = {
      "(No constraint)", "NOT NULL", "DEFAULT", "UNIQUE",      "PRIMARY KEY",
      "FOREIGN",         "CHECK",    "INDEX",   "DEFAULT_EXPR"};
  const auto idx = static_cast<size_t>(c.ctype);
  if (idx < kNames.size()) {
    o << kNames[idx];
    if (HasValue(c.ctype)) {
      o << "(" << c.value << ")";
    }
  }
  return o;
}

Encoder& operator<<(Encoder& a, const Constraint& c) {
  return a << static_cast<uint8_t>(c.ctype) << c.value;
}

Decoder& operator>>(Decoder& e, Constraint& c) {
  uint8_t tag = 0;
  e >> tag;
  if (tag > static_cast<uint8_t>(Constraint::kDefaultExpr)) {
    e.Fail();
    c = Constraint();
    return e;
  }
  c.ctype = static_cast<Constraint::ConstraintType>(tag);
  return e >> c.value;
}

}  // namespace tinylamb

uint64_t std::hash<tinylamb::Constraint>::operator()(
    const tinylamb::Constraint& c) const noexcept {
  return std::hash<uint8_t>()(c.ctype) +
         (tinylamb::HasValue(c.ctype) ? std::hash<tinylamb::Value>()(c.value)
                                      : 0ULL);
}
