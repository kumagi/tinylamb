/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "type/column_name.hpp"

#include <cstdint>
#include <functional>
#include <ostream>
#include <string>
#include <string_view>
#include <tuple>

#include "common/decoder.hpp"
#include "common/encoder.hpp"

namespace tinylamb {
std::ostream& operator<<(std::ostream& o, const ColumnName& c) {
  return o << c.ToString();
}

std::string ColumnName::ToString() const {
  if (schema.empty()) {
    return name;
  }
  std::string out;
  out.reserve(schema.size() + 1 + name.size());
  out.append(schema);
  out.push_back('.');
  out.append(name);
  return out;
}

bool ColumnName::operator<(const ColumnName& rhs) const {
  return std::tie(schema, name) < std::tie(rhs.schema, rhs.name);
}

Encoder& operator<<(Encoder& a, const ColumnName& c) {
  return a << c.schema << c.name;
}

Decoder& operator>>(Decoder& e, ColumnName& c) {
  return e >> c.schema >> c.name;
}
}  // namespace tinylamb

uint64_t std::hash<tinylamb::ColumnName>::operator()(
    const tinylamb::ColumnName& c) const noexcept {
  uint64_t result = std::hash<std::string_view>()(c.schema);
  result ^= std::hash<std::string_view>()(c.name) + 0x9e3779b97f4a7c15ULL +
            (result << 6) + (result >> 2);
  return result;
}
