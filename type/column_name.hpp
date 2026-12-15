/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COLUMN_NAME_HPP
#define TINYLAMB_COLUMN_NAME_HPP

#include <cstddef>
#include <cstdint>
#include <functional>
#include <iosfwd>
#include <string>
#include <string_view>

namespace tinylamb {

class Encoder;
class Decoder;

struct ColumnName {
 public:
  ColumnName() = default;
  ColumnName(std::string_view sc_name, std::string_view attr_name)
      : schema(sc_name), name(attr_name) {}
  ColumnName(const ColumnName&) = default;
  ColumnName(ColumnName&&) = default;
  ColumnName& operator=(const ColumnName&) = default;
  ColumnName& operator=(ColumnName&&) = default;
  ~ColumnName() = default;

  explicit ColumnName(std::string_view na) {
    size_t pos = na.find('.');
    if (pos == std::string::npos || pos == 0) {
      name = na;
    } else {
      schema = na.substr(0, pos);
      name = na.substr(pos + 1);
    }
  }
  [[nodiscard]] std::string ToString() const;
  bool operator==(const ColumnName&) const = default;
  bool operator<(const ColumnName& rhs) const;
  [[nodiscard]] bool Empty() const { return schema.empty() && name.empty(); }
  friend std::ostream& operator<<(std::ostream& o, const ColumnName& c);
  friend Encoder& operator<<(Encoder& a, const ColumnName& c);
  friend Decoder& operator>>(Decoder& e, ColumnName& c);
  std::string schema;
  std::string name;
};

}  // namespace tinylamb

template <>
struct std::hash<tinylamb::ColumnName> {
 public:
  uint64_t operator()(const tinylamb::ColumnName& c) const noexcept;
};

#endif  // TINYLAMB_COLUMN_NAME_HPP
