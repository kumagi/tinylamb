/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_CONSTRAINT_HPP
#define TINYLAMB_CONSTRAINT_HPP

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "type/value.hpp"

namespace tinylamb {

struct Constraint {
 public:
  enum ConstraintType : uint8_t {
    kNothing,
    kNotNull,
    kDefault,
    kUnique,
    kPrimaryKey,
    kForeign,
    kCheck,
    kIndex,
  };

  Constraint() = default;
  explicit Constraint(ConstraintType type) : ctype(type) {}
  Constraint(ConstraintType type, Value v) : ctype(type), value(std::move(v)) {}

  [[nodiscard]] size_t Size() const;
  bool operator==(const Constraint& rhs) const;
  [[nodiscard]] bool IsNothing() const { return ctype == kNothing; }
  [[nodiscard]] bool IsUnique() const {
    return ctype == kUnique || ctype == kPrimaryKey;
  }
  friend std::ostream& operator<<(std::ostream& o, const Constraint& c);
  friend Encoder& operator<<(Encoder& a, const Constraint& c);
  friend Decoder& operator>>(Decoder& e, Constraint& c);

  ConstraintType ctype{kNothing};
  Value value{};
};

// Legacy kForeign value parser; retained solely for
// plan/normalize/rbo_passes.cpp until Memo carries EnforcedForeignKeys().
bool ParseForeignKeyReference(const Constraint& constraint, std::string* table,
                              std::vector<std::string>* columns);

}  // namespace tinylamb

template <>
struct std::hash<tinylamb::Constraint> {
 public:
  uint64_t operator()(const tinylamb::Constraint& c) const noexcept;
};

#endif  // TINYLAMB_CONSTRAINT_HPP
