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

// Standard SQL:2016 niladic context expressions allowed in column DEFAULT
// clauses and evaluated at statement/INSERT time.
enum class DefaultExprKind : uint8_t {
  kNone = 0,
  kCurrentDate = 1,
  kCurrentTime = 2,
  kCurrentTimestamp = 3,
  kLocalTime = 4,
  kLocalTimestamp = 5,
  kCurrentUser = 6,
  kSessionUser = 7,
  kUser = 8,
  kCurrentSchema = 9,
  kCurrentCatalog = 10,
  kCurrentRole = 11,
};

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
    kDefaultExpr,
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

}  // namespace tinylamb

template <>
struct std::hash<tinylamb::Constraint> {
 public:
  uint64_t operator()(const tinylamb::Constraint& c) const noexcept;
};

#endif  // TINYLAMB_CONSTRAINT_HPP
