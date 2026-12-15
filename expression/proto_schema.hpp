/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_PROTO_SCHEMA_HPP
#define TINYLAMB_EXPRESSION_PROTO_SCHEMA_HPP

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace tinylamb {

class ScopedComplianceEnumRanks;

// Static schema knowledge for the GoogleSQL compliance protos. The engine
// represents protos as text-format strings and enums as member-name strings;
// these tables let casts, NEW constructors, and SELECT AS <proto> validate
// enum membership, required-field presence, and repeated-field nulls the way
// GoogleSQL does instead of accepting anything.

struct ProtoFieldSchema {
  std::string name;
  std::string type_name;  // scalar SQL-ish type or nested message short name
  bool required{false};
  bool repeated{false};
  bool is_message{false};  // group/nested message (or enum handled via type)
  bool is_enum{false};
};

struct EnumSchema {
  std::string short_name;                                // e.g. "TestEnum"
  std::vector<std::pair<std::string, int64_t>> members;  // (name, ordinal)
  bool closed{
      true};  // true for proto2 closed enums; false for proto3 open enums
};

// The full enum registry (single source of truth; T4465: callers must not
// hand-copy name lists against it).
[[nodiscard]] const std::vector<EnumSchema>& Enums();

// Returns nullptr when the message is unknown.
[[nodiscard]] const std::vector<ProtoFieldSchema>* FindProtoMessageFields(
    const std::string& full_name);

// Looks up a registered compliance-proto field by exact name when every
// registered message defining it agrees on its scalar/repeated type.
// Returns std::nullopt if unknown or ambiguous.
[[nodiscard]] std::optional<ProtoFieldSchema> FindUniqueProtoField(
    std::string_view field_name);

// Exact member lookup: returns the canonical member name for an ordinal, or
// empty when unknown.
[[nodiscard]] std::optional<std::string> EnumMemberForValue(
    std::string_view enum_short_name, int64_t value);

// Returns true and sets *ordinal when `name` is a member of the enum.
[[nodiscard]] bool EnumValueForMember(std::string_view enum_short_name,
                                      std::string_view name, int64_t* ordinal);

// Looks a bare string up across every registered enum: reads an enum-valued
// string back out as its ordinal ("TESTENUMNEGATIVE" -> -1).
[[nodiscard]] std::optional<int64_t> OrdinalForEnumMemberName(
    std::string_view name);

// True when `enum_short_name` is a registered enum type.
[[nodiscard]] bool IsKnownEnum(std::string_view enum_short_name);

// Proto3 enums are open (unknown numeric values legal); proto2 enums closed.
[[nodiscard]] bool EnumIsOpen(std::string_view enum_short_name);

// Resolves "googlesql_test.KitchenSinkPB" / "googlesql_test.TestEnum" to
// their short names for registry lookups.
[[nodiscard]] std::string_view ShortTypeName(std::string_view full_name);

// Opt-in registration helpers that populate `type/collation.hpp` synthetic
// ENUM ordering from the compliance proto schema (`TestEnum`), keeping
// production string ordering free of compliance enum literals.
void RegisterComplianceEnumOrdering();

class ScopedComplianceEnumOrdering {
 public:
  ScopedComplianceEnumOrdering();
  ~ScopedComplianceEnumOrdering();
  ScopedComplianceEnumOrdering(const ScopedComplianceEnumOrdering&) = delete;
  ScopedComplianceEnumOrdering& operator=(const ScopedComplianceEnumOrdering&) =
      delete;
  ScopedComplianceEnumOrdering(ScopedComplianceEnumOrdering&&) = delete;
  ScopedComplianceEnumOrdering& operator=(ScopedComplianceEnumOrdering&&) =
      delete;

 private:
  std::unique_ptr<ScopedComplianceEnumRanks> scope_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_PROTO_SCHEMA_HPP
