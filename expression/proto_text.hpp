/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_EXPRESSION_PROTO_TEXT_HPP
#define TINYLAMB_EXPRESSION_PROTO_TEXT_HPP

#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/platform/int128_conversion.hpp"
#include "type/value.hpp"

namespace tinylamb {

// One top-level entry of a protobuf TEXT-format payload.
struct ProtoTextEntry {
  std::string name;  // bare field name, or "[ext.full.path]" for extensions.
  bool is_message{false};
  std::string text;  // scalar token, or message body WITHOUT outer braces.
};

bool ParseProtoTextEntries(std::string_view body,
                           std::vector<ProtoTextEntry>* entries);
bool LooksLikeProtoText(std::string_view text);
std::optional<std::string> NormalizeProtoText(std::string_view text);
std::string FormatProtoTextScalar(std::string_view raw_token);
// Single scalar decoder shared by both interpreter and AST-side shim.
Value DecodeProtoTextScalarToken(std::string_view raw_token);

[[nodiscard]] StatusOr<bool> TryProtoTextExtractField(std::string_view text,
                                                      std::string_view key,
                                                      Value* out);
bool ProtoTextExtractField(std::string_view text, std::string_view key,
                           Value* out);
bool IsRepeatedProtoFieldName(std::string_view key);
bool ProtoTextHasField(std::string_view text, std::string_view key);

[[nodiscard]] StatusOr<std::optional<std::string>> TryProtoTextSetField(
    std::string_view text, const std::vector<std::string>& path,
    const Value& new_value, const std::string& type_name);
std::optional<std::string> ProtoTextSetField(
    std::string_view text, const std::vector<std::string>& path,
    const Value& new_value, const std::string& type_name);

[[nodiscard]] StatusOr<std::string> TryConstructProtoText(
    const std::string& type_name,
    const std::vector<std::pair<std::string, Value>>& fields);
std::string ConstructProtoText(
    const std::string& type_name,
    const std::vector<std::pair<std::string, Value>>& fields);

[[nodiscard]] Status TryValidateEnumFieldValue(const std::string& type_name,
                                               const std::string& field_name,
                                               const Value& value);
void ValidateEnumFieldValue(const std::string& type_name,
                            const std::string& field_name, const Value& value);
std::optional<std::string> DecodeProtoWireBytes(const std::string& type_name,
                                                std::string_view bytes);

[[nodiscard]] StatusOr<bool> TryReadProtoTextField(std::string_view text,
                                                   std::string_view key,
                                                   Value* out);
bool TryProtoTextGetField(std::string_view text, std::string_view key,
                          Value* out);
[[nodiscard]] StatusOr<bool> TryProtoTextGetFieldPath(
    std::string_view text, const std::vector<std::string>& path, Value* out);

std::string AppendProtoTypeMarker(const std::string& payload,
                                  const std::string& type_name);
std::string ExtractProtoTypeMarker(std::string_view text);
std::string InferProtoTypeName(std::string_view payload,
                               const std::vector<std::string>& hint_fields);
bool IsKnownEnumTypeName(const std::string& type_name);
std::optional<platform::Int128> ParseTimestampTextNanos(std::string_view text);
bool RequiredProtoField(const std::string& type_name, const std::string& field);

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_PROTO_TEXT_HPP
