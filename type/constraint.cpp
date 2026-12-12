/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "type/constraint.hpp"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <ostream>

#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {
// Byte count produced by `Encoder& operator<<(Encoder&, const Value&)`:
// one tag byte followed by the type payload. This deliberately does not
// reuse Value::Size(), which measures the row-block (serdes) layout -- the
// two agree on scalar payloads but differ for kNull (serdes writes a payload
// byte the encoder omits) and kArray (U32 element count plus per-element
// presence/type bytes vs. element SQL type string, U64 count, and recursively
// encoded full Values).
size_t EncoderValueSize(const Value& v) {
  switch (v.type) {
    case ValueType::kNull:
      return sizeof(uint8_t);
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kDouble:
      return sizeof(uint8_t) + sizeof(int64_t);
    case ValueType::kNumeric:
      return sizeof(uint8_t) + Numeric128::kSerializedSize;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      // Encoder string_view layout: bin_size_t length prefix + bytes.
      return sizeof(uint8_t) + sizeof(bin_size_t) +
             v.value.varchar_value.size();
    case ValueType::kArray: {
      // Encoder layout: element SQL type as string_view, then the element
      // vector as a uint64 count followed by recursively encoded Values.
      size_t bytes = sizeof(uint8_t) + sizeof(bin_size_t) +
                     v.ArrayElementSqlType().size() + sizeof(uint64_t);
      for (const Value& element : v.ArrayElements()) {
        bytes += EncoderValueSize(element);
      }
      return bytes;
    }
    case ValueType::kStruct: {
      size_t bytes = sizeof(uint8_t) + sizeof(uint32_t);
      for (const auto& [name, field] : v.StructFields()) {
        bytes += sizeof(bin_size_t) + name.size() + EncoderValueSize(field);
      }
      return bytes;
    }
    default:
      // Encoder writes only the tag byte for an out-of-range type.
      return sizeof(uint8_t);
  }
}
}  // namespace

size_t Constraint::Size() const {
  // operator<< always emits the uint8_t kind tag followed by `value`, even
  // for kinds that carry no payload (their value stays a default kNull).
  return sizeof(uint8_t) + EncoderValueSize(value);
}

bool Constraint::operator==(const Constraint& rhs) const {
  switch (ctype) {
    case kDefault:
    case kForeign:
    case kCheck:
      // kForeign/kCheck carry the referenced table / checked expression in
      // `value`; comparing only the kind made == disagree with std::hash
      // (which includes value), breaking unordered containers.
      return rhs.ctype == ctype && value == rhs.value;

    default:
      return ctype == rhs.ctype;
  }
}

std::ostream& operator<<(std::ostream& o, const Constraint& c) {
  switch (c.ctype) {
    case tinylamb::Constraint::kNothing:
      o << "(No constraint)";
      break;
    case tinylamb::Constraint::kNotNull:
      o << "NOT NULL";
      break;
    case tinylamb::Constraint::kUnique:
      o << "UNIQUE";
      break;
    case tinylamb::Constraint::kPrimaryKey:
      o << "PRIMARY KEY";
      break;
    case tinylamb::Constraint::kIndex:
      o << "INDEX";
      break;

    case tinylamb::Constraint::kDefault:
      o << "DEFAULT(" << c.value << ")";
      break;
    case tinylamb::Constraint::kForeign:
      o << "FOREIGN(" << c.value << ")";
      break;
    case tinylamb::Constraint::kCheck:
      o << "CHECK(" << c.value << ")";
      break;
  }
  return o;
}

namespace {

bool NeedsForeignKeyQuoting(std::string_view ident) {
  if (ident.empty()) {
    return false;
  }
  if (ident.front() == ' ' || ident.front() == '\t' || ident.back() == ' ' ||
      ident.back() == '\t') {
    return true;
  }
  return ident.find_first_of("(),\"") != std::string_view::npos;
}

void AppendForeignKeyIdentifier(std::string* out, std::string_view ident) {
  if (!NeedsForeignKeyQuoting(ident)) {
    out->append(ident);
    return;
  }
  out->push_back('"');
  for (const char ch : ident) {
    if (ch == '"') {
      out->push_back('"');
    }
    out->push_back(ch);
  }
  out->push_back('"');
}

bool ParseQuotedIdentifier(std::string_view ref, size_t* pos,
                           std::string* out) {
  size_t i = *pos + 1;
  std::string result;
  while (i < ref.size()) {
    if (ref[i] == '"') {
      if (i + 1 < ref.size() && ref[i + 1] == '"') {
        result.push_back('"');
        i += 2;
        continue;
      }
      *pos = i + 1;
      *out = std::move(result);
      return true;
    }
    result.push_back(ref[i]);
    ++i;
  }
  return false;
}

}  // namespace

std::string FormatForeignKeyReference(std::string_view table,
                                      const std::vector<std::string>& columns) {
  std::string out;
  AppendForeignKeyIdentifier(&out, table);
  if (!columns.empty()) {
    out += "(";
    for (size_t i = 0; i < columns.size(); ++i) {
      if (i != 0) {
        out += ",";
      }
      AppendForeignKeyIdentifier(&out, columns[i]);
    }
    out += ")";
  }
  return out;
}

bool ParseForeignKeyReference(const Constraint& constraint, std::string* table,
                              std::vector<std::string>* columns) {
  if (constraint.ctype != Constraint::kForeign || table == nullptr ||
      columns == nullptr) {
    return false;
  }
  const std::string ref =
      (constraint.value.type == ValueType::kVarChar)
          ? std::string(constraint.value.value.varchar_value)
          : constraint.value.AsString();
  if (ref.empty()) {
    return false;
  }
  size_t pos = 0;
  std::string table_part;
  if (ref[0] == '"') {
    if (!ParseQuotedIdentifier(ref, &pos, &table_part) || table_part.empty()) {
      return false;
    }
    if (pos < ref.size() && ref[pos] != '(') {
      return false;
    }
  } else {
    const size_t open = ref.find('(');
    table_part = (open == std::string::npos) ? ref : ref.substr(0, open);
    if (table_part.empty()) {
      return false;
    }
    pos = (open == std::string::npos) ? ref.size() : open;
  }
  std::vector<std::string> parsed;
  if (pos < ref.size()) {
    ++pos;  // consume '('
    while (true) {
      while (pos < ref.size() && (ref[pos] == ' ' || ref[pos] == '\t')) {
        ++pos;
      }
      if (pos >= ref.size()) {
        return false;
      }
      std::string col;
      if (ref[pos] == '"') {
        if (!ParseQuotedIdentifier(ref, &pos, &col) || col.empty()) {
          return false;
        }
        while (pos < ref.size() && (ref[pos] == ' ' || ref[pos] == '\t')) {
          ++pos;
        }
      } else {
        const size_t start = pos;
        while (pos < ref.size() && ref[pos] != ',' && ref[pos] != ')') {
          ++pos;
        }
        size_t end = pos;
        while (end > start && (ref[end - 1] == ' ' || ref[end - 1] == '\t')) {
          --end;
        }
        col = ref.substr(start, end - start);
        if (col.empty()) {
          return false;
        }
      }
      parsed.push_back(std::move(col));
      if (pos >= ref.size()) {
        return false;
      }
      if (ref[pos] == ',') {
        ++pos;
        continue;
      }
      if (ref[pos] == ')') {
        ++pos;
        break;
      }
      return false;
    }
    if (pos != ref.size() || parsed.empty()) {
      return false;
    }
  }
  *table = std::move(table_part);
  *columns = std::move(parsed);
  return true;
}

Encoder& operator<<(Encoder& a, const Constraint& c) {
  a << static_cast<uint8_t>(c.ctype) << c.value;
  return a;
}

Decoder& operator>>(Decoder& e, Constraint& c) {
  uint8_t tag = 0;
  e >> tag;
  if (tag > static_cast<uint8_t>(Constraint::kIndex)) {
    e.Fail();
    c = Constraint();
    return e;
  }
  c.ctype = static_cast<Constraint::ConstraintType>(tag);
  e >> c.value;
  return e;
}
}  // namespace tinylamb

uint64_t std::hash<tinylamb::Constraint>::operator()(
    const tinylamb::Constraint& c) const noexcept {
  uint64_t result = std::hash<uint8_t>()(c.ctype);
  switch (c.ctype) {
    case tinylamb::Constraint::kDefault:
    case tinylamb::Constraint::kForeign:
    case tinylamb::Constraint::kCheck:
      result += std::hash<tinylamb::Value>()(c.value);
      break;
    default:
      break;
  }
  return result;
}
