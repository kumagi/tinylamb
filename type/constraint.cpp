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
    case ValueType::kVarChar:
      // Encoder string_view layout: bin_size_t length prefix + bytes.
      return sizeof(uint8_t) + sizeof(bin_size_t) + v.AsStringView().size();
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

std::string FormatForeignKeyReference(std::string_view table,
                                      const std::vector<std::string>& columns) {
  std::string out(table);
  if (!columns.empty()) {
    out += "(";
    for (size_t i = 0; i < columns.size(); ++i) {
      if (i != 0) {
        out += ",";
      }
      out += columns[i];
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
  const size_t open = ref.find('(');
  std::string table_part =
      (open == std::string::npos) ? ref : ref.substr(0, open);
  if (table_part.size() >= 2 && table_part.starts_with('"') &&
      table_part.ends_with('"')) {
    table_part = table_part.substr(1, table_part.size() - 2);
  }
  if (table_part.empty()) {
    return false;
  }
  std::vector<std::string> parsed;
  if (open != std::string::npos) {
    if (!ref.ends_with(')')) {
      return false;
    }
    size_t pos = open + 1;
    while (pos < ref.size() - 1) {
      const size_t comma = ref.find(',', pos);
      const size_t end = (comma == std::string::npos) ? ref.size() - 1 : comma;
      std::string col = ref.substr(pos, end - pos);
      // Trim ASCII whitespace; quoted identifiers keep their quotes.
      while (!col.empty() && (col.front() == ' ' || col.front() == '\t')) {
        col.erase(col.begin());
      }
      while (!col.empty() && (col.back() == ' ' || col.back() == '\t')) {
        col.pop_back();
      }
      if (col.empty()) {
        return false;
      }
      parsed.push_back(std::move(col));
      pos = end + 1;
    }
    // A trailing comma ("t(a,)") leaves pos exactly on the closing ')':
    // reject it instead of silently accepting the truncated column list.
    if (pos == ref.size() - 1) {
      return false;
    }
    if (parsed.empty()) {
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
