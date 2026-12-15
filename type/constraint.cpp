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

#include <algorithm>
#include <array>
#include <functional>
#include <ostream>

#include "common/decoder.hpp"
#include "common/encoder.hpp"

namespace tinylamb {
namespace {

constexpr auto kNpos = std::string_view::npos;

constexpr bool HasValue(Constraint::ConstraintType t) noexcept {
  return t == Constraint::kDefault || t == Constraint::kForeign ||
         t == Constraint::kCheck;
}

constexpr bool IsBlank(char ch) noexcept { return ch == ' ' || ch == '\t'; }

void AppendFkIdent(std::string* out, std::string_view ident) {
  if (ident.empty() || (!IsBlank(ident.front()) && !IsBlank(ident.back()) &&
                        ident.find_first_of("(),\"") == kNpos)) {
    out->append(ident);
    return;
  }
  out->push_back('"');
  for (const char ch : ident) {
    out->append(ch == '"' ? 2U : 1U, ch);
  }
  out->push_back('"');
}

bool ParseFkIdent(std::string_view ref, size_t* pos, std::string_view delims,
                  bool trim_ws, std::string* out) {
  auto skip_ws = [&]() {
    *pos = std::min(ref.find_first_not_of(" \t", *pos), ref.size());
  };
  if (trim_ws) {
    skip_ws();
  }
  if (*pos >= ref.size()) {
    return false;
  }
  if (ref[*pos] == '"') {
    out->clear();
    for (size_t i = *pos + 1; i < ref.size(); ++i) {
      if (ref[i] == '"' && (i + 1 >= ref.size() || ref[i + 1] != '"')) {
        *pos = i + 1;
        if (trim_ws) {
          skip_ws();
        }
        return !out->empty() &&
               (*pos == ref.size() || delims.find(ref[*pos]) != kNpos);
      }
      out->push_back(ref[i]);
      i += (ref[i] == '"') ? 1U : 0U;
    }
    return false;
  }
  const size_t start = *pos;
  *pos = std::min(ref.find_first_of(delims, start), ref.size());
  std::string_view tok = ref.substr(start, *pos - start);
  if (trim_ws && !tok.empty()) {
    tok = tok.substr(0, tok.find_last_not_of(" \t") + 1);
  }
  out->assign(tok);
  return !out->empty();
}

}  // namespace

size_t Constraint::Size() const {
  // Reuse Encoder directly so Size() stays in lockstep with operator<<.
  std::string bytes;
  Encoder enc(bytes);
  enc << *this;
  return bytes.size();
}

bool Constraint::operator==(const Constraint& rhs) const {
  return ctype == rhs.ctype && (!HasValue(ctype) || value == rhs.value);
}

std::ostream& operator<<(std::ostream& o, const Constraint& c) {
  static constexpr std::array<std::string_view, 8> kNames = {
      "(No constraint)", "NOT NULL", "DEFAULT", "UNIQUE",
      "PRIMARY KEY",     "FOREIGN",  "CHECK",   "INDEX"};
  const auto idx = static_cast<size_t>(c.ctype);
  if (idx < kNames.size()) {
    o << kNames[idx];
    if (HasValue(c.ctype)) {
      o << "(" << c.value << ")";
    }
  }
  return o;
}

std::string FormatForeignKeyReference(std::string_view table,
                                      const std::vector<std::string>& columns) {
  std::string out;
  AppendFkIdent(&out, table);
  for (size_t i = 0; i < columns.size(); ++i) {
    out.push_back(i == 0 ? '(' : ',');
    AppendFkIdent(&out, columns[i]);
  }
  if (!columns.empty()) {
    out.push_back(')');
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
      constraint.value.type == ValueType::kVarChar
          ? std::string(constraint.value.value.varchar_value)
          : constraint.value.AsString();
  size_t pos = 0;
  std::string table_part;
  if (!ParseFkIdent(ref, &pos, "(", false, &table_part)) {
    return false;
  }
  std::vector<std::string> parsed;
  if (pos < ref.size()) {
    ++pos;  // consume '('
    do {
      std::string col;
      if (!ParseFkIdent(ref, &pos, ",)", true, &col) || pos >= ref.size()) {
        return false;
      }
      parsed.push_back(std::move(col));
    } while (ref[pos++] == ',');
    if (pos != ref.size()) {
      return false;
    }
  }
  *table = std::move(table_part);
  *columns = std::move(parsed);
  return true;
}

Encoder& operator<<(Encoder& a, const Constraint& c) {
  return a << static_cast<uint8_t>(c.ctype) << c.value;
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
  return e >> c.value;
}

}  // namespace tinylamb

uint64_t std::hash<tinylamb::Constraint>::operator()(
    const tinylamb::Constraint& c) const noexcept {
  return std::hash<uint8_t>()(c.ctype) +
         (tinylamb::HasValue(c.ctype) ? std::hash<tinylamb::Value>()(c.value)
                                      : 0ULL);
}
