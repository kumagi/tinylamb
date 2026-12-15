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

#include "schema.hpp"

#include <algorithm>
#include <ostream>
#include <utility>

#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/serdes.hpp"
#include "common/string_util.hpp"

namespace tinylamb {

namespace {
std::atomic<std::uint64_t> next_lookup_identity{1};
}  // namespace

std::uint64_t Schema::NextLookupIdentity() {
  return next_lookup_identity.fetch_add(1, std::memory_order_relaxed);
}

Schema::Schema() : identity_(NextLookupIdentity()) {}

Schema::Schema(const Schema& other) : Schema() { *this = other; }

Schema::Schema(Schema&& other) noexcept : Schema() { *this = std::move(other); }

Schema& Schema::operator=(const Schema& other) {
  if (this != &other) {
    name_ = other.name_;
    columns_ = other.columns_;
    identity_ = NextLookupIdentity();
    key_column_index_ = other.key_column_index_;
    schema_version_ = other.schema_version_;
    all_fixed_cache_ = other.all_fixed_cache_;
  }
  return *this;
}

Schema& Schema::operator=(Schema&& other) noexcept {
  if (this != &other) {
    name_ = std::move(other.name_);
    columns_ = std::move(other.columns_);
    identity_ = NextLookupIdentity();
    key_column_index_ = other.key_column_index_;
    schema_version_ = other.schema_version_;
    all_fixed_cache_ = other.all_fixed_cache_;
  }
  return *this;
}

Schema::Schema(std::string_view schema_name, std::vector<Column> columns,
               uint16_t key_column_index, uint64_t schema_version)
    : name_(schema_name),
      columns_(std::move(columns)),
      identity_(NextLookupIdentity()),
      key_column_index_(key_column_index < columns_.size() ? key_column_index
                                                           : 0),
      schema_version_(schema_version) {
  for (auto& c : columns_) {
    if (c.Name().schema.empty()) {
      c.Name().schema = Name();
    }
  }
  RefreshDerived();
}

void Schema::RefreshDerived() {
  auto is_fixed = [](const Column& c) {
    return FixedSerializedSize(c.Type()) != 0;
  };
  all_fixed_cache_ = std::ranges::all_of(columns_, is_fixed) ? 1 : 2;
}

bool Schema::operator==(const Schema& rhs) const {
  // Deliberately only name + columns: operator<< does not carry key/version.
  return name_ == rhs.name_ && columns_ == rhs.columns_;
}

std::unordered_set<ColumnName> Schema::ColumnSet() const {
  std::unordered_set<ColumnName> ret;
  ret.reserve(columns_.size());
  for (const auto& c : columns_) {
    const auto& cn = c.Name();
    // Unnamed columns are registered as (schema, "") by contract.
    ret.emplace(cn.name.empty() ? ColumnName(Name(), "") : cn);
  }
  return ret;
}

Schema Schema::WithName(std::string_view name) const {
  Schema renamed(*this);
  renamed.name_ = std::string(name);
  for (Column& column : renamed.columns_) {
    column.Name().schema = renamed.name_;
  }
  return renamed;
}

Schema Schema::WithRenamedColumn(size_t offset, std::string_view name) const {
  Schema renamed(*this);
  if (offset < renamed.columns_.size()) {
    renamed.columns_[offset].Name() = ColumnName(renamed.name_, name);
  }
  return renamed;
}

int Schema::Offset(const ColumnName& col_name) const {
  if (!col_name.schema.empty() && !Name().empty() &&
      !IdentifierEquals(Name(), col_name.schema)) {
    return -1;
  }
  for (size_t i = 0; i < columns_.size(); ++i) {
    const ColumnName& cn = columns_[i].Name();
    if (IdentifierEquals(cn.name, col_name.name) &&
        (col_name.schema.empty() ||
         IdentifierEquals(cn.schema, col_name.schema))) {
      return static_cast<int>(i);
    }
  }
  return -1;
}

Schema Schema::operator+(const Schema& rhs) const {
  std::vector<Column> merged = columns_;
  merged.insert(merged.end(), rhs.columns_.begin(), rhs.columns_.end());
  return {"", std::move(merged)};
}

std::ostream& operator<<(std::ostream& o, const Schema& s) {
  o << s.name_ << " [ ";
  for (size_t i = 0; i < s.columns_.size(); ++i) {
    o << (i > 0 ? " | " : "") << s.columns_[i];
  }
  return o << " ]";
}

// Catalog records carry no magic/version; readers detect trailing extensions
// with Decoder::AtEnd().
Encoder& operator<<(Encoder& a, const Schema& sc) {
  return a << sc.name_ << sc.columns_;
}

Decoder& operator>>(Decoder& e, Schema& sc) {
  // Wire format omits key_column_index_/schema_version_; reset identity too.
  sc = Schema();
  e >> sc.name_;
  e.ReadVector(sc.columns_, Schema::kMaxColumns);
  sc.RefreshDerived();
  return e;
}

Decoder& DecodeLegacySchema(Decoder& e, Schema& sc) {
  sc = Schema();
  uint64_t size = 0;
  e >> sc.name_ >> size;
  if (e.Failed() || size > Schema::kMaxColumns) {
    e.Fail();
  } else {
    sc.columns_.resize(static_cast<size_t>(size));
    for (uint64_t i = 0; i < size && !e.Failed(); ++i) {
      DecodeLegacyColumn(e, sc.columns_[i]);
    }
  }
  sc.RefreshDerived();
  return e;
}

}  // namespace tinylamb
