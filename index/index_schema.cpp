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

//
// Created by kumagi on 22/05/05.
//

#include "index_schema.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <ostream>
#include <stdexcept>
#include <string>
#include <utility>

#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {

std::ostream& operator<<(std::ostream& o, const IndexMode& mode) {
  switch (mode) {
    case IndexMode::kUnique:
      o << "Unique";
      return o;
    case IndexMode::kNonUnique:
      o << "NonUnique";
      return o;
    case IndexMode::kVersionedUnique:
      o << "VersionedUnique";
      return o;
    case IndexMode::kSearchBigram:
      o << "SearchBigram";
      return o;
  }
  // T2116 (same site as P938): a mode decoded from a corrupt record falls
  // outside the enum; the old switch emitted NOTHING and the dump read
  // "... ]" with the mode silently gone.  Label the numeric value instead.
  o << "Invalid(" << static_cast<int>(mode) << ")";
  return o;
}

void IndexSchema::PopulateKeyCollations(const Schema& schema) {
  std::vector<uint8_t> collations;
  collations.reserve(key_.size());
  bool any_non_default = false;
  for (const slot_t slot : key_) {
    uint8_t c = 0;
    if (slot < schema.ColumnCount()) {
      c = schema.GetColumn(slot).GetCollation();
    }
    if (c != 0) {
      any_non_default = true;
    }
    collations.push_back(c);
  }
  if (any_non_default) {
    key_collations_ = std::move(collations);
  } else {
    key_collations_.clear();
  }
}

std::string IndexSchema::GenerateKey(const Row& row) const {
  static const Value kNullValue;
  std::string key;
  size_t estimate = 0;
  for (const auto k : key_) {
    const Value& value = k < row.values_.size() ? row[k] : kNullValue;
    size_t bytes = value.IsNull() ? 1 : 9;
    if (value.type == ValueType::kVarChar) {
      if (value.IsInterval()) {
        bytes = 25;
      } else {
        const size_t length = value.AsStringView().size();
        const size_t groups = std::max<size_t>(
            1, (length / 8) + static_cast<size_t>(length % 8 != 0));
        bytes = 1 + (groups * 9);
      }
    } else if (value.type == ValueType::kArray) {
      // An array encodes as tag + 4-byte count + element SQL type + NUL and
      // one flag (plus a fixed-width payload) per element.  The old flat
      // 9-byte guess underestimated every array, forcing a realloc per key
      // part on the hot INSERT/LOOKUP path.
      bytes = 1 + sizeof(uint32_t) + value.ArrayElementSqlType().size() + 1;
      for (const Value& element : value.ArrayElements()) {
        bytes += 1;  // null/present flag
        if (!element.IsNull()) {
          bytes += 9;
        }
      }
    }
    // GenerateKey returns a plain std::string (not StatusOr) and is called
    // from Status-returning DDL/DML paths, so it must not throw a
    // length_error across that boundary.  Saturate the reserve estimate
    // instead: the worst case is a reallocation, and the real key bytes are
    // appended below regardless.
    bytes = std::min(bytes, key.max_size() - estimate);
    estimate += bytes;
  }
  key.reserve(estimate);
  for (size_t i = 0; i < key_.size(); ++i) {
    const slot_t k = key_[i];
    const Value& value = k < row.values_.size() ? row[k] : kNullValue;
    if (KeyCollation(i) == Collation::kCaseInsensitive &&
        value.type == ValueType::kVarChar && !value.IsInterval()) {
      key += Value(FoldCaseForCollation(value.value.varchar_value))
                 .EncodeMemcomparableFormat();
    } else {
      key += value.EncodeMemcomparableFormat();
    }
  }
  return key;
}

Encoder& operator<<(Encoder& a, const IndexSchema& idx) {
  a << idx.name_ << idx.key_ << idx.include_ << static_cast<uint8_t>(idx.mode_)
    << idx.key_collations_;
  return a;
}

void IndexSchema::NormalizeInclude() {
  std::vector<slot_t> unique_include;
  unique_include.reserve(include_.size());
  for (const slot_t slot : include_) {
    if (std::find(key_.begin(), key_.end(), slot) == key_.end() &&
        std::find(unique_include.begin(), unique_include.end(), slot) ==
            unique_include.end()) {
      unique_include.push_back(slot);
    }
  }
  include_ = std::move(unique_include);
}

Decoder& operator>>(Decoder& e, IndexSchema& idx) {
  uint8_t mode = 0;
  e >> idx.name_ >> idx.key_ >> idx.include_ >> mode >> idx.key_collations_;
  idx.mode_ = static_cast<IndexMode>(mode);
  // Deliberate sanitisation on read (see IndexSchema::NormalizeInclude): a
  // catalog written by an older version or an external tool can contain a
  // duplicate/key-listed INCLUDE column, which would make an index-only scan
  // emit the same column twice.  That outweighs byte-for-byte Encode/Decode/
  // Encode idempotence for such legacy records; a well-formed catalog still
  // round-trips exactly (DeduplicatesStoredIncludes pins this).
  idx.NormalizeInclude();
  return e;
}

std::ostream& operator<<(std::ostream& o, const IndexSchema& rhs) {
  auto print_slots = [&](std::string_view label,
                         const std::vector<slot_t>& slots) {
    o << label << "{";
    for (size_t i = 0; i < slots.size(); ++i) {
      if (0 < i) {
        o << ", ";
      }
      o << slots[i];
    }
    o << "}";
  };
  o << rhs.name_ << " => [ ";
  print_slots("Column: ", rhs.key_);
  if (!rhs.include_.empty()) {
    print_slots(" Include: ", rhs.include_);
  }
  o << " " << rhs.mode_ << "]";
  return o;
}

}  // namespace tinylamb
