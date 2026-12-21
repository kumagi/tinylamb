/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "index_schema.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <ostream>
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
      return o << "Unique";
    case IndexMode::kNonUnique:
      return o << "NonUnique";
    case IndexMode::kVersionedUnique:
      return o << "VersionedUnique";
    case IndexMode::kSearchBigram:
      return o << "SearchBigram";
  }
  return o << "Invalid(" << static_cast<int>(mode) << ")";
}

void IndexSchema::PopulateKeyCollations(const Schema& schema) {
  std::vector<uint8_t> collations;
  collations.reserve(key_.size());
  bool any_non_default = false;
  for (const slot_t slot : key_) {
    const uint8_t c =
        slot < schema.ColumnCount() ? schema.GetColumn(slot).GetCollation() : 0;
    any_non_default = any_non_default || (c != 0);
    collations.push_back(c);
  }
  if (any_non_default) {
    key_collations_ = std::move(collations);
  } else {
    key_collations_.clear();
  }
}

std::string IndexSchema::EncodeKeyValue(const Value& value, Collation col) {
  if (col == Collation::kCaseInsensitive && value.type == ValueType::kVarChar &&
      !value.IsInterval()) {
    return Value(FoldCaseForCollation(value.value.varchar_value))
        .EncodeMemcomparableFormat();
  }
  return value.EncodeMemcomparableFormat();
}

std::string IndexSchema::GenerateKey(const Row& row) const {
  static const Value kNullValue;
  std::string key;
  size_t estimate = 0;
  for (const auto k : key_) {
    const Value& value = k < row.values_.size() ? row[k] : kNullValue;
    size_t bytes = value.IsNull() ? 1 : 9;
    if (value.type == ValueType::kTimestamp ||
        value.type == ValueType::kDatetime) {
      bytes = 1 + kTimestampSerializedSize;
    } else if (value.type == ValueType::kInterval) {
      bytes = 1 + kIntervalSerializedSize;
    } else if (value.type == ValueType::kVarChar) {
      if (value.IsInterval()) {
        bytes = 25;
      } else {
        const size_t len = value.AsStringView().size();
        const size_t groups =
            std::max<size_t>(1, (len / 8) + static_cast<size_t>(len % 8 != 0));
        bytes = 1 + (groups * 9);
      }
    } else if (value.type == ValueType::kArray) {
      bytes = 1 + sizeof(uint32_t) + value.ArrayElementSqlType().size() + 1;
      for (const Value& el : value.ArrayElements()) {
        bytes += el.IsNull() ? 1 : 10;
      }
    }
    // Saturate reserve estimate so Status-returning callers never get
    // length_error.
    estimate += std::min(bytes, key.max_size() - estimate);
  }
  key.reserve(estimate);
  for (size_t i = 0; i < key_.size(); ++i) {
    const slot_t k = key_[i];
    const Value& value = k < row.values_.size() ? row[k] : kNullValue;
    key += EncodeKeyValue(value, KeyCollation(i));
  }
  return key;
}

Encoder& operator<<(Encoder& a, const IndexSchema& idx) {
  return a << idx.name_ << idx.key_ << idx.include_
           << static_cast<uint8_t>(idx.mode_) << idx.key_collations_;
}

void IndexSchema::NormalizeInclude() {
  std::vector<slot_t> unique_include;
  unique_include.reserve(include_.size());
  for (const slot_t slot : include_) {
    if (std::ranges::find(key_, slot) == key_.end() &&
        std::ranges::find(unique_include, slot) == unique_include.end()) {
      unique_include.push_back(slot);
    }
  }
  include_ = std::move(unique_include);
}

Decoder& operator>>(Decoder& e, IndexSchema& idx) {
  uint8_t mode = 0;
  e >> idx.name_ >> idx.key_ >> idx.include_ >> mode >> idx.key_collations_;
  idx.mode_ = static_cast<IndexMode>(mode);
  idx.NormalizeInclude();
  return e;
}

std::ostream& operator<<(std::ostream& o, const IndexSchema& rhs) {
  auto print_slots = [&](std::string_view label,
                         const std::vector<slot_t>& slots) {
    o << label << "{";
    for (size_t i = 0; i < slots.size(); ++i) {
      o << (i > 0 ? ", " : "") << slots[i];
    }
    o << "}";
  };
  o << rhs.name_ << " => [ ";
  print_slots("Column: ", rhs.key_);
  if (!rhs.include_.empty()) {
    print_slots(" Include: ", rhs.include_);
  }
  return o << " " << rhs.mode_ << "]";
}

}  // namespace tinylamb
