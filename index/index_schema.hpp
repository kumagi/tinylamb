/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_INDEX_SCHEMA_HPP
#define TINYLAMB_INDEX_SCHEMA_HPP

#include <algorithm>
#include <ostream>
#include <string>
#include <vector>

#include "common/constants.hpp"
#include "common/serdes.hpp"
#include "page/row_position.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"

namespace tinylamb {
struct Row;
class Schema;
class Encoder;
class Decoder;

// Explicit uint8_t on-disk mode:
//   kNonUnique / kVersionedUnique / kSearchBigram store vector payloads
//   (kVersionedUnique & kSearchBigram retain deleted entries);
//   kUnique stores a single IndexValueType (or vector when the key has NULLs).
enum class IndexMode : uint8_t {
  kNonUnique = 0,
  kUnique = 1,
  kVersionedUnique = 2,
  kSearchBigram = 3,
};
std::ostream& operator<<(std::ostream& o, const IndexMode& mode);

struct IndexValueType {
  RowPosition pos;
  Row include;
  friend Encoder& operator<<(Encoder& e, const IndexValueType& v);
  friend Decoder& operator>>(Decoder& d, IndexValueType& t);
  friend std::ostream& operator<<(std::ostream& o, const IndexValueType& v) {
    return o << "IndexValueType(pos=" << v.pos << ", include=" << v.include
             << ")";
  }
};

class IndexSchema {
 public:
  ~IndexSchema() = default;
  IndexSchema() = default;
  IndexSchema(std::string_view name, std::vector<slot_t> key,
              std::vector<slot_t> include = {},
              IndexMode mode = IndexMode::kUnique)
      : name_(name),
        key_(std::move(key)),
        include_(std::move(include)),
        mode_(mode) {
    NormalizeInclude();
  }
  IndexSchema(const IndexSchema&) = default;
  IndexSchema(IndexSchema&&) = default;
  IndexSchema& operator=(const IndexSchema&) = default;
  IndexSchema& operator=(IndexSchema&&) = default;
  bool operator==(const IndexSchema& rhs) const = default;

  [[nodiscard]] static std::string EncodeKeyValue(const Value& value,
                                                  Collation col);
  [[nodiscard]] std::string GenerateKey(const Row& row) const;
  [[nodiscard]] Collation KeyCollation(size_t index) const {
    return index < key_collations_.size()
               ? static_cast<Collation>(key_collations_[index])
               : Collation::kNone;
  }
  [[nodiscard]] bool HasCaseInsensitiveKey() const {
    return std::ranges::any_of(key_collations_, [](uint8_t c) {
      return static_cast<Collation>(c) == Collation::kCaseInsensitive;
    });
  }
  void PopulateKeyCollations(const Schema& schema);
  [[nodiscard]] bool IsUnique() const {
    return mode_ == IndexMode::kUnique || mode_ == IndexMode::kVersionedUnique;
  }
  [[nodiscard]] bool StoresSingleValue() const {
    return mode_ == IndexMode::kUnique;
  }
  [[nodiscard]] bool RetainsDeletedEntries() const {
    return mode_ == IndexMode::kVersionedUnique ||
           mode_ == IndexMode::kSearchBigram;
  }
  [[nodiscard]] bool IsSearch() const {
    return mode_ == IndexMode::kSearchBigram;
  }
  friend Encoder& operator<<(Encoder& a, const IndexSchema& idx);
  friend Decoder& operator>>(Decoder& e, IndexSchema& idx);
  friend std::ostream& operator<<(std::ostream& o, const IndexSchema& rhs);

  // Deduplicates include_ and drops columns already present in key_.
  void NormalizeInclude();

  std::string name_;
  std::vector<slot_t> key_;
  std::vector<slot_t> include_;
  IndexMode mode_{IndexMode::kUnique};
  // Per-key-column Collation values (empty when every key column has kNone).
  std::vector<uint8_t> key_collations_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_INDEX_SCHEMA_HPP
