/**
 * Copyright 2026 KUMAZAKI Hiroki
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

#ifndef TINYLAMB_SORTED_RUN_HPP
#define TINYLAMB_SORTED_RUN_HPP

#include <cstddef>
#include <cstdint>
#include <memory>
#include <ostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {

// Serialized row-payload blob plus sorted (key_offset, row_offset) index.
class SortedRun final {
 public:
  struct Entry {
    uint32_t key_offset_{0};
    uint32_t row_offset_{0};
    bool is_deleted_{false};
    Entry() = default;
    Entry(uint32_t k, uint32_t r, bool del)
        : key_offset_(k), row_offset_(r), is_deleted_(del) {}
    [[nodiscard]] int Compare(std::string_view rhs,
                              const std::vector<char>& blob) const;
    [[nodiscard]] std::string_view KeyView(const std::vector<char>& blob) const;
    [[nodiscard]] std::string BuildKey(const std::vector<char>& blob) const;
    [[nodiscard]] Row BuildRow(const std::vector<char>& blob,
                               const Schema& sc) const;
    // Deserializes into *out (reusing capacity); false on tombstone/OOB/error.
    bool BuildRowInto(const std::vector<char>& blob, const Schema& sc,
                      Row* out) const;
    [[nodiscard]] bool IsDeleted() const { return is_deleted_; }
    friend std::ostream& operator<<(std::ostream& o, const Entry& e);
  };

  // The run and the schema must outlive every iterator built from them.
  class Iterator {
   public:
    Iterator(const SortedRun* parent, const Schema& sc, size_t offset = 0)
        : parent_(parent), schema_(&sc), offset_(offset) {}
    ~Iterator() = default;
    Iterator(Iterator&&) = default;
    Iterator(const Iterator&) = default;
    Iterator& operator=(Iterator&&) = default;
    Iterator& operator=(const Iterator&) = default;
    // Key()/Value()/GetEntry() require IsValid() (CHECK-fail otherwise).
    [[nodiscard]] std::string Key() const;
    [[nodiscard]] Row Value() const;
    [[nodiscard]] Entry GetEntry() const {
      CHECK_MSG(IsValid(), "SortedRun::Iterator::GetEntry on invalid iterator");
      return parent_->GetEntry(offset_);
    }
    [[nodiscard]] bool IsValid() const {
      return parent_ != nullptr && offset_ < parent_->Size();
    }
    Iterator& operator++() {
      ++offset_;
      return *this;
    }
    bool operator==(const Iterator&) const = default;
    [[nodiscard]] size_t Generation() const {
      return IsValid() ? parent_->generation_ : 0;
    }
    [[nodiscard]] bool IsDeleted() const {
      return IsValid() && parent_->GetEntry(offset_).IsDeleted();
    }

   private:
    const SortedRun* parent_;
    const Schema* schema_;
    size_t offset_;
  };

  SortedRun() = default;
  SortedRun(std::vector<char> blob, std::vector<Entry> index, size_t gen)
      : blob_(std::move(blob)), index_(std::move(index)), generation_(gen) {
#ifndef NDEBUG
    for (size_t i = 1; i < index_.size(); ++i) {
      CHECK_MSG(index_[i - 1].BuildKey(blob_) <= index_[i].BuildKey(blob_),
                "SortedRun index is not sorted");
    }
#endif
  }
  SortedRun(const SortedRun&) = default;
  SortedRun(SortedRun&&) = default;
  SortedRun& operator=(const SortedRun&) = default;
  SortedRun& operator=(SortedRun&&) = default;
  ~SortedRun() = default;

  [[nodiscard]] StatusOr<Row> Find(std::string_view key,
                                   const Schema& sc) const;
  // Three-state lookup: kSuccess, kDeleted (tombstone), or kNotExists.
  [[nodiscard]] Status Lookup(std::string_view key, const Schema& sc,
                              Row* row_out) const;
  [[nodiscard]] size_t LowerBound(std::string_view key) const;
  [[nodiscard]] size_t Size() const { return index_.size(); }
  [[nodiscard]] size_t Generation() const { return generation_; }
  [[nodiscard]] Iterator Begin(const Schema& sc) const { return {this, sc, 0}; }
  [[nodiscard]] Entry GetEntry(size_t offset) const {
    if (offset >= index_.size()) {
      throw std::out_of_range("SortedRun::GetEntry offset out of range");
    }
    return index_[offset];
  }
  [[nodiscard]] const std::vector<char>& Blob() const { return blob_; }
  [[nodiscard]] const std::vector<Entry>& Index() const { return index_; }
  friend std::ostream& operator<<(std::ostream& o, const SortedRun& s);

 private:
  std::vector<char> blob_;
  std::vector<Entry> index_;
  size_t generation_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_SORTED_RUN_HPP
