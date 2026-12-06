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

#ifndef TINYLAMB_SCHEMA_HPP
#define TINYLAMB_SCHEMA_HPP

#include <atomic>
#include <cassert>
#include <cstdint>
#include <limits>
#include <unordered_set>
#include <vector>

#include "common/log_message.hpp"
#include "type/column.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

class Schema {
 public:
  // The row image stores the column count in a 16-bit slot whose top bit is
  // the null-bitmap flag (type/row.cpp), so a serialized row holds at most
  // 32767 columns. Admitting more here would let CreateTable succeed and
  // then CHECK-abort on the first Row::Serialize.
  static constexpr slot_t kMaxColumns =
      static_cast<slot_t>((slot_t{1} << 15) - 1);

  // Value type: every instance owns its name and column data (copies are deep
  // copies). Copying from a reference whose pointee was destroyed therefore
  // faults right here in the copy constructor -- if this line crashes, the
  // *source* Schema (or its owning Table) had a dangling lifetime.
  Schema();
  Schema(const Schema& other);
  Schema(Schema&& other) noexcept;
  Schema& operator=(const Schema& other);
  Schema& operator=(Schema&& other) noexcept;
  ~Schema() = default;

  Schema(std::string_view schema_name, std::vector<Column> columns,
         uint16_t key_column_index = 0, uint64_t schema_version = 0);
  // Clamped to kMaxColumns (never exceeds columns_.size()); check
  // HasSupportedColumnCount() or RawColumnCount() when validating untrusted
  // schemas before serialization.
  [[nodiscard]] slot_t ColumnCount() const {
    return static_cast<slot_t>(std::min<size_t>(columns_.size(), kMaxColumns));
  }
  [[nodiscard]] size_t RawColumnCount() const noexcept {
    return columns_.size();
  }
  [[nodiscard]] bool HasSupportedColumnCount() const noexcept {
    return columns_.size() <= kMaxColumns;
  }
  [[nodiscard]] std::string_view Name() const { return name_; }
  void SetName(std::string name) { name_ = std::move(name); }
  [[nodiscard]] std::uint64_t LookupIdentity() const { return identity_; }
  [[nodiscard]] const Column& GetColumn(size_t idx) const {
    return columns_[idx];
  }
  [[nodiscard]] std::unordered_set<ColumnName> ColumnSet() const;
  [[nodiscard]] int Offset(const ColumnName& name) const;
  void SetColumnHint(size_t idx, AccessHint h) {
    // assert() vanishes under NDEBUG; keep a real bounds check so a bad
    // catalog/file-derived index cannot write past columns_ in release.
    if (idx >= columns_.size()) {
      return;
    }
    columns_[idx].SetHint(h);
  }
  // An empty schema has no key; index zero is its default sentinel.
  [[nodiscard]] uint16_t KeyColumnIndex() const { return key_column_index_; }
  [[nodiscard]] uint64_t SchemaVersion() const { return schema_version_; }
  void SetSchemaVersion(uint64_t v) { schema_version_ = v; }
  [[nodiscard]] bool AllFixedWidthCells() const {
    return all_fixed_cache_ == 1;
  }

  // A copy with the relation name (and every column's qualifier) replaced.
  // ALTER TABLE ... RENAME TO uses this to keep the catalog-serialized
  // schema self-consistent; page data stores no names, so no row rewrite
  // follows.
  [[nodiscard]] Schema WithName(std::string_view name) const;
  // A copy with the column at |offset| renamed.  ALTER TABLE ... RENAME
  // COLUMN; statistics keys are column-indexed and stay valid.
  [[nodiscard]] Schema WithRenamedColumn(size_t offset,
                                         std::string_view name) const;

  Schema operator+(const Schema& rhs) const;
  bool operator==(const Schema& rhs) const;
  friend std::ostream& operator<<(std::ostream& o, const Schema& s);
  friend Encoder& operator<<(Encoder& a, const Schema& sc);
  friend Decoder& operator>>(Decoder& e, Schema& sc);
  friend Decoder& DecodeLegacySchema(Decoder& e, Schema& sc);

 private:
  static std::uint64_t NextLookupIdentity();
  void RefreshDerived();

  std::string name_;
  std::vector<Column> columns_;
  std::uint64_t identity_;
  uint16_t key_column_index_{0};
  uint64_t schema_version_{0};
  uint8_t all_fixed_cache_{1};
};

}  // namespace tinylamb

#endif  // TINYLAMB_SCHEMA_HPP
