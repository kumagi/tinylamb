/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_SCHEMA_HPP
#define TINYLAMB_SCHEMA_HPP

#include <atomic>
#include <cassert>
#include <cstdint>
#include <limits>
#include <unordered_set>
#include <vector>

#include "common/log_message.hpp"
#include "common/value_type.hpp"
#include "type/column.hpp"

namespace tinylamb {

class Schema {
 public:
  // Top bit of 16-bit row column count is the null-bitmap flag.
  static constexpr slot_t kMaxColumns =
      static_cast<slot_t>((slot_t{1} << 15) - 1);

  Schema();
  Schema(const Schema& other);
  Schema(Schema&& other) noexcept;
  Schema& operator=(const Schema& other);
  Schema& operator=(Schema&& other) noexcept;
  ~Schema() = default;

  Schema(std::string_view schema_name, std::vector<Column> columns,
         uint16_t key_column_index = 0, uint64_t schema_version = 0);
  [[nodiscard]] slot_t ColumnCount() const {
    return static_cast<slot_t>(std::min<size_t>(columns_.size(), kMaxColumns));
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
  [[nodiscard]] uint16_t KeyColumnIndex() const { return key_column_index_; }
  [[nodiscard]] uint64_t SchemaVersion() const { return schema_version_; }
  [[nodiscard]] bool AllFixedWidthCells() const {
    return all_fixed_cache_ == 1;
  }

  [[nodiscard]] Schema WithName(std::string_view name) const;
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
  void CopyMetaFrom(const Schema& other) noexcept;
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
