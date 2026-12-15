/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_ROW_HPP
#define TINYLAMB_ROW_HPP

#include <cstring>
#include <optional>
#include <tuple>
#include <utility>
#include <vector>

#include "common/exc_shim.hpp"
#include "common/status_or.hpp"
#include "type/out_of_line_ref.hpp"
#include "type/value.hpp"

namespace tinylamb {
class Schema;

// Precomputed projected-decode plan for strictly-ascending schema projections.
struct RowDecodePlan {
  static constexpr size_t kNoSlot = static_cast<size_t>(-1);
  slot_t stored_count{0};
  size_t kept_count{0};
  std::vector<ValueType> stored_types;
  std::vector<size_t> stored_slot;
  // Sized to schema.ColumnCount() so ext-header validation rejects OOL refs on
  // unprojected INTERVAL columns too.
  std::vector<uint8_t> column_is_interval;
  std::vector<uint8_t> slot_unsigned;
  std::vector<uint8_t> slot_interval;
  std::vector<uint8_t> slot_collation;
  std::vector<uint8_t> slot_vector;
  bool all_fixed{false};
  bool has_unsigned{false};
  bool has_interval{false};
  bool has_collation{false};
  bool has_vector{false};

  [[nodiscard]] static StatusOr<RowDecodePlan> Build(
      const Schema& schema, const std::vector<slot_t>& kept);
};

struct Row {
  Row() = default;
  Row(std::initializer_list<Value> v) : values_(v) {}
  explicit Row(std::vector<Value> v) : values_(std::move(v)) {}
  Row(const Row&) = default;
  Row(Row&&) = default;
  Row& operator=(const Row&) = default;
  Row& operator=(Row&&) = default;
  ~Row() = default;

  Value& operator[](size_t i) { return values_[i]; }
  const Value& operator[](size_t i) const { return values_[i]; }
  [[nodiscard]] size_t Count() const { return values_.size(); }
  [[nodiscard]] Status CheckSerializable() const;
  [[nodiscard]] Status CheckLogicalSerializable(const Schema& sc) const;
  // True when image starts with kRowExtHeaderSentinel (0x8000).
  [[nodiscard]] static bool HasOutOfLineRefs(std::string_view image) noexcept;
  [[nodiscard]] static StatusOr<std::vector<OutOfLineRef>> ExtractOutOfLineRefs(
      std::string_view image, const Schema& sc);
  [[nodiscard]] size_t SizeWithOutOfLine(
      const std::vector<OutOfLineRef>& refs) const;
  // `refs` must be strictly ascending by column slot, non-null, and non-empty.
  size_t SerializeWithOutOfLine(const std::vector<OutOfLineRef>& refs,
                                char* dst) const;
  size_t Serialize(char* dst) const;
  [[nodiscard]] StatusOr<size_t> TryDeserialize(const char* src,
                                                const Schema& sc);
  [[nodiscard]] StatusOr<size_t> TryDeserializeWithResolver(
      std::string_view src, const Schema& sc,
      const OutOfLineResolver* resolver);
  // Storage column slots must be strictly ascending and in range.
  [[nodiscard]] StatusOr<size_t> TryDeserializeProjected(
      const char* src, const Schema& sc, const std::vector<slot_t>& columns);
  [[nodiscard]] StatusOr<size_t> TryDeserializeProjectedWithResolver(
      std::string_view src, const Schema& sc,
      const std::vector<slot_t>& columns, const OutOfLineResolver* resolver);
  [[nodiscard]] StatusOr<size_t> TryDeserializeSparse(
      const char* src, const Schema& sc, const std::vector<slot_t>& columns);
  [[nodiscard]] StatusOr<size_t> TryDeserializeSparseWithResolver(
      std::string_view src, const Schema& sc,
      const std::vector<slot_t>& columns, const OutOfLineResolver* resolver);
  [[nodiscard]] StatusOr<size_t> TryDeserializePlanned(
      const char* src, const RowDecodePlan& plan);
  [[nodiscard]] StatusOr<size_t> TryDeserializePlannedWithResolver(
      std::string_view src, const RowDecodePlan& plan,
      const OutOfLineResolver* resolver);

  size_t Deserialize(const char* src, const Schema& sc) {
    return ExcShimUnwrap(TryDeserialize(src, sc), "Row::Deserialize");
  }
  size_t DeserializeProjected(const char* src, const Schema& sc,
                              const std::vector<slot_t>& columns) {
    return ExcShimUnwrap(TryDeserializeProjected(src, sc, columns),
                         "Row::DeserializeProjected");
  }
  size_t DeserializeBounded(const char* src, size_t max_len, const Schema& sc);
  [[nodiscard]] static size_t PeekSerializedSize(const char* src,
                                                 size_t max_len,
                                                 const Schema& sc);
  [[nodiscard]] static StatusOr<std::optional<int64_t>> TryPeekInteger(
      const char* src, const Schema& sc, slot_t column);
  [[nodiscard]] size_t Size() const;
  [[nodiscard]] std::string ToString() const;
  [[nodiscard]] StatusOr<std::string> TryEncodeMemcomparableFormat() const;
  [[nodiscard]] Status TryDecodeMemcomparableFormat(std::string_view src);
  [[nodiscard]] std::string EncodeMemcomparableFormat() const {
    return ExcShimUnwrap(TryEncodeMemcomparableFormat(),
                         "Row::EncodeMemcomparableFormat");
  }
  [[nodiscard]] std::string EncodeKeyMemcomparableFormat(
      const Schema& sc) const;
  void DecodeMemcomparableFormat(std::string_view src) {
    const Status status = TryDecodeMemcomparableFormat(src);
    if (status != Status::kSuccess) {
      detail::ExcShimThrow("Row::DecodeMemcomparableFormat", status);
    }
  }
  void DecodeMemcomparableFormatBounded(std::string_view src) {
    DecodeMemcomparableFormat(src);
  }
  void Clear() { values_.clear(); }
  [[nodiscard]] bool IsValid() const { return !values_.empty(); }
  [[nodiscard]] StatusOr<Row> TryExtract(const std::vector<slot_t>& elms) const;
  [[nodiscard]] Row Extract(const std::vector<slot_t>& elms) const {
    return ExcShimUnwrap(TryExtract(elms), "Row::Extract");
  }
  Row operator+(const Row& rhs) const;

  bool operator==(const Row& rhs) const = default;
  bool operator!=(const Row& rhs) const { return !operator==(rhs); }
  friend std::ostream& operator<<(std::ostream& o, const Row& r);
  friend Encoder& operator<<(Encoder& e, const Row& r);
  friend Decoder& operator>>(Decoder& d, Row& r);

  std::vector<Value> values_;
};

}  // namespace tinylamb

namespace std {
template <>
class hash<tinylamb::Row> {
 public:
  uint64_t operator()(const tinylamb::Row& row) const;
};
}  // namespace std

#endif  // TINYLAMB_ROW_HPP
