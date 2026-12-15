/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_ROW_POSITION_HPP
#define TINYLAMB_ROW_POSITION_HPP

#include <cstring>
#include <ostream>

#include "common/constants.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/hash.hpp"
#include "common/serdes.hpp"

namespace tinylamb {

struct RowPosition {
  // Returns invalid position.
  RowPosition() = default;
  RowPosition(page_id_t pid, slot_t sl) : page_id(pid), slot(sl) {}

  page_id_t page_id = ~0LLU;
  slot_t slot =
      static_cast<slot_t>(~0);  // Avoids int-narrowing under -Wsign-conversion.

  [[nodiscard]] bool IsValid() const {
    return page_id != ~0LLU && slot != static_cast<slot_t>(~0);
  }

  friend std::ostream& operator<<(std::ostream& o, const RowPosition& p) {
    o << "{" << p.page_id << ": " << p.slot << "}";
    return o;
  }
  bool operator==(const RowPosition& rhs) const = default;
  bool operator!=(const RowPosition& rhs) const = default;
  friend Encoder& operator<<(Encoder& a, const RowPosition& rp) {
    a << rp.page_id << rp.slot;
    return a;
  }
  friend Decoder& operator>>(Decoder& a, RowPosition& rp) {
    a >> rp.page_id >> rp.slot;
    return a;
  }

  [[nodiscard]] std::string Serialize() const {
    std::string s(Size(), '\0');
    SerializePID(s.data(), page_id);
    SerializeSlot(s.data() + sizeof(page_id), slot);
    return s;
  }
  size_t Deserialize(const char* src) {
    const char* const original_offset = src;
    src += DeserializePID(src, &page_id);
    src += DeserializeSlot(src, &slot);
    return static_cast<size_t>(src - original_offset);
  }

  static constexpr size_t Size() { return sizeof(page_id) + sizeof(slot); }
};

}  // namespace tinylamb

namespace std {

template <>
class hash<tinylamb::RowPosition> {
 public:
  uint64_t operator()(const tinylamb::RowPosition& target) const {
    return tinylamb::SplitMix64Finalizer(tinylamb::HashCombine64(
        target.page_id, static_cast<uint64_t>(target.slot)));
  }
};

}  // namespace std

#endif  // TINYLAMB_ROW_POSITION_HPP
