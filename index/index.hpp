/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_INDEX_HPP
#define TINYLAMB_INDEX_HPP

#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/serdes.hpp"
#include "index/index_schema.hpp"

namespace tinylamb {
struct Row;
class Encoder;
class Decoder;

class Index {
 public:
  Index() = default;
  Index(std::string_view name, std::vector<slot_t> key, page_id_t pid,
        std::vector<slot_t> include = {}, IndexMode mode = IndexMode::kUnique)
      : sc_(name, std::move(key), std::move(include), mode), pid_(pid) {}

  [[nodiscard]] std::string GenerateKey(const Row& row) const;
  [[nodiscard]] bool IsUnique() const { return sc_.IsUnique(); }
  [[nodiscard]] bool StoresSingleValue() const {
    return sc_.StoresSingleValue();
  }
  [[nodiscard]] bool RetainsDeletedEntries() const {
    return sc_.RetainsDeletedEntries();
  }
  [[nodiscard]] bool IsSearch() const { return sc_.IsSearch(); }
  [[nodiscard]] page_id_t Root() const { return pid_; }
  [[nodiscard]] std::unordered_set<slot_t> CoveredColumns() const;
  friend Encoder& operator<<(Encoder& a, const Index& idx);
  friend Decoder& operator>>(Decoder& e, Index& idx);
  bool operator==(const Index& rhs) const = default;
  void Dump(std::ostream& o) const;
  friend std::ostream& operator<<(std::ostream& o, const Index& rhs);

  IndexSchema sc_;
  page_id_t pid_{};
};

}  // namespace tinylamb

#endif  // TINYLAMB_INDEX_HPP
