/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "index.hpp"

#include <ostream>
#include <string>
#include <unordered_set>

#include "common/constants.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "type/row.hpp"

namespace tinylamb {

std::string Index::GenerateKey(const Row& row) const {
  return sc_.GenerateKey(row);
}

std::unordered_set<slot_t> Index::CoveredColumns() const {
  std::unordered_set<slot_t> ret(sc_.key_.begin(), sc_.key_.end());
  ret.insert(sc_.include_.begin(), sc_.include_.end());
  return ret;
}

Encoder& operator<<(Encoder& a, const Index& idx) {
  return a << idx.sc_ << idx.pid_;
}

Decoder& operator>>(Decoder& e, Index& idx) { return e >> idx.sc_ >> idx.pid_; }

void Index::Dump(std::ostream& o) const {
  o << "Index: " << sc_ << " Root: " << pid_;
}

std::ostream& operator<<(std::ostream& o, const Index& rhs) {
  rhs.Dump(o);
  return o;
}

}  // namespace tinylamb
