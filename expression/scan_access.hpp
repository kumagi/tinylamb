/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_SCAN_ACCESS_HPP
#define TINYLAMB_EXPRESSION_SCAN_ACCESS_HPP
#include <utility>
#include <vector>

#include "common/platform/process.hpp"
#include "common/string_util.hpp"
#include "expression/expression.hpp"
#include "type/schema.hpp"
namespace tinylamb {
class Index;
// Both binding and execution must apply the same projection policy.
[[nodiscard]] inline bool ScanProjectionEnabled() {
  const char* raw = platform::GetEnv("TINYLAMB_SCAN_PROJECTION");
  const std::string_view v(raw != nullptr ? raw : "");
  return raw == nullptr || (v != "0" && !IdentifierEquals(v, "false") &&
                            !IdentifierEquals(v, "off"));
}

struct ReboundIndexKeys {
  std::vector<Value> begin_key;
  std::vector<Value> end_key;
  std::vector<std::pair<std::vector<Value>, std::vector<Value>>> point_ranges;
};

[[nodiscard]] ReboundIndexKeys ReboundIndexKeysFromPredicate(
    const Expression& predicate, const Schema& schema, const Index& index,
    bool want_points);

}  // namespace tinylamb
#endif
