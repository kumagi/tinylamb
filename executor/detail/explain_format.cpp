/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/explain_format.hpp"

#include <array>
#include <cstddef>
#include <iomanip>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>

namespace tinylamb::relational_detail {

std::string IndentLines(std::string_view text, int spaces) {
  std::string out;
  const auto n = static_cast<size_t>(spaces);
  for (size_t i = 0; i < text.size();) {
    const size_t nl = text.find('\n', i);
    out.append(n, ' ');
    if (nl == std::string_view::npos) {
      return out.append(text.substr(i));
    }
    out.append(text.substr(i, nl - i + 1));
    i = nl + 1;
  }
  return out;
}

std::string FormatBytes(size_t bytes) {
  std::ostringstream out;
  constexpr std::array<std::pair<size_t, const char*>, 3> kUnits = {
      {{size_t{1} << 30, "GiB"}, {size_t{1} << 20, "MiB"}, {1024, "KiB"}}};
  for (auto [unit, label] : kUnits) {
    if (bytes >= unit) {
      out << std::fixed << std::setprecision(1)
          << (static_cast<double>(bytes) / static_cast<double>(unit)) << label;
      return out.str();
    }
  }
  return std::to_string(bytes) + "B";
}

}  // namespace tinylamb::relational_detail
