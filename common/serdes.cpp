/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/serdes.hpp"

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <string_view>

#include "common/constants.hpp"
#include "common/log_message.hpp"

namespace tinylamb {

size_t SerializeStringView(char* pos, std::string_view bin) {
  // Upstream validation enforces <= 64KiB strings; overflowing here is fatal.
  if (bin.size() > std::numeric_limits<bin_size_t>::max()) {
    LOG(FATAL) << "string too long to serialize: " << bin.size();
    abort();
  }
  const auto len = static_cast<bin_size_t>(bin.size());
  SerializeU16(pos, len);
  if (!bin.empty()) {
    std::memcpy(pos + sizeof(len), bin.data(), bin.size());
  }
  return sizeof(len) + bin.size();
}

size_t DeserializeStringView(const char* pos, const char* end,
                             std::string_view* out) {
  if (pos == nullptr || end == nullptr || end < pos) {
    return 0;
  }
  const auto avail = static_cast<size_t>(end - pos);
  if (avail < sizeof(bin_size_t)) {
    return 0;
  }
  bin_size_t len = 0;
  DeserializeU16(pos, &len);
  if (avail - sizeof(bin_size_t) < len) {
    return 0;
  }
  *out = {pos + sizeof(len), len};
  return sizeof(len) + len;
}

}  // namespace tinylamb
