/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <array>
#include <cstddef>
#include <filesystem>
#include <fstream>
#include <ios>
#include <iterator>
#include <string>
#include <string_view>
#include <system_error>

#include "common/log_message.hpp"
#include "server/postgres_protocol_fuzzer.hpp"

namespace {
void TestCase(std::string_view input) {
  tinylamb::Try(reinterpret_cast<const uint8_t*>(input.data()), input.size(),
                true);
}
}  // namespace

int main(int argc, char** argv) {
  if (argc < 2) {
    LOG(FATAL) << "set test file.";
    return 1;
  }
  std::filesystem::path target_dir(argv[1]);

  // T3946: the throwing constructor turns a missing/renamed replay dir
  // into an uncaught filesystem_error stack dump; report it as the usage
  // error it is and exit nonzero.
  std::error_code dir_ec;
  std::filesystem::directory_iterator dir(target_dir, dir_ec);
  if (dir_ec) {
    LOG(ERROR) << "cannot open directory " << target_dir << ": "
               << dir_ec.message();
    return 1;
  }
  constexpr std::uintmax_t kMaxReplayFileBytes = 16ULL * 1024 * 1024;
  for (const auto& file : dir) {
    std::error_code size_ec;
    const std::uintmax_t sz = std::filesystem::file_size(file.path(), size_ec);
    if (size_ec) {
      LOG(ERROR) << "cannot stat: " << file.path() << ": " << size_ec.message();
      return 1;
    }
    if (sz > kMaxReplayFileBytes) {
      LOG(ERROR) << "replay file too large (" << sz << " > "
                 << kMaxReplayFileBytes << "): " << file.path();
      return 1;
    }
    std::ifstream case_data(file.path(), std::ios::in | std::ios::binary);
    if (!case_data) {
      // Skipping an unreadable regression file would let main() return 0 and
      // report a false green.
      LOG(ERROR) << "cannot open: " << file.path();
      return 1;
    }
    std::string file_content;
    file_content.reserve(static_cast<size_t>(sz));
    std::array<char, 65536> buf{};
    while (case_data) {
      case_data.read(buf.data(), static_cast<std::streamsize>(buf.size()));
      const std::streamsize got = case_data.gcount();
      if (got > 0) {
        if (file_content.size() + static_cast<size_t>(got) >
            kMaxReplayFileBytes) {
          LOG(ERROR) << "replay file grew past limit: " << file.path();
          return 1;
        }
        file_content.append(buf.data(), static_cast<size_t>(got));
      }
    }
    if (case_data.bad() || !case_data.eof()) {
      LOG(ERROR) << "read failed: " << file.path();
      return 1;
    }
    // Keep the current file in stderr: a batch replay aborting on one of many
    // .test files must still say which input caused the failure.
    LOG(INFO) << "test: " << file.path();
    TestCase(file_content);
  }
  return 0;
}
