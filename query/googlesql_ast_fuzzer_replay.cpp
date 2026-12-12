/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <ios>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "common/log_message.hpp"
#include "query/googlesql_ast_fuzzer.hpp"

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
  // Stable, filtered input set: collector sidecars (.report.txt/.test/.sql)
  // are not AST dumps, and directory_iterator order is filesystem-dependent.
  std::vector<std::filesystem::path> inputs;
  std::error_code iter_ec;
  std::error_code increment_ec;
  const std::filesystem::directory_iterator end;
  // A range-based for has no error_code overload for increment(), so an I/O
  // failure midway through the enumeration would quietly truncate the replay
  // set. Drive the iterator explicitly and fail loudly on every increment.
  while (dir != end) {
    const auto& path = dir->path();
    const std::string name = path.filename().string();
    bool keep = true;
    if (!dir->is_regular_file(iter_ec)) {
      if (iter_ec) {
        // A failed stat() would silently shrink the replay set and make
        // "all regressions replayed" a false claim -- fail loudly instead.
        LOG(ERROR) << "cannot stat directory entry " << path << ": "
                   << iter_ec.message();
        return 1;
      }
      keep = false;
    }
    if (name.ends_with(".report.txt") || name.ends_with(".test") ||
        name.ends_with(".sql") || name.ends_with(".log")) {
      keep = false;
    }
    if (keep) {
      inputs.push_back(path);
    }
    dir.increment(increment_ec);
    if (increment_ec) {
      LOG(ERROR) << "cannot enumerate directory " << target_dir << ": "
                 << increment_ec.message();
      return 1;
    }
  }
  std::sort(inputs.begin(), inputs.end());
  constexpr uintmax_t kMaxReplayFileBytes = 16ULL << 20;
  for (const auto& file : inputs) {
    std::error_code size_ec;
    const uintmax_t expected_size = std::filesystem::file_size(file, size_ec);
    if (size_ec) {
      LOG(ERROR) << "cannot stat size of " << file << ": " << size_ec.message();
      return 1;
    }
    if (expected_size > kMaxReplayFileBytes) {
      LOG(ERROR) << "replay file exceeds size limit (" << expected_size << " > "
                 << kMaxReplayFileBytes << "): " << file;
      return 1;
    }
    std::ifstream case_data(file, std::ios::in | std::ios::binary);
    if (!case_data) {
      // Skipping an unreadable regression would still let main() return 0 and
      // report a false green, so treat a truncated replay set as a failure.
      LOG(ERROR) << "cannot open: " << file;
      return 1;
    }
    // Formatted extraction stops at the first whitespace; fuzz inputs are
    // binary and must be replayed verbatim. Read bounded chunks and verify
    // EOF/stream state so I/O failures or silent truncation never pass green.
    std::string file_content;
    file_content.reserve(static_cast<size_t>(expected_size));
    std::array<char, 8192> buf{};
    while (
        case_data.read(buf.data(), static_cast<std::streamsize>(buf.size())) ||
        case_data.gcount() > 0) {
      const auto n = static_cast<size_t>(case_data.gcount());
      if (file_content.size() + n > kMaxReplayFileBytes) {
        LOG(ERROR) << "replay file grew past size limit: " << file;
        return 1;
      }
      file_content.append(buf.data(), n);
      if (case_data.eof()) {
        break;
      }
    }
    if (case_data.bad() || (!case_data.eof() && case_data.fail())) {
      LOG(ERROR) << "read error while reading: " << file;
      return 1;
    }
    LOG(ERROR) << "test: " << file;
    TestCase(file_content);
  }
  return 0;
}
