/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <string>
#include <vector>

#include "common/constants.hpp"
#include "common/log_message.hpp"
#include "recovery/logger_fuzzer.hpp"

int main(int argc, char** argv) {
  if (argc < 2) {
    std::cout << "set target file path\n";
    return 1;
  }
  std::filesystem::path file(argv[1]);
  std::ifstream case_data(file, std::ios::in | std::ios::binary);
  if (!case_data.is_open()) {
    LOG(ERROR) << "cannot open fuzz case: " << file;
    return 1;
  }
  std::vector<char> content((std::istreambuf_iterator<char>(case_data)),
                            std::istreambuf_iterator<char>());
  LOG(INFO) << "test file: " << file << " (" << content.size() << " bytes)";
  tinylamb::Try(reinterpret_cast<const uint8_t*>(content.data()),
                content.size(), true);
  LOG(INFO) << "successfully finished.";
  return 0;
}
