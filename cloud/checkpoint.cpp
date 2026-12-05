// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include <iostream>

#include "database/database.hpp"

int main(int argc, char** argv) {
  if (argc != 2) {
    return 2;
  }
  auto database = tinylamb::Database::Create(argv[1], 1, true);
  if (!database.HasValue()) {
    std::cerr << database.GetStatus() << '\n';
    return 1;
  }
  auto checkpoint = database.Value()->WriteCheckpoint(false);
  if (!checkpoint.HasValue()) {
    std::cerr << checkpoint.GetStatus() << '\n';
    return 1;
  }
  return 0;
}
