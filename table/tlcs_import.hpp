// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <vector>

#include "common/status_or.hpp"

namespace tinylamb {

// A non-null column in an offline import block. Numeric values use native
// int64 words (double bit patterns for FLOAT64), strings use exclusive ends.
struct ImportColumn {
  std::vector<int64_t> words;
  std::vector<uint8_t> bytes;
  std::vector<uint32_t> ends;
};

struct ImportBlock {
  uint32_t rows{};
  std::vector<ImportColumn> columns;
};

// read(i) can run concurrently for distinct i. Ordinals are physical order.
struct TlcsImportSource {
  size_t blocks;
  size_t workers;
  std::function<Status(size_t, ImportBlock&)> read;
  // For a forward-only source, blocks is an upper bound. The owner calls
  // prepare(first, capacity) serially before each wave. Return 0 at EOF.
  // Prepared data stays valid until every read in that wave has finished.
  std::function<StatusOr<size_t>(size_t, size_t)> prepare{};
};
}  // namespace tinylamb
