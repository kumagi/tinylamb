// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <unordered_map>
#include <unordered_set>

#include "cloud/flock/catalog_worker.hpp"

namespace tinylamb::flock {

// A JSON scalar is also an unambiguous single-line lookup token. The
// planner admits NULL, integer and binary-collation string keys only.
inline std::string CountKey(const Value& key) {
  if (key.IsNull()) return "null";
  if (key.type == ValueType::kInt64) {
    return key.IsUnsigned()
               ? std::to_string(static_cast<uint64_t>(key.AsInt64()))
               : std::to_string(key.AsInt64());
  }
  if (key.type == ValueType::kVarChar && !key.Collation() && !key.IsInterval())
    return json_text::EncodeJsonString(key.AsStringView());
  throw std::invalid_argument("invalid count key");
}

// Filter completed partial states by the collectively nominated group keys.
// The expensive group expression has already been evaluated by the executor.
inline void MapSelected(Database& db, const std::string& sql, size_t slot,
                        const char* keys_file) {
  std::ifstream file(keys_file);
  if (!file) throw std::runtime_error("missing group candidates");
  std::unordered_set<std::string> keys;
  for (std::string line; std::getline(file, line);) {
    keys.insert(std::move(line));
    if (keys.size() > 2048) throw std::runtime_error("too many candidates");
  }
  if (!file.eof()) throw std::runtime_error("cannot read group candidates");
  auto ctx = db.BeginReadOnlyContext();
  SqlEngine engine(db);
  auto result = Take(engine.Execute(ctx, sql));
  StreamRows([&](Row& row) {
    while (result.Next(&row)) {
      if (slot >= row.Count()) throw std::runtime_error("invalid group slot");
      if (keys.contains(CountKey(row[slot]))) return true;
    }
    Check(result.GetStatus());
    return false;
  });
  Check(ctx.PreCommit());
}

// Keep a bounded prefix of the (group, distinct value) states while
// computing exact local group counts. If any rank exceeds the budget, all
// ranks drain their original cursors, including the prefix, without pruning.
inline void PairWinners(Database& db, const std::string& sql, size_t slot) {
  auto ctx = db.BeginReadOnlyContext();
  SqlEngine engine(db);
  auto result = Take(engine.Execute(ctx, sql));
  std::vector<Row> prefix;
  std::unordered_map<std::string, int64_t> counts;
  Row row;
  size_t bytes = 0;
  while (bytes < (1U << 20) && prefix.size() < 4096 && counts.size() < 1024 &&
         result.Next(&row)) {
    if (slot >= row.Count() || row[slot].type != ValueType::kInt64 ||
        row[slot].AsInt64() < 1)
      throw std::runtime_error("invalid pair count");
    bytes += EstimateRowMemoryBytes(row);
    auto& count = counts[CountKey(row[0])];
    if (__builtin_add_overflow(count, row[slot].AsInt64(), &count))
      throw std::overflow_error("pair count overflow");
    prefix.push_back(std::move(row));
  }
  Check(result.GetStatus());
  const bool complete =
      bytes < (1U << 20) && prefix.size() < 4096 && counts.size() < 1024;
  if (complete) {
    std::ostringstream offer;
    offer << '[';
    bool first = true;
    for (const auto& [key, count] : counts) {
      offer << (first ? "" : ",") << '[' << json_text::EncodeJsonString(key)
            << ',' << count << ']';
      first = false;
    }
    offer << ']';
    std::cout << (offer.tellp() <= 65536 ? offer.str() : "null") << std::endl;
  } else {
    std::cout << "null" << std::endl;
  }
  std::string command;
  if (!std::getline(std::cin, command))
    throw std::runtime_error("missing pair decision");
  const bool all = command == "all";
  std::unordered_set<std::string> winners;
  if (!all) {
    if (!complete || command != "keys")
      throw std::runtime_error("invalid pair decision");
    for (std::string key; std::getline(std::cin, key);) {
      if (!winners.insert(key).second || winners.size() > 128)
        throw std::runtime_error("invalid pair winner");
    }
  }
  size_t i = 0;
  StreamRows([&](Row& out) {
    while (i < prefix.size()) {
      auto& next = prefix[i++];
      if (all || winners.contains(CountKey(next[0]))) {
        out = std::move(next);
        return true;
      }
    }
    return !complete && result.Next(&out);
  });
  Check(result.GetStatus());
  Check(ctx.PreCommit());
}

inline void ThresholdCount(Database& db, const std::string& mapper, size_t k) {
  constexpr size_t kMaxKeys = 1024;
  constexpr size_t kPrefixBytes = 64 << 10;
  if (!k || k > kMaxKeys) throw std::invalid_argument("invalid count limit");
  auto ctx = db.BeginReadOnlyContext();
  SqlEngine engine(db);
  auto result = Take(engine.Execute(ctx, mapper + " ORDER BY 2 DESC"));
  Row next;
  auto advance = [&] {
    bool more = result.Next(&next);
    Check(result.GetStatus());
    if (more && (next.Count() != 2 || next[1].type != ValueType::kInt64 ||
                 next[1].AsInt64() < 1))
      throw std::runtime_error("invalid grouped count");
    return more;
  };
  bool more = advance();
  std::vector<Row> prefix;
  size_t bytes = 0;
  auto consume = [&] {
    bytes += EstimateRowMemoryBytes(next);
    prefix.push_back(std::move(next));
    more = advance();
  };
  while (more && prefix.size() < k && bytes <= kPrefixBytes) consume();
  std::cout << (prefix.size() == k ? prefix.back()[1].AsInt64() : 0)
            << std::endl;
  int64_t cutoff;
  if (!(std::cin >> cutoff) || cutoff < 1)
    throw std::runtime_error("invalid cutoff");
  while (more && next[1].AsInt64() >= cutoff && prefix.size() < kMaxKeys &&
         bytes <= kPrefixBytes)
    consume();
  if (bytes > kPrefixBytes || (more && next[1].AsInt64() >= cutoff)) {
    std::cout << "null" << std::endl;
  } else {
    std::cout << '[';
    bool first = true;
    for (const Row& r : prefix) {
      if (r[1].AsInt64() < cutoff) break;
      std::cout << (first ? "" : ",") << '['
                << json_text::EncodeJsonString(CountKey(r[0])) << ','
                << r[1].AsInt64() << ']';
      first = false;
    }
    std::cout << ']' << std::endl;
  }
  std::string command;
  if (!(std::cin >> command))
    throw std::runtime_error("missing count decision");
  if (command == "all") {
    size_t i = 0;
    StreamRows([&](Row& row) {
      if (i < prefix.size()) {
        row = std::move(prefix[i++]);
        return true;
      }
      if (!more) return false;
      row = std::move(next);
      more = advance();
      return true;
    });
  } else {
    size_t n;
    if (command != "find" || !(std::cin >> n) || n > kMaxKeys * 2)
      throw std::runtime_error("invalid count lookup");
    std::string token;
    std::getline(std::cin, token);
    std::unordered_map<std::string, size_t> missing;
    std::vector<int64_t> counts(n);
    for (size_t i = 0; i < n; ++i) {
      if (!std::getline(std::cin, token) || !missing.emplace(token, i).second)
        throw std::runtime_error("invalid count token");
    }
    auto match = [&](const Row& row) {
      auto it = missing.find(CountKey(row[0]));
      if (it != missing.end()) {
        counts[it->second] = row[1].AsInt64();
        missing.erase(it);
      }
    };
    for (const Row& row : prefix) {
      if (missing.empty()) break;
      match(row);
    }
    while (!missing.empty() && more) {
      match(next);
      if (!missing.empty()) more = advance();
    }
    std::cout << '[';
    for (size_t i = 0; i < n; ++i) std::cout << (i ? "," : "") << counts[i];
    std::cout << ']' << std::endl;
  }
  Check(ctx.PreCommit());
}
}  // namespace tinylamb::flock
