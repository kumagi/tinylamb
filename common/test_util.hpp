/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef TINYLAMB_TEST_UTIL_HPP
#define TINYLAMB_TEST_UTIL_HPP

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <locale>
#include <random>
#include <ranges>
#include <sstream>
#include <stdexcept>
#include <string>

#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/log_message.hpp"
#include "common/platform/process.hpp"
#include "gtest/gtest.h"
#include "serdes.hpp"

namespace tinylamb {
class Transaction;  // forward declaration for DumpLogTxn helper

// Fixed seeds keep generated test cases reproducible across runs.
template <typename Engine = std::mt19937>
Engine SeededTestRng(typename Engine::result_type seed) {
  return Engine(seed);
}

// CTest runs each case in its own process. Restore the locale even when an
// assertion returns early from a case.
class ScopedTestLocale {
 public:
  explicit ScopedTestLocale(const char* name) {
    try {
      std::locale::global(std::locale(name));
      active_ = true;
    } catch (const std::runtime_error&) {
      active_ = false;
    }
  }
  ScopedTestLocale(const ScopedTestLocale&) = delete;
  ScopedTestLocale& operator=(const ScopedTestLocale&) = delete;
  ScopedTestLocale(ScopedTestLocale&&) = delete;
  ScopedTestLocale& operator=(ScopedTestLocale&&) = delete;
  ~ScopedTestLocale() {
    if (active_) {
      std::locale::global(previous_);
    }
  }
  [[nodiscard]] bool Active() const { return active_; }

 private:
  std::locale previous_;
  bool active_{false};
};

// Removes the WAL file `log_path` plus every segment file the segmented
// logger may have created next to it (`<log_path>.<20-digit index>`).
// Tests that open a Logger directly (bypassing Database, whose cleanup env
// sweeps automatically) must call this from their TearDown or segment files
// leak into the working directory.
inline void RemoveLogAndSegments(const std::string& log_path) {
  std::ignore = std::remove(log_path.c_str());
  std::ignore = std::remove((log_path + ".meta").c_str());
  std::ignore = std::remove((log_path + ".meta.tmp").c_str());
  const std::filesystem::path base(log_path);
  const std::filesystem::path directory =
      base.has_parent_path() ? base.parent_path() : std::filesystem::path(".");
  const std::string prefix = base.filename().string() + ".";
  std::error_code ec;
  std::filesystem::directory_iterator it(directory, ec);
  if (ec) {
    return;
  }
  for (const std::filesystem::directory_entry& entry : it) {
    const std::string name = entry.path().filename().string();
    if (!name.starts_with(prefix)) {
      continue;
    }
    const std::string suffix = name.substr(prefix.size());
    if (!suffix.empty() && std::ranges::all_of(suffix, [](char c) {
          return c >= '0' && c <= '9';
        })) {
      std::filesystem::remove(entry.path(), ec);
    }
  }
}

// RAII guard for process environment variables in tests: saves the value `key`
// held on construction (or its absence), applies `value` (`nullptr` unsets),
// and restores the saved state on destruction — including on ASSERT failures.
// `Set` changes the live value mid-scope without touching the saved prior
// state, for tests that toggle a variable on and off.
class ScopedEnvVar {
 public:
  ScopedEnvVar(const char* key, const char* value) : key_(key) {
    if (const char* prev = ::tinylamb::platform::GetEnv(key)) {
      had_prev_ = true;
      prev_ = prev;
    }
    Set(value);
  }
  ScopedEnvVar(const ScopedEnvVar&) = delete;
  ScopedEnvVar& operator=(const ScopedEnvVar&) = delete;
  ScopedEnvVar(ScopedEnvVar&&) = delete;
  ScopedEnvVar& operator=(ScopedEnvVar&&) = delete;
  ~ScopedEnvVar() {
    if (had_prev_) {
      ::tinylamb::platform::SetEnv(key_.c_str(), prev_.c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv(key_.c_str());
    }
  }
  void Set(const char* value) {
    if (value != nullptr) {
      ::tinylamb::platform::SetEnv(key_.c_str(), value, 1);
    } else {
      ::tinylamb::platform::UnsetEnv(key_.c_str());
    }
  }

 private:
  std::string key_;
  bool had_prev_{false};
  std::string prev_;
};
}  // namespace tinylamb

#define ASSERT_SUCCESS(x) ASSERT_EQ(Status::kSuccess, x)
#define EXPECT_SUCCESS(x) EXPECT_EQ(Status::kSuccess, x)
#define ASSERT_FAIL(x) ASSERT_NE(Status::kSuccess, x)
#define EXPECT_FAIL(x) EXPECT_NE(Status::kSuccess, x)

template <typename T>
void SerializeDeserializeTest(const T& c) {
  std::stringstream ss;
  tinylamb::Encoder arc(ss);
  arc << c;

  tinylamb::Decoder ext(ss);
  T another;
  ext >> another;
  ASSERT_EQ(c, another);
}

template <typename T>
void DumpLog(const T& obj, int indent = 0) {
  std::ostringstream oss;
  obj.Dump(oss, indent);
  LOG(INFO) << oss.str();
}

// Variant for objects whose Dump signature takes a Transaction& (e.g.
// BPlusTree, Database). Routes the dump through LOG(INFO) instead of raw
// std::ostream.
template <typename T>
void DumpLogTxn(const T& obj, tinylamb::Transaction& txn, int indent = 0) {
  std::ostringstream oss;
  obj.Dump(txn, oss, indent);
  LOG(INFO) << oss.str();
}

#endif  // TINYLAMB_TEST_UTIL_HPP
