/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TEST_UTIL_HPP
#define TINYLAMB_TEST_UTIL_HPP

#include <algorithm>
#include <cstdint>
#include <cstdio>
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

namespace tinylamb {
class Transaction;

template <typename Engine = std::mt19937>
Engine SeededTestRng(typename Engine::result_type seed) {
  return Engine(seed);
}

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

// Removes WAL `log_path` plus all `<log_path>.<digits>` segments.
inline void RemoveLogAndSegments(const std::string& log_path) {
  std::ignore = std::remove(log_path.c_str());
  std::ignore = std::remove((log_path + ".meta").c_str());
  std::ignore = std::remove((log_path + ".meta.tmp").c_str());
  const std::filesystem::path base(log_path);
  const std::filesystem::path dir =
      base.has_parent_path() ? base.parent_path() : std::filesystem::path(".");
  const std::string prefix = base.filename().string() + ".";
  std::error_code ec;
  std::filesystem::directory_iterator it(dir, ec);
  if (ec) {
    return;
  }
  for (const auto& entry : it) {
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

class ScopedEnvVar {
 public:
  ScopedEnvVar(const char* key, const char* value) : key_(key) {
    if (const char* prev = platform::GetEnv(key)) {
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
      platform::SetEnv(key_.c_str(), prev_.c_str(), 1);
    } else {
      platform::UnsetEnv(key_.c_str());
    }
  }
  void Set(const char* value) {
    if (value != nullptr) {
      platform::SetEnv(key_.c_str(), value, 1);
    } else {
      platform::UnsetEnv(key_.c_str());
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

template <typename T>
void DumpLogTxn(const T& obj, tinylamb::Transaction& txn, int indent = 0) {
  std::ostringstream oss;
  obj.Dump(txn, oss, indent);
  LOG(INFO) << oss.str();
}

#endif  // TINYLAMB_TEST_UTIL_HPP
