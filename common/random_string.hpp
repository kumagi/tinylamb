/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_RANDOM_STRING_HPP
#define TINYLAMB_RANDOM_STRING_HPP

#include <cstddef>
#include <random>
#include <string>
#include <string_view>

namespace tinylamb {

inline std::random_device& SeedGen() {
  // NOLINTNEXTLINE(cert-err58-cpp)
  static thread_local std::random_device seed_gen;
  return seed_gen;
}

inline std::mt19937& DeviceRandom() {
  // NOLINTNEXTLINE(cert-err58-cpp)
  static thread_local std::mt19937 device_random((std::random_device())());
  return device_random;
}

inline std::mt19937& SeededRandom() {
  // NOLINTNEXTLINE(cert-err58-cpp,cert-msc32-c,cert-msc51-cpp)
  static thread_local std::mt19937 seeded_random(4);
  return seeded_random;
}

// NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp)
inline void RandomStringInitialize() { SeededRandom() = std::mt19937(4); }

inline std::string RandomString(size_t len = 16, bool use_random = true) {
  static constexpr std::string_view kAlphanum =
      "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
  static thread_local std::uniform_int_distribution<size_t> dist(
      0, kAlphanum.size() - 1);
  auto& rng = use_random ? DeviceRandom() : SeededRandom();
  std::string ret;
  ret.reserve(len);
  for (size_t i = 0; i < len; ++i) {
    ret.push_back(kAlphanum[dist(rng)]);
  }
  return ret;
}

}  // namespace tinylamb

#endif  // TINYLAMB_RANDOM_STRING_HPP
