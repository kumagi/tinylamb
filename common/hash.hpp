#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace tinylamb {

// Stafford variant 13 (Mix13) 64-bit bit-mixer / finalizer.
// Preserves the bit-exact mixing sequence used by SplitMix64 after increment.
inline constexpr uint64_t SplitMix64Finalizer(uint64_t z) noexcept {
  z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
  z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
  return z ^ (z >> 31);
}

// Standard SplitMix64 mixing function (golden-ratio Weyl step + Mix13).
inline constexpr uint64_t SplitMix64(uint64_t x) noexcept {
  return SplitMix64Finalizer(x + 0x9E3779B97F4A7C15ULL);
}

// MurmurHash3 64-bit finalizer (fmix64).
inline constexpr uint64_t Fmix64(uint64_t k) noexcept {
  k ^= k >> 33;
  k *= 0xFF51AFD7ED558CCDULL;
  k ^= k >> 33;
  k *= 0xC4CEB9FE1A85EC53ULL;
  k ^= k >> 33;
  return k;
}

// 64-bit FNV-1a hash over raw byte slices.
inline constexpr uint64_t Fnv1a64(
    const void* data, size_t size,
    uint64_t seed = 14695981039346656037ULL) noexcept {
  uint64_t h = seed;
  const auto* bytes = static_cast<const unsigned char*>(data);
  for (size_t i = 0; i < size; ++i) {
    h ^= static_cast<uint64_t>(bytes[i]);
    h *= 1099511628211ULL;
  }
  return h;
}

inline constexpr uint64_t Fnv1a64(
    std::string_view sv, uint64_t seed = 14695981039346656037ULL) noexcept {
  uint64_t h = seed;
  for (unsigned char c : sv) {
    h ^= static_cast<uint64_t>(c);
    h *= 1099511628211ULL;
  }
  return h;
}

// 64-bit hash combination (Boost/Wyhash-style golden ratio avalanche fold).
inline constexpr uint64_t HashCombine64(uint64_t h1, uint64_t h2) noexcept {
  return h1 ^ (h2 + 0x9E3779B97F4A7C15ULL + (h1 << 6) + (h1 >> 2));
}

}  // namespace tinylamb
