/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// Extra coverage for the self-contained digests in common/digest.hpp (RFC
// vectors, block-boundary inputs, incremental == one-shot) and ToHex.
#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <memory>
#include <ranges>
#include <string>
#include <string_view>
#include <unordered_map>

#include "common/digest.hpp"
#include "common/flat_hash_map.hpp"
#include "common/hash.hpp"
#include "common/json_string.hpp"

namespace tinylamb {

namespace {

// Classic RFC 1321 / 3174 / 4634 vectors plus a block-boundary input that
// exercises a 64-byte boundary for MD5, SHA-1, and SHA-256; SHA-512 uses
// 128-byte blocks, so this input remains a half-block case for that digest.
constexpr std::array<std::string_view, 4> kInputs = {
    "", "abc", "The quick brown fox jumps over the lazy dog",
    "0123456789012345678901234567890123456789012345678901234567890123"};

std::string OneShot(std::string_view input, int which) {
  switch (which) {
    case 0:
      return digest::ToHex(digest::Md5Digest(input));
    case 1:
      return digest::ToHex(digest::Sha1Digest(input));
    case 2:
      return digest::ToHex(digest::Sha256Digest(input));
    default:
      return digest::ToHex(digest::Sha512Digest(input));
  }
}

template <class Hash>
std::string IncrementalHex(std::string_view input, size_t step) {
  Hash hash;
  for (size_t i = 0; i < input.size(); i += step) {
    hash.Update(input.substr(i, step));
  }
  const auto snapshot = hash.Finalize();
  EXPECT_EQ(hash.Finalize(), snapshot);
  return digest::ToHex(snapshot);
}

}  // namespace

TEST(DigestExtraTest, Md5MatchesRfc1321Vectors) {
  EXPECT_EQ(OneShot("", 0), "d41d8cd98f00b204e9800998ecf8427e");
  EXPECT_EQ(OneShot("abc", 0), "900150983cd24fb0d6963f7d28e17f72");
}

TEST(DigestExtraTest, Sha1MatchesKnownVectors) {
  EXPECT_EQ(OneShot("", 1), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
  EXPECT_EQ(OneShot("abc", 1), "a9993e364706816aba3e25717850c26c9cd0d89d");
}

TEST(DigestExtraTest, Sha256MatchesKnownVectors) {
  EXPECT_EQ(OneShot("", 2),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
  EXPECT_EQ(OneShot("abc", 2),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
}

TEST(DigestExtraTest, Sha512MatchesKnownVectors) {
  EXPECT_EQ(OneShot("", 3),
            "cf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce"
            "47d0d13c5d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e");
  EXPECT_EQ(OneShot("abc", 3),
            "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a"
            "2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f");
}

TEST(DigestExtraTest, IncrementalUpdatesEqualOneShotAcrossBlockBoundaries) {
  const std::string long_input(1000, 'a');
  for (const size_t step : {size_t{1}, size_t{63}, size_t{64}, size_t{65},
                            size_t{127}, size_t{333}}) {
    EXPECT_EQ((IncrementalHex<digest::Md5>(long_input, step)),
              OneShot(long_input, 0))
        << "step=" << step;
    EXPECT_EQ((IncrementalHex<digest::Sha1>(long_input, step)),
              OneShot(long_input, 1))
        << "step=" << step;
    EXPECT_EQ((IncrementalHex<digest::Sha256>(long_input, step)),
              OneShot(long_input, 2))
        << "step=" << step;
    EXPECT_EQ((IncrementalHex<digest::Sha512>(long_input, step)),
              OneShot(long_input, 3))
        << "step=" << step;
  }
}

TEST(DigestExtraTest, Sha512BitLengthRetainsHighWord) {
  digest::detail::Sha512BitLength length;
  length.AddBytes((uint64_t{1} << 61) - 1);
  EXPECT_EQ(length.high, 0U);
  EXPECT_EQ(length.low, UINT64_MAX - 7);
  length.AddBytes(2);
  EXPECT_EQ(length.high, 1U);
  EXPECT_EQ(length.low, 8U);
  length.AddBytes(uint64_t{1} << 62);
  EXPECT_EQ(length.high, 3U);
  EXPECT_EQ(length.low, 8U);
}

TEST(DigestExtraTest, FarmFingerprint64MatchesReferenceValues) {
  EXPECT_EQ(digest::FarmFingerprint64(""),
            static_cast<uint64_t>(-7286425919675154353LL));
  EXPECT_EQ(digest::FarmFingerprint64("hello"),
            static_cast<uint64_t>(-5436999610281751320LL));
  EXPECT_EQ(digest::FarmFingerprint64("abc"), 2640714258260161385ULL);
  EXPECT_EQ(digest::FarmFingerprint64(std::string(100, 'x')),
            6590480085648050719ULL);
}

TEST(DigestExtraTest, DistinctInputsNeverShareADigest) {
  for (int which = 0; which < 4; ++which) {
    EXPECT_NE(OneShot(kInputs[0], which), OneShot(kInputs[1], which));
    EXPECT_NE(OneShot(kInputs[1], which), OneShot(kInputs[2], which));
    EXPECT_NE(OneShot(kInputs[2], which), OneShot(kInputs[3], which));
    EXPECT_NE(OneShot(kInputs[0], which), OneShot(kInputs[2], which));
    EXPECT_NE(OneShot(kInputs[0], which), OneShot(kInputs[3], which));
    EXPECT_NE(OneShot(kInputs[1], which), OneShot(kInputs[3], which));
  }
}

TEST(DigestExtraTest, ToHexEncodesNibblesAndFixedOutputSize) {
  EXPECT_EQ(digest::ToHex(""), "");
  EXPECT_EQ(digest::ToHex(std::string({'\x00', '\x0f', '\xf0', '\xff'})),
            "000ff0ff");
  const std::string raw = digest::Md5Digest("abc");
  EXPECT_EQ(raw.size(), 16U);
  EXPECT_EQ(digest::ToHex(raw).size(), 32U);
}

TEST(JsonStringTest, EscapedNulIsPreservedAndRawNulIsRejected) {
  const std::string value({'a', '\0', 'b'});
  const auto decoded = json_text::DecodeJsonString(R"("a\u0000b")");
  if (!decoded.has_value()) {
    ADD_FAILURE() << "expected value";
    return;
  }
  EXPECT_EQ(*decoded, value);
  EXPECT_EQ(digest::ToHex(*decoded), "610062");
  EXPECT_EQ(json_text::EncodeJsonString(*decoded), "\"a\\u0000b\"");
  const std::string raw({'"', 'a', '\0', 'b', '"'});
  EXPECT_FALSE(json_text::DecodeJsonString(raw).has_value());
}

TEST(HashUtilTest, ProducesExpectedNonDegenerateHashes) {
  EXPECT_NE(SplitMix64(0), 0ULL);
  EXPECT_NE(SplitMix64(1), SplitMix64(2));
  EXPECT_EQ(SplitMix64(42), SplitMix64Finalizer(42ULL + 0x9E3779B97F4A7C15ULL));

  EXPECT_NE(Fmix64(1), Fmix64(2));
  EXPECT_EQ(Fnv1a64(""), 14695981039346656037ULL);
  EXPECT_EQ(Fnv1a64("abc"), Fnv1a64("abc", 3));
  EXPECT_NE(Fnv1a64("abc"), Fnv1a64("abd"));
  EXPECT_NE(HashCombine64(10, 20), HashCombine64(20, 10));
}

TEST(FlatHashMapTest, BasicCrudAndOverwrite) {
  FlatHashMap<uint64_t, std::string> map;
  EXPECT_TRUE(map.empty());
  EXPECT_EQ(map.size(), 0U);
  EXPECT_EQ(map.MemoryBytes(), 0U);

  auto [it1, ins1] = map.emplace(1, "one");
  EXPECT_TRUE(ins1);
  EXPECT_EQ(it1->first, 1U);
  EXPECT_EQ(it1->second, "one");
  auto [it1_dup, ins1_dup] = map.try_emplace(1, "ignored");
  EXPECT_FALSE(ins1_dup);
  EXPECT_EQ(it1_dup->second, "one");

  auto [it2, ins2] = map.insert_or_assign(1, "ONE");
  EXPECT_FALSE(ins2);
  EXPECT_EQ(it2->second, "ONE");
  map[2] = "two";
  EXPECT_EQ(map.size(), 2U);
  EXPECT_TRUE(map.contains(1));
  EXPECT_EQ(map.at(2), "two");
  EXPECT_THROW((void)map.at(99), std::out_of_range);
}

TEST(FlatHashMapTest, CollisionsTombstonesAndLoopErase) {
  struct CollidingHash {
    uint64_t operator()(int k) const noexcept {
      return static_cast<uint64_t>(k % 3);
    }
  };
  FlatHashMap<int, int, CollidingHash> map;
  for (int i = 0; i < 64; ++i) {
    map.emplace(i, i * 10);
  }
  EXPECT_EQ(map.size(), 64U);

  for (int i = 0; i < 64; i += 2) {
    EXPECT_EQ(map.erase(i), 1U);
  }
  EXPECT_EQ(map.size(), 32U);
  for (int i = 0; i < 64; ++i) {
    if (i % 2 == 0) {
      EXPECT_FALSE(map.contains(i));
    } else {
      ASSERT_TRUE(map.contains(i));
      EXPECT_EQ(map.at(i), i * 10);
    }
  }

  for (auto it = map.begin(); it != map.end();) {
    if (it->first % 3 == 0) {
      it = map.erase(it);
    } else {
      ++it;
    }
  }
  for (const auto& [k, v] : map) {
    EXPECT_NE(k % 3, 0);
    EXPECT_EQ(v, k * 10);
  }

  map.shrink_to_fit();
  EXPECT_GT(map.MemoryBytes(), 0U);
  map.clear();
  EXPECT_TRUE(map.empty());
  map.shrink_to_fit();
  EXPECT_EQ(map.MemoryBytes(), 0U);
}

TEST(FlatHashMapTest, CopyMoveUniquePtrAndDifferentialVsStd) {
  FlatHashMap<uint64_t, std::unique_ptr<int>> ptr_map;
  for (uint64_t i = 0; i < 200; ++i) {
    ptr_map.emplace(i, std::make_unique<int>(static_cast<int>(i * 3)));
  }
  EXPECT_TRUE(std::ranges::any_of(
      ptr_map, [](const auto& entry) { return *entry.second == 300; }));

  FlatHashMap<uint64_t, uint64_t> dut;
  std::unordered_map<uint64_t, uint64_t> ref;
  uint64_t rng = 0x123456789ABCDEF0ULL;
  for (int step = 0; step < 5000; ++step) {
    rng = SplitMix64(rng);
    const uint64_t key = rng % 256;
    const uint64_t op = (rng >> 12) % 3;
    if (op == 0) {
      dut[key] = rng;
      ref[key] = rng;
    } else if (op == 1) {
      EXPECT_EQ(dut.erase(key), ref.erase(key));
    } else {
      const auto it_d = dut.find(key);
      const auto it_r = ref.find(key);
      EXPECT_EQ(it_d == dut.end(), it_r == ref.end());
      if (it_d != dut.end()) {
        EXPECT_EQ(it_d->second, it_r->second);
      }
    }
    EXPECT_EQ(dut.size(), ref.size());
  }

  FlatHashMap<uint64_t, uint64_t> copied(dut);
  EXPECT_EQ(copied, dut);
  FlatHashMap<uint64_t, uint64_t> moved(std::move(copied));
  EXPECT_EQ(moved, dut);
  EXPECT_TRUE(copied.empty());
}

}  // namespace tinylamb
