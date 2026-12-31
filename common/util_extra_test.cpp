/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// Extra coverage for the self-contained digests in common/digest.hpp (RFC
// vectors, block-boundary inputs, incremental == one-shot) and ToHex.
#include <gtest/gtest.h>

#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/digest.hpp"
#include "common/flat_hash_map.hpp"
#include "common/hash.hpp"
#include "common/json_string.hpp"
#include "common/math_utils.hpp"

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
  EXPECT_NE(HashCombine64(10, 20), HashCombine64(20, 10));
}

TEST(HashUtilTest, K14HashSpecDisjointSlicesAndCanonicalScalars) {
  constexpr uint64_t kBucket = 0x00000000DEADBEEFULL;
  constexpr uint64_t kSalt = 0x0000CAFE00000000ULL;
  constexpr uint64_t kRadix = 0xA53C000000000000ULL;
  constexpr uint64_t kWord = kBucket | kSalt | kRadix;

  EXPECT_EQ(HashSpec::Bucket(kWord, 0xFFFFFFFFU), 0xDEADBEEFU);
  EXPECT_EQ(HashSpec::Salt16(kWord), 0xCAFEU);
  EXPECT_EQ(HashSpec::Tag7(kWord), 0x7EU);
  EXPECT_EQ(HashSpec::Radix(kWord, 8, 0), 0xA5U);
  EXPECT_EQ(HashSpec::Radix(kWord, 8, 8), 0x3CU);
  EXPECT_EQ(HashSpec::Radix(kWord, 16, 0), 0xA53CU);
  EXPECT_EQ(HashSpec::Radix(kWord, 0, 0), 0U);
  EXPECT_EQ(HashSpec::Radix(kWord, 9, 8), 0U);
  EXPECT_EQ(HashSpec::kBucketShift + HashSpec::kBucketBits,
            HashSpec::kSaltShift);
  EXPECT_EQ(HashSpec::kSaltShift + HashSpec::kSaltBits, HashSpec::kRadixShift);
  EXPECT_EQ(HashSpec::kRadixShift + HashSpec::kRadixBits, 64U);

  EXPECT_EQ(HashDouble64(-0.0), HashDouble64(0.0));
  EXPECT_EQ(HashDouble64(std::bit_cast<double>(0x7FF8000000000001ULL)),
            HashDouble64(std::bit_cast<double>(0xFFF8000000001234ULL)));
  EXPECT_NE(HashDouble64(1.0), HashDouble64(-1.0));
  EXPECT_NE(HashNull64(0), HashInt64(0, 0));
}

TEST(HashUtilTest, K14HashBytes64AllLengthBandsAndAsciiCiParity) {
  std::string buf(200, '\0');
  for (size_t i = 0; i < buf.size(); ++i) {
    buf[i] = static_cast<char>((i * 37U + 13U) & 0xFFU);
  }
  EXPECT_EQ(HashBytes64(std::string_view{nullptr, 0}), HashBytes64(""));
  EXPECT_NE(HashBytes64("abc", 0), HashBytes64("abc", 1));
  EXPECT_NE(HashBytes64("abc", 0), HashBytes64("abc", 0x1234ULL));
  EXPECT_EQ(HashBytes64("abc", 0x1234ULL),
            HashBytes64(std::string_view("abc"), 0x1234ULL));
  EXPECT_NE(HashBytes64(std::string_view("a\0b", 3)),
            HashBytes64(std::string_view("a\0c", 3)));

  for (size_t len = 0; len <= 128; ++len) {
    // Exercise unaligned starting offsets alongside every wyhash branch
    // (0, 1..3, 4..7, 8..15, 16, 17..48, 49..128).
    const std::string_view sv(buf.data() + (len & 7U), len);
    const std::string lower = AsciiToLower(sv);
    EXPECT_EQ(HashBytes64AsciiCi(sv, 0x1234ULL), HashBytes64(lower, 0x1234ULL))
        << "len=" << len;
    if (len > 0) {
      std::string flipped(sv);
      flipped[len - 1] ^= 1;
      EXPECT_NE(HashBytes64(sv), HashBytes64(flipped)) << "len=" << len;
    }
  }
}

TEST(HashUtilTest, K14HashInt64BatchAndSplitBlockBloomSimdBitIdentical) {
  std::vector<int64_t> keys(37);
  keys[0] = 0;
  keys[1] = -1;
  keys[2] = std::numeric_limits<int64_t>::min();
  keys[3] = std::numeric_limits<int64_t>::max();
  for (size_t i = 4; i < keys.size(); ++i) {
    keys[i] = static_cast<int64_t>(SplitMix64(i * 9973ULL));
  }
  constexpr uint64_t kSeed = 0x0123456789ABCDEFULL;
  std::vector<uint64_t> ref(keys.size()), got(keys.size());
  hash_detail::HashInt64BatchScalar(keys.data(), keys.size(), ref.data(),
                                    kSeed);
  HashInt64Batch(nullptr, 0, nullptr, kSeed);
  HashInt64Batch(keys.data(), keys.size(), got.data(), kSeed);
  EXPECT_EQ(got, ref);
#if defined(TINYLAMB_HASH_X86_SIMD)
  if (hash_detail::HasAvx2()) {
    std::vector<uint64_t> avx2(keys.size());
    hash_detail::HashInt64BatchAvx2(keys.data(), keys.size(), avx2.data(),
                                    kSeed);
    EXPECT_EQ(avx2, ref);
  }
  if (hash_detail::HasAvx512FDq()) {
    std::vector<uint64_t> avx512(keys.size());
    hash_detail::HashInt64BatchAvx512(keys.data(), keys.size(), avx512.data(),
                                      kSeed);
    EXPECT_EQ(avx512, ref);
  }
#endif

  std::array<uint64_t, 8> blk_ref{};
  std::array<uint64_t, 8> blk_got{};
#if defined(TINYLAMB_HASH_X86_SIMD)
  std::array<uint64_t, 8> blk_avx2{};
  std::array<uint64_t, 8> blk_avx512{};
#endif
  for (uint32_t i = 0; i < 24; ++i) {
    const auto lane = static_cast<uint32_t>(HashUint64(i + 100U));
    hash_detail::SplitBlockBloomInsertScalar(blk_ref.data(), lane);
    SplitBlockBloomInsert(blk_got.data(), lane);
#if defined(TINYLAMB_HASH_X86_SIMD)
    if (hash_detail::HasAvx2()) {
      hash_detail::SplitBlockBloomInsertAvx2(blk_avx2.data(), lane);
    }
    if (hash_detail::HasAvx512F()) {
      hash_detail::SplitBlockBloomInsertAvx512(blk_avx512.data(), lane);
    }
#endif
  }
  EXPECT_EQ(blk_got, blk_ref);
#if defined(TINYLAMB_HASH_X86_SIMD)
  if (hash_detail::HasAvx2()) EXPECT_EQ(blk_avx2, blk_ref);
  if (hash_detail::HasAvx512F()) EXPECT_EQ(blk_avx512, blk_ref);
#endif
  for (uint32_t i = 0; i < 200; ++i) {
    const auto lane = static_cast<uint32_t>(HashUint64(i + 100U));
    const bool r =
        hash_detail::SplitBlockBloomRejectScalar(blk_ref.data(), lane);
    if (i < 24) EXPECT_FALSE(r);
    EXPECT_EQ(SplitBlockBloomReject(blk_got.data(), lane), r);
#if defined(TINYLAMB_HASH_X86_SIMD)
    if (hash_detail::HasAvx2()) {
      EXPECT_EQ(hash_detail::SplitBlockBloomRejectAvx2(blk_ref.data(), lane),
                r);
    }
    if (hash_detail::HasAvx512F()) {
      EXPECT_EQ(hash_detail::SplitBlockBloomRejectAvx512(blk_ref.data(), lane),
                r);
    }
#endif
  }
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
  EXPECT_TRUE(copied.empty());  // NOLINT(bugprone-use-after-move)
}

TEST(FlatHashMapTest, RehashAndCopyExceptionsDoNotLeakOrDoubleFree) {
  struct Tracker {
    int next_id{1};
    int throw_on_copy_at{0};
    int throw_on_move_at{0};
    int copies{0};
    int moves{0};
    int double_destroys{0};
    std::unordered_set<int> live;

    int Alloc() {
      const int id = next_id++;
      live.insert(id);
      return id;
    }
    void Free(int id) noexcept {
      if (id == 0) {
        return;
      }
      if (live.erase(id) != 1U) {
        ++double_destroys;
      }
    }
  };
  struct Tracked {
    Tracker* tr{nullptr};
    int val{0};
    int id{0};
    Tracked(Tracker* t, int v) : tr(t), val(v), id(t->Alloc()) {}
    Tracked(const Tracked& o) : tr(o.tr), val(o.val) {
      if (tr != nullptr && tr->throw_on_copy_at > 0 &&
          ++tr->copies == tr->throw_on_copy_at) {
        throw std::runtime_error("copy boom");
      }
      id = tr != nullptr ? tr->Alloc() : 0;
    }
    Tracked(Tracked&& o) noexcept(false) : tr(o.tr), val(o.val) {
      if (tr != nullptr && tr->throw_on_move_at > 0 &&
          ++tr->moves == tr->throw_on_move_at) {
        throw std::runtime_error("move boom");
      }
      id = std::exchange(o.id, 0);
      o.tr = nullptr;
    }
    Tracked& operator=(const Tracked&) = delete;
    Tracked& operator=(Tracked&&) = delete;
    ~Tracked() {
      if (tr != nullptr) {
        tr->Free(id);
      }
    }
  };
  struct ThrowHash {
    int* calls{nullptr};
    int throw_at{0};
    uint64_t operator()(int k) const {
      if (calls != nullptr && throw_at > 0 && ++(*calls) == throw_at) {
        throw std::runtime_error("hash boom");
      }
      return SplitMix64Finalizer(static_cast<uint64_t>(k));
    }
  };

  Tracker tr;
  {
    FlatHashMap<int, Tracked> map;
    map.reserve(8);
    for (int i = 1; i <= 8; ++i) {
      map.emplace(i, Tracked(&tr, i * 10));
    }
    ASSERT_EQ(tr.live.size(), 8U);
    tr.copies = 0;
    tr.throw_on_copy_at = 4;
    EXPECT_THROW(map.reserve(64), std::runtime_error);
    tr.throw_on_copy_at = 0;
    EXPECT_EQ(tr.double_destroys, 0);
    EXPECT_EQ(tr.live.size(), map.size());
    EXPECT_EQ(map.size(), 8U);
    for (const auto& [k, v] : map) {
      const auto it = map.find(k);
      ASSERT_NE(it, map.end());
      EXPECT_EQ(it->second.val, v.val);
    }
  }
  EXPECT_TRUE(tr.live.empty());
  EXPECT_EQ(tr.double_destroys, 0);

  {
    int hash_calls = 0;
    FlatHashMap<int, Tracked, ThrowHash> hmap(8, ThrowHash{&hash_calls, 10});
    for (int i = 1; i <= 6; ++i) {
      hmap.emplace(i, Tracked(&tr, i));
    }
    EXPECT_THROW(hmap.reserve(64), std::runtime_error);
    EXPECT_EQ(tr.double_destroys, 0);
    EXPECT_EQ(tr.live.size(), hmap.size());
  }
  EXPECT_TRUE(tr.live.empty());
  EXPECT_EQ(tr.double_destroys, 0);

  {
    FlatHashMap<int, Tracked> src;
    for (int i = 1; i <= 6; ++i) {
      src.emplace(i, Tracked(&tr, i));
    }
    tr.copies = 0;
    tr.throw_on_copy_at = 4;
    EXPECT_THROW((FlatHashMap<int, Tracked>(src)), std::runtime_error);
    tr.throw_on_copy_at = 0;
    EXPECT_EQ(tr.live.size(), 6U);
    EXPECT_EQ(tr.double_destroys, 0);
  }
  EXPECT_TRUE(tr.live.empty());
  EXPECT_EQ(tr.double_destroys, 0);

  {
    tr.copies = 0;
    tr.throw_on_copy_at = 3;
    auto make_init = [&]() {
      FlatHashMap<int, Tracked> m{{1, Tracked(&tr, 1)},
                                  {2, Tracked(&tr, 2)},
                                  {3, Tracked(&tr, 3)},
                                  {4, Tracked(&tr, 4)}};
      return m;
    };
    EXPECT_THROW((void)make_init(), std::runtime_error);
    tr.throw_on_copy_at = 0;
    EXPECT_TRUE(tr.live.empty());
    EXPECT_EQ(tr.double_destroys, 0);
  }

  {
    struct SameHash {
      uint64_t operator()(int) const noexcept { return 42U; }
    };
    FlatHashMap<int, Tracked, SameHash> tmap;
    for (int i = 0; i < 11; ++i) {
      tmap.emplace(i, Tracked(&tr, i));
    }
    ASSERT_EQ(tmap.capacity(), 16U);
    ASSERT_EQ(tmap.erase(0), 1U);
    const Tracked prototype(&tr, 999);
    tr.throw_on_copy_at = 1;
    for (int i = 0; i < 4; ++i) {
      tr.copies = 0;
      EXPECT_THROW(tmap.emplace(100 + i, prototype), std::runtime_error);
    }
    tr.throw_on_copy_at = 0;
    for (int i = 0; i < 20; ++i) {
      tmap.emplace(200 + i, Tracked(&tr, 200 + i));
    }
    EXPECT_EQ(tmap.size(), 30U);
    EXPECT_EQ(tmap.find(9999), tmap.end());
    ASSERT_NE(tmap.find(219), tmap.end());
    EXPECT_EQ(tmap.find(219)->second.val, 219);
    EXPECT_EQ(tr.double_destroys, 0);
    EXPECT_EQ(tr.live.size(), tmap.size() + 1U);
  }
  EXPECT_TRUE(tr.live.empty());
  EXPECT_EQ(tr.double_destroys, 0);
}

namespace {

void ExpectSameOptionalDouble(std::optional<double> actual,
                              std::optional<double> expected, double val,
                              int64_t digits, bool truncate) {
  ASSERT_EQ(actual.has_value(), expected.has_value())
      << "val=" << val << " digits=" << digits << " truncate=" << truncate;
  if (!actual.has_value() || !expected.has_value()) {
    return;
  }
  if (std::isnan(*expected)) {
    EXPECT_TRUE(std::isnan(*actual))
        << "val=" << val << " digits=" << digits << " truncate=" << truncate;
    return;
  }
  EXPECT_EQ(std::bit_cast<uint64_t>(*actual),
            std::bit_cast<uint64_t>(*expected))
      << "val=" << val << " digits=" << digits << " truncate=" << truncate
      << " actual=" << *actual << " expected=" << *expected;
}

}  // namespace

TEST(MathUtilsTest, ScaleRoundDoubleFastPathMatchesExactOnEdgeCases) {
  constexpr double denorm = std::numeric_limits<double>::denorm_min();
  constexpr double min_normal = std::numeric_limits<double>::min();
  constexpr double max_val = std::numeric_limits<double>::max();
  constexpr double inf = std::numeric_limits<double>::infinity();
  constexpr double qnan = std::numeric_limits<double>::quiet_NaN();
  const std::array<double, 40> kValues = {
      0.0,
      -0.0,
      inf,
      -inf,
      qnan,
      -qnan,
      denorm,
      -denorm,
      denorm * 2.0,
      std::nextafter(min_normal, 0.0),
      min_normal,
      0.005,
      -0.005,
      0.145,
      -0.145,
      0.25,
      0.5,
      -0.5,
      1.005,
      -1.005,
      1.23,
      -1.23,
      1.2349999999999999,
      -1.2349999999999999,
      1.235,
      -1.235,
      1.2350000000000001,
      -1.2350000000000001,
      1.25,
      -1.25,
      2.675,
      -2.675,
      9.995,
      99.995,
      1e12,
      -1e12,
      1e14,
      1e16,
      1e100,
      max_val,
  };
  constexpr std::array<int64_t, 12> kExtraDigits = {
      -310, -309, -308, -15, -2, -1, 0, 23, 308, 324, 325, 1000};

  for (const bool truncate : {false, true}) {
    for (int64_t digits = 1; digits <= 22; ++digits) {
      const double scale = detail::kPow10[static_cast<size_t>(digits)];
      for (const double val : kValues) {
        ExpectSameOptionalDouble(
            ScaleRoundDouble(val, digits, truncate),
            detail::ScaleRoundDoubleExact(val, digits, truncate), val, digits,
            truncate);
      }
      for (const double tie : {0.005, 0.5, 1.005, 1.235, 2.675}) {
        for (const double sign : {1.0, -1.0}) {
          const double v = sign * tie;
          for (const double probe :
               {std::nextafter(v, 0.0), v, std::nextafter(v, 2.0 * v)}) {
            ExpectSameOptionalDouble(
                ScaleRoundDouble(probe, digits, truncate),
                detail::ScaleRoundDoubleExact(probe, digits, truncate), probe,
                digits, truncate);
          }
        }
      }
      for (const double boundary : {0.5 / scale, 1.0 / scale, 1.5 / scale,
                                    1125899906842624.0 / scale}) {
        for (const double sign : {1.0, -1.0}) {
          const double v = sign * boundary;
          for (const double probe :
               {std::nextafter(v, 0.0), v, std::nextafter(v, 2.0 * v)}) {
            ExpectSameOptionalDouble(
                ScaleRoundDouble(probe, digits, truncate),
                detail::ScaleRoundDoubleExact(probe, digits, truncate), probe,
                digits, truncate);
          }
        }
      }
    }
    for (const int64_t digits : kExtraDigits) {
      for (const double val : kValues) {
        ExpectSameOptionalDouble(
            ScaleRoundDouble(val, digits, truncate),
            detail::ScaleRoundDoubleExact(val, digits, truncate), val, digits,
            truncate);
      }
    }
  }
}

TEST(MathUtilsTest, ScaleRoundDoubleFastPathHitsCommonAndDefersTies) {
  EXPECT_TRUE(
      detail::TryScaleRoundDoubleFast(123.456789, 2, false).has_value());
  EXPECT_TRUE(
      detail::TryScaleRoundDoubleFast(-98765.4321, 2, false).has_value());
  EXPECT_TRUE(detail::TryScaleRoundDoubleFast(123.456789, 2, true).has_value());
  EXPECT_TRUE(
      detail::TryScaleRoundDoubleFast(0.00123456, 6, false).has_value());
  EXPECT_TRUE(
      detail::TryScaleRoundDoubleFast(1.23456789e-18, 22, false).has_value());
  EXPECT_FALSE(detail::TryScaleRoundDoubleFast(0.005, 2, false).has_value());
  EXPECT_FALSE(detail::TryScaleRoundDoubleFast(1.005, 2, false).has_value());
  EXPECT_FALSE(detail::TryScaleRoundDoubleFast(2.675, 2, false).has_value());
  EXPECT_FALSE(detail::TryScaleRoundDoubleFast(1.235, 2, false).has_value());
  EXPECT_FALSE(detail::TryScaleRoundDoubleFast(1.23, 2, true).has_value());
  EXPECT_FALSE(detail::TryScaleRoundDoubleFast(1e16, 2, false).has_value());
}

TEST(MathUtilsTest, ScaleRoundDoubleFastPathMatchesExactDifferentialRandom) {
  uint64_t rng = 0xD1B54A32D192ED03ULL;
  uint64_t fast_hits = 0;

  for (int i = 0; i < 10000; ++i) {
    rng = SplitMix64(rng);
    const uint64_t sign_bit = (rng & 1U) << 63U;
    const uint64_t mantissa = (rng >> 12U) & ((uint64_t{1} << 52U) - 1U);
    rng = SplitMix64(rng);
    const auto digits = static_cast<int64_t>((rng % 16U) + 1U);
    const auto digits_wide = static_cast<int64_t>((rng % 22U) + 1U);
    const int exp = static_cast<int>((rng >> 16U) % 90U) - 45;
    const uint64_t bits =
        sign_bit | (static_cast<uint64_t>(exp + 1023) << 52U) | mantissa;
    const auto val = std::bit_cast<double>(bits);
    const int64_t d = (i % 5 == 0) ? digits_wide : digits;
    const bool truncate = ((rng >> 32U) & 1U) != 0U;

    const auto fast = detail::TryScaleRoundDoubleFast(val, d, truncate);
    if (fast.has_value()) {
      ++fast_hits;
    }
    const auto actual = ScaleRoundDouble(val, d, truncate);
    const auto expected = detail::ScaleRoundDoubleExact(val, d, truncate);

    ExpectSameOptionalDouble(actual, expected, val, d, truncate);
  }

  EXPECT_GT(fast_hits, 6000U);
  EXPECT_LT(fast_hits, 10000U);
}

namespace {

struct RehashThrowCounters {
  int copies{0};
  int moves{0};
  int throw_on_copy_at{0};
  int throw_on_move_at{0};
  int live{0};
};

struct ThrowingMoveCopyable {
  RehashThrowCounters* c;
  int val;
  ThrowingMoveCopyable(RehashThrowCounters* counters, int v)
      : c(counters), val(v) {
    ++c->live;
  }
  ThrowingMoveCopyable(const ThrowingMoveCopyable& o) : c(o.c), val(o.val) {
    if (c->throw_on_copy_at > 0 && ++c->copies == c->throw_on_copy_at) {
      throw std::runtime_error("copy boom");
    }
    ++c->live;
  }
  ThrowingMoveCopyable(ThrowingMoveCopyable&& o) noexcept(false)
      : c(o.c), val(o.val) {
    if (c->throw_on_move_at > 0 && ++c->moves == c->throw_on_move_at) {
      throw std::runtime_error("move boom");
    }
    ++c->live;
  }
  ThrowingMoveCopyable& operator=(const ThrowingMoveCopyable&) = delete;
  ThrowingMoveCopyable& operator=(ThrowingMoveCopyable&&) = delete;
  ~ThrowingMoveCopyable() { --c->live; }
};

struct ThrowingMoveOnly {
  RehashThrowCounters* c;
  int val;
  ThrowingMoveOnly(RehashThrowCounters* counters, int v) : c(counters), val(v) {
    ++c->live;
  }
  ThrowingMoveOnly(const ThrowingMoveOnly&) = delete;
  ThrowingMoveOnly(ThrowingMoveOnly&& o) noexcept(false) : c(o.c), val(o.val) {
    if (c->throw_on_move_at > 0 && ++c->moves == c->throw_on_move_at) {
      throw std::runtime_error("move boom");
    }
    ++c->live;
  }
  ThrowingMoveOnly& operator=(const ThrowingMoveOnly&) = delete;
  ThrowingMoveOnly& operator=(ThrowingMoveOnly&&) = delete;
  ~ThrowingMoveOnly() { --c->live; }
};

std::string RehashKey(int i) { return "key_" + std::to_string(i); }

}  // namespace

TEST(FlatHashMapTest, ThrowingMoveCopyableRehashHasStrongGuarantee) {
  RehashThrowCounters c;
  FlatHashMap<std::string, ThrowingMoveCopyable> map;
  map.reserve(8);
  for (int i = 0; i < 8; ++i) {
    map.emplace(RehashKey(i), ThrowingMoveCopyable(&c, i));
  }
  const size_t cap_before = map.capacity();
  c.moves = 0;
  c.copies = 0;
  c.throw_on_move_at = 1;
  c.throw_on_copy_at = 4;

  bool threw = false;
  try {
    map.reserve(64);
  } catch (const std::runtime_error&) {
    threw = true;
  }
  const size_t size_after_throw = map.size();
  const size_t cap_after_throw = map.capacity();
  std::vector<int> vals_after_throw;
  for (int i = 0; i < 8; ++i) {
    const auto it = map.find(RehashKey(i));
    vals_after_throw.push_back(it == map.end() ? -1 : it->second.val);
  }
  const bool empty_key_after_throw = map.find(std::string()) != map.end();
  const int moves_during_rehash = c.moves;
  c.throw_on_move_at = 0;
  c.throw_on_copy_at = 0;
  map.reserve(64);

  EXPECT_TRUE(threw);
  EXPECT_EQ(moves_during_rehash, 0);
  EXPECT_EQ(size_after_throw, 8U);
  EXPECT_EQ(cap_after_throw, cap_before);
  EXPECT_EQ(vals_after_throw, (std::vector<int>{0, 1, 2, 3, 4, 5, 6, 7}));
  EXPECT_FALSE(empty_key_after_throw);
  EXPECT_GE(map.capacity(), 64U);
  ASSERT_EQ(map.size(), 8U);
  for (int i = 0; i < 8; ++i) {
    const auto it = map.find(RehashKey(i));
    ASSERT_NE(it, map.end());
    EXPECT_EQ(it->second.val, i);
  }
  const FlatHashMap<std::string, ThrowingMoveCopyable> copied(map);
  EXPECT_EQ(copied.size(), 8U);
  EXPECT_EQ(c.live, 16);
}

TEST(FlatHashMapTest, ThrowingMoveOnlyRehashLeavesNoMovedFromLiveKey) {
  RehashThrowCounters c;
  FlatHashMap<std::string, ThrowingMoveOnly> map;
  map.reserve(8);
  for (int i = 0; i < 8; ++i) {
    map.emplace(RehashKey(i), ThrowingMoveOnly(&c, i));
  }
  c.moves = 0;
  c.throw_on_move_at = 4;

  bool threw = false;
  try {
    map.reserve(64);
  } catch (const std::runtime_error&) {
    threw = true;
  }
  c.throw_on_move_at = 0;
  const size_t size_after_throw = map.size();
  std::unordered_set<std::string> survivors;
  bool all_findable = true;
  for (const auto& [k, v] : map) {
    survivors.insert(k);
    const auto it = map.find(k);
    all_findable = all_findable && it != map.end() && it->second.val == v.val &&
                   k == RehashKey(v.val);
  }
  const int live_after_throw = c.live;
  for (int i = 100; i < 140; ++i) {
    map.emplace(RehashKey(i), ThrowingMoveOnly(&c, i));
  }
  const FlatHashMap<std::string, ThrowingMoveOnly> moved_map(std::move(map));
  std::unordered_set<std::string> final_keys;
  for (const auto& [k, v] : moved_map) {
    final_keys.insert(k);
  }

  EXPECT_TRUE(threw);
  EXPECT_GT(size_after_throw, 0U);
  EXPECT_LT(size_after_throw, 8U);
  EXPECT_EQ(survivors.size(), size_after_throw);
  EXPECT_FALSE(survivors.contains(std::string()));
  EXPECT_TRUE(all_findable);
  EXPECT_EQ(live_after_throw, static_cast<int>(size_after_throw));
  EXPECT_EQ(moved_map.size(), size_after_throw + 40U);
  EXPECT_EQ(final_keys.size(), moved_map.size());
  EXPECT_FALSE(final_keys.contains(std::string()));
  EXPECT_EQ(moved_map.find(std::string()), moved_map.end());
  for (const std::string& k : survivors) {
    EXPECT_NE(moved_map.find(k), moved_map.end()) << k;
  }
  EXPECT_EQ(c.live, static_cast<int>(moved_map.size()));
}

}  // namespace tinylamb
