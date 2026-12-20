/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_DIGEST_HPP
#define TINYLAMB_DIGEST_HPP

// Self-contained MD5 / SHA-1 / SHA-256 / SHA-512 / FarmHash64 digests.

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

namespace tinylamb::digest {

// The caller supplies exactly two output bytes per input byte.
inline void WriteHex(std::string_view raw, char* out) noexcept {
  static constexpr std::string_view kDigits = "0123456789abcdef";
  for (const char c : raw) {
    const auto b = static_cast<unsigned char>(c);
    *out++ = kDigits[b >> 4];
    *out++ = kDigits[b & 0xF];
  }
}

inline std::string ToHex(std::string_view raw) {
  if (raw.size() > std::string{}.max_size() / 2) {
    throw std::length_error("hex digest is too large");
  }
  std::string out(raw.size() * 2, '\0');
  WriteHex(raw, out.data());
  return out;
}

namespace detail {

struct Sha512BitLength {
  uint64_t high{0};
  uint64_t low{0};

  constexpr void AddBytes(uint64_t bytes) noexcept {
    const uint64_t previous = low;
    low += bytes << 3;
    high += (bytes >> 61) + (low < previous ? 1 : 0);
  }
};

template <std::endian Endian, typename T>
inline T Fetch(const char* p) noexcept {
  T r = 0;
  std::memcpy(&r, p, sizeof(r));
  if constexpr (std::endian::native != Endian) {
    if constexpr (sizeof(T) == 8) {
      r = __builtin_bswap64(r);
    } else {
      r = __builtin_bswap32(r);
    }
  }
  return r;
}

template <typename Derived, size_t BlockSize, bool BigEndian, typename Word,
          size_t Words, bool IsSha512 = false>
class BlockDigestMixin {
 private:
  BlockDigestMixin() = default;
  friend Derived;

 public:
  void Init() {
    h_ = Derived::kInitH;
    len_ = {};
    buffer_.clear();
  }

  void Update(std::string_view data) {
    if constexpr (IsSha512) {
      len_.AddBytes(data.size());
    } else {
      len_ += data.size();
    }
    size_t pos = 0;
    if (!buffer_.empty()) {
      const size_t take = std::min(BlockSize - buffer_.size(), data.size());
      buffer_.append(data.substr(0, take));
      pos = take;
      if (buffer_.size() == BlockSize) {
        static_cast<Derived&>(*this).Block(buffer_.data());
        buffer_.clear();
      }
    }
    while (pos + BlockSize <= data.size()) {
      static_cast<Derived&>(*this).Block(data.data() + pos);
      pos += BlockSize;
    }
    buffer_.append(data.substr(pos));
  }

  [[nodiscard]] std::string Finalize() const {
    Derived snap = static_cast<const Derived&>(*this);
    const auto len = snap.len_;
    static constexpr std::array<char, BlockSize> kPad{'\x80'};
    const size_t pad_bytes =
        ((BlockSize + (BlockSize - sizeof(uint64_t) * (IsSha512 ? 2 : 1)) -
          snap.buffer_.size() - 1) %
         BlockSize) +
        1;
    snap.Update({kPad.data(), pad_bytes});
    auto put_word = [&](auto& dst, size_t off, auto val) {
      for (size_t i = 0; i < sizeof(val); ++i) {
        const size_t sh = (BigEndian ? (sizeof(val) - 1 - i) : i) * 8;
        dst[off + i] = static_cast<char>((val >> sh) & 0xFF);
      }
    };
    const size_t tail = snap.buffer_.size();
    snap.buffer_.resize(tail + (sizeof(uint64_t) * (IsSha512 ? 2 : 1)));
    if constexpr (IsSha512) {
      put_word(snap.buffer_, tail, len.high);
      put_word(snap.buffer_, tail + 8, len.low);
    } else {
      put_word(snap.buffer_, tail, len * 8);
    }
    snap.Block(snap.buffer_.data());
    snap.buffer_.clear();
    std::string out(Words * sizeof(Word), '\0');
    for (size_t w = 0; w < Words; ++w) {
      put_word(out, w * sizeof(Word), snap.h_[w]);
    }
    return out;
  }

 protected:
  std::array<Word, Words> h_{Derived::kInitH};
  std::conditional_t<IsSha512, Sha512BitLength, uint64_t> len_{};
  std::string buffer_;
};

template <typename Hasher>
inline std::string OneShotDigest(std::string_view data) {
  Hasher h;
  h.Update(data);
  return h.Finalize();
}

template <typename Word, size_t Rounds, int R0, int R1, int S0, int R2, int R3,
          int S1, int A0, int A1, int A2, int E0, int E1, int E2>
inline void Sha2Block(std::array<Word, 8>& state,
                      const std::array<Word, Rounds>& kK, const char* p) {
  std::array<Word, Rounds> w{};
  for (size_t i = 0; i < 16; ++i) {
    w[i] = Fetch<std::endian::big, Word>(p + (i * sizeof(Word)));
  }
  for (size_t i = 16; i < Rounds; ++i) {
    const Word s0 =
        std::rotr(w[i - 15], R0) ^ std::rotr(w[i - 15], R1) ^ (w[i - 15] >> S0);
    const Word s1 =
        std::rotr(w[i - 2], R2) ^ std::rotr(w[i - 2], R3) ^ (w[i - 2] >> S1);
    w[i] = w[i - 16] + s0 + w[i - 7] + s1;
  }
  auto [a, b, c, d, e, f, g, h] = state;
  for (size_t i = 0; i < Rounds; ++i) {
    const Word se = std::rotr(e, E0) ^ std::rotr(e, E1) ^ std::rotr(e, E2);
    const Word ch = (e & f) ^ (~e & g);
    const Word t1 = h + se + ch + kK[i] + w[i];
    const Word sa = std::rotr(a, A0) ^ std::rotr(a, A1) ^ std::rotr(a, A2);
    const Word maj = (a & b) ^ (a & c) ^ (b & c);
    h = g;
    g = f;
    f = e;
    e = d + t1;
    d = c;
    c = b;
    b = a;
    a = t1 + sa + maj;
  }
  const std::array<Word, 8> delta = {a, b, c, d, e, f, g, h};
  for (size_t i = 0; i < 8; ++i) {
    state[i] += delta[i];
  }
}

}  // namespace detail

class Md5 : public detail::BlockDigestMixin<Md5, 64, false, uint32_t, 4> {
 private:
  friend detail::BlockDigestMixin<Md5, 64, false, uint32_t, 4>;
  static constexpr std::array<uint32_t, 4> kInitH = {0x67452301, 0xefcdab89,
                                                     0x98badcfe, 0x10325476};
  void Block(const char* p) {
    static constexpr std::array<uint32_t, 64> kK = {
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a,
        0xa8304613, 0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be,
        0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340,
        0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
        0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8,
        0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c,
        0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
        0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92,
        0xffeff47d, 0x85845dd1, 0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1,
        0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391};
    static constexpr std::array<int, 64> kS = {
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22,
        5, 9,  14, 20, 5, 9,  14, 20, 5, 9,  14, 20, 5, 9,  14, 20,
        4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23,
        6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21};
    std::array<uint32_t, 16> m{};
    for (size_t i = 0; i < 16; ++i) {
      m[i] = detail::Fetch<std::endian::little, uint32_t>(p + (i * 4));
    }
    auto [a, b, c, d] = h_;
    for (size_t i = 0; i < 64; ++i) {
      uint32_t f = 0;
      size_t g = 0;
      if (i < 16) {
        f = (b & c) | (~b & d);
        g = i;
      } else if (i < 32) {
        f = (d & b) | (~d & c);
        g = (5 * i + 1) % 16;
      } else if (i < 48) {
        f = b ^ c ^ d;
        g = (3 * i + 5) % 16;
      } else {
        f = c ^ (b | ~d);
        g = (7 * i) % 16;
      }
      const uint32_t tmp = d;
      d = c;
      c = b;
      b = b + std::rotl(a + f + kK[i] + m[g], kS[i]);
      a = tmp;
    }
    h_[0] += a;
    h_[1] += b;
    h_[2] += c;
    h_[3] += d;
  }
};

class Sha1 : public detail::BlockDigestMixin<Sha1, 64, true, uint32_t, 5> {
 private:
  friend detail::BlockDigestMixin<Sha1, 64, true, uint32_t, 5>;
  static constexpr std::array<uint32_t, 5> kInitH = {
      0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0};
  void Block(const char* p) {
    std::array<uint32_t, 80> w{};
    for (size_t i = 0; i < 16; ++i) {
      w[i] = detail::Fetch<std::endian::big, uint32_t>(p + (i * 4));
    }
    for (size_t i = 16; i < 80; ++i) {
      w[i] = std::rotl(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
    }
    auto [a, b, c, d, e] = h_;
    for (size_t i = 0; i < 80; ++i) {
      uint32_t f = 0, k = 0;
      if (i < 20) {
        f = (b & c) | (~b & d);
        k = 0x5A827999;
      } else if (i < 40) {
        f = b ^ c ^ d;
        k = 0x6ED9EBA1;
      } else if (i < 60) {
        f = (b & c) | (b & d) | (c & d);
        k = 0x8F1BBCDC;
      } else {
        f = b ^ c ^ d;
        k = 0xCA62C1D6;
      }
      const uint32_t tmp = std::rotl(a, 5) + f + e + k + w[i];
      e = d;
      d = c;
      c = std::rotl(b, 30);
      b = a;
      a = tmp;
    }
    h_[0] += a;
    h_[1] += b;
    h_[2] += c;
    h_[3] += d;
    h_[4] += e;
  }
};

class Sha256 : public detail::BlockDigestMixin<Sha256, 64, true, uint32_t, 8> {
 private:
  friend detail::BlockDigestMixin<Sha256, 64, true, uint32_t, 8>;
  static constexpr std::array<uint32_t, 8> kInitH = {
      0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
      0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19};
  void Block(const char* p) {
    static constexpr std::array<uint32_t, 64> kK = {
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1,
        0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3,
        0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
        0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
        0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147,
        0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
        0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
        0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
        0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208,
        0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2};
    detail::Sha2Block<uint32_t, 64, 7, 18, 3, 17, 19, 10, 2, 13, 22, 6, 11, 25>(
        h_, kK, p);
  }
};

class Sha512
    : public detail::BlockDigestMixin<Sha512, 128, true, uint64_t, 8, true> {
 private:
  friend detail::BlockDigestMixin<Sha512, 128, true, uint64_t, 8, true>;
  static constexpr std::array<uint64_t, 8> kInitH = {
      0x6a09e667f3bcc908ULL, 0xbb67ae8584caa73bULL, 0x3c6ef372fe94f82bULL,
      0xa54ff53a5f1d36f1ULL, 0x510e527fade682d1ULL, 0x9b05688c2b3e6c1fULL,
      0x1f83d9abfb41bd6bULL, 0x5be0cd19137e2179ULL};
  void Block(const char* p) {
    static constexpr std::array<uint64_t, 80> kK = {
        0x428a2f98d728ae22ULL, 0x7137449123ef65cdULL, 0xb5c0fbcfec4d3b2fULL,
        0xe9b5dba58189dbbcULL, 0x3956c25bf348b538ULL, 0x59f111f1b605d019ULL,
        0x923f82a4af194f9bULL, 0xab1c5ed5da6d8118ULL, 0xd807aa98a3030242ULL,
        0x12835b0145706fbeULL, 0x243185be4ee4b28cULL, 0x550c7dc3d5ffb4e2ULL,
        0x72be5d74f27b896fULL, 0x80deb1fe3b1696b1ULL, 0x9bdc06a725c71235ULL,
        0xc19bf174cf692694ULL, 0xe49b69c19ef14ad2ULL, 0xefbe4786384f25e3ULL,
        0x0fc19dc68b8cd5b5ULL, 0x240ca1cc77ac9c65ULL, 0x2de92c6f592b0275ULL,
        0x4a7484aa6ea6e483ULL, 0x5cb0a9dcbd41fbd4ULL, 0x76f988da831153b5ULL,
        0x983e5152ee66dfabULL, 0xa831c66d2db43210ULL, 0xb00327c898fb213fULL,
        0xbf597fc7beef0ee4ULL, 0xc6e00bf33da88fc2ULL, 0xd5a79147930aa725ULL,
        0x06ca6351e003826fULL, 0x142929670a0e6e70ULL, 0x27b70a8546d22ffcULL,
        0x2e1b21385c26c926ULL, 0x4d2c6dfc5ac42aedULL, 0x53380d139d95b3dfULL,
        0x650a73548baf63deULL, 0x766a0abb3c77b2a8ULL, 0x81c2c92e47edaee6ULL,
        0x92722c851482353bULL, 0xa2bfe8a14cf10364ULL, 0xa81a664bbc423001ULL,
        0xc24b8b70d0f89791ULL, 0xc76c51a30654be30ULL, 0xd192e819d6ef5218ULL,
        0xd69906245565a910ULL, 0xf40e35855771202aULL, 0x106aa07032bbd1b8ULL,
        0x19a4c116b8d2d0c8ULL, 0x1e376c085141ab53ULL, 0x2748774cdf8eeb99ULL,
        0x34b0bcb5e19b48a8ULL, 0x391c0cb3c5c95a63ULL, 0x4ed8aa4ae3418acbULL,
        0x5b9cca4f7763e373ULL, 0x682e6ff3d6b2b8a3ULL, 0x748f82ee5defb2fcULL,
        0x78a5636f43172f60ULL, 0x84c87814a1f0ab72ULL, 0x8cc702081a6439ecULL,
        0x90befffa23631e28ULL, 0xa4506cebde82bde9ULL, 0xbef9a3f7b2c67915ULL,
        0xc67178f2e372532bULL, 0xca273eceea26619cULL, 0xd186b8c721c0c207ULL,
        0xeada7dd6cde0eb1eULL, 0xf57d4f7fee6ed178ULL, 0x06f067aa72176fbaULL,
        0x0a637dc5a2c898a6ULL, 0x113f9804bef90daeULL, 0x1b710b35131c471bULL,
        0x28db77f523047d84ULL, 0x32caab7b40c72493ULL, 0x3c9ebe0a15c9bebcULL,
        0x431d67c49c100d4cULL, 0x4cc5d4becb3e42b6ULL, 0x597f299cfc657e2aULL,
        0x5fcb6fab3ad6faecULL, 0x6c44198c4a475817ULL};
    detail::Sha2Block<uint64_t, 80, 1, 8, 7, 19, 61, 6, 28, 34, 39, 14, 18, 41>(
        h_, kK, p);
  }
};

inline std::string Md5Digest(std::string_view d) {
  return detail::OneShotDigest<Md5>(d);
}
inline std::string Sha1Digest(std::string_view d) {
  return detail::OneShotDigest<Sha1>(d);
}
inline std::string Sha256Digest(std::string_view d) {
  return detail::OneShotDigest<Sha256>(d);
}
inline std::string Sha512Digest(std::string_view d) {
  return detail::OneShotDigest<Sha512>(d);
}

// Bit-exact port of FarmHash `farmhashna::Hash64` (GoogleSQL FARM_FINGERPRINT).
inline uint64_t FarmShiftMix(uint64_t val) { return val ^ (val >> 47); }

inline uint64_t FarmHashLen16(uint64_t u, uint64_t v, uint64_t mul) {
  const uint64_t a = FarmShiftMix((u ^ v) * mul);
  return FarmShiftMix((v ^ a) * mul) * mul;
}

inline std::pair<uint64_t, uint64_t> FarmWeakHashLen32WithSeeds(const char* s,
                                                                uint64_t a,
                                                                uint64_t b) {
  auto u64 = [s](size_t off) {
    return detail::Fetch<std::endian::little, uint64_t>(s + off);
  };
  a += u64(0);
  b = std::rotr(b + a + u64(24), 21);
  const uint64_t c = a;
  a += u64(8) + u64(16);
  b += std::rotr(a, 44);
  return {a + u64(24), b + c};
}

inline uint64_t FarmFingerprint64(std::string_view data) {
  constexpr uint64_t k0 = 0xc3a5c85c97cb3127ULL;
  constexpr uint64_t k1 = 0xb492b66fbe98f273ULL;
  constexpr uint64_t k2 = 0x9ae16a3b2f90404fULL;
  const char* s = data.data();
  const size_t len = data.size();
  const uint64_t mul = k2 + (len * 2);
  auto u64 = [](const char* p) {
    return detail::Fetch<std::endian::little, uint64_t>(p);
  };
  auto u32 = [](const char* p) {
    return detail::Fetch<std::endian::little, uint32_t>(p);
  };
  if (len <= 16) {
    if (len >= 8) {
      const uint64_t a = u64(s) + k2, b = u64(s + len - 8);
      return FarmHashLen16((std::rotr(b, 37) * mul) + a,
                           (std::rotr(a, 25) + b) * mul, mul);
    }
    if (len >= 4) {
      return FarmHashLen16(len + (uint64_t{u32(s)} << 3), u32(s + len - 4),
                           mul);
    }
    if (len > 0) {
      const uint32_t y = static_cast<uint8_t>(s[0]) +
                         (uint32_t{static_cast<uint8_t>(s[len >> 1])} << 8);
      const uint32_t z = static_cast<uint32_t>(len) +
                         (uint32_t{static_cast<uint8_t>(s[len - 1])} << 2);
      return FarmShiftMix((y * k2) ^ (z * k0)) * k2;
    }
    return k2;
  }
  auto mix32 = [mul](uint64_t a, uint64_t b, uint64_t c, uint64_t d,
                     uint64_t s1) {
    return FarmHashLen16(std::rotr(a + b, 43) + std::rotr(c, 30) + d,
                         a + std::rotr(b + s1, 18) + c, mul);
  };
  if (len <= 32) {
    return mix32(u64(s) * k1, u64(s + 8), u64(s + len - 8) * mul,
                 u64(s + len - 16) * k2, k2);
  }
  if (len <= 64) {
    const uint64_t a = u64(s) * k2, b = u64(s + 8);
    const uint64_t c = u64(s + len - 8) * mul, d = u64(s + len - 16) * k2;
    const uint64_t y = std::rotr(a + b, 43) + std::rotr(c, 30) + d;
    const uint64_t z = FarmHashLen16(y, a + std::rotr(b + k2, 18) + c, mul);
    return mix32(u64(s + 16) * mul, u64(s + 24), (y + u64(s + len - 32)) * mul,
                 (z + u64(s + len - 24)) * mul, a);
  }
  const uint64_t seed = 81;
  uint64_t x = (seed * k2) + u64(s), y = (seed * k1) + 113;
  uint64_t z = FarmShiftMix((y * k2) + 113) * k2;
  std::pair<uint64_t, uint64_t> v{0, 0}, w{0, 0};
  const char* const end = s + (((len - 1) / 64) * 64);
  const char* const last64 = end + ((len - 1) & 63) - 63;
  auto step = [&](const char* p, uint64_t m, uint64_t scale) {
    x = std::rotr(x + y + v.first + u64(p + 8), 37) * m;
    y = std::rotr(y + v.second + u64(p + 48), 42) * m;
    x ^= w.second * scale;
    y += (v.first * scale) + u64(p + 40);
    z = std::rotr(z + w.first, 33) * m;
    v = FarmWeakHashLen32WithSeeds(p, v.second * m, x + w.first);
    w = FarmWeakHashLen32WithSeeds(p + 32, z + w.second, y + u64(p + 16));
    std::swap(z, x);
  };
  do {
    step(s, k1, 1);
    s += 64;
  } while (s != end);
  const uint64_t lmul = k1 + ((z & 0xff) << 1);
  w.first += ((len - 1) & 63);
  v.first += w.first;
  w.first += v.first;
  step(last64, lmul, 9);
  return FarmHashLen16(
      (FarmHashLen16(v.first, w.first, lmul) + (FarmShiftMix(y) * k0)) + z,
      FarmHashLen16(v.second, w.second, lmul) + x, lmul);
}

}  // namespace tinylamb::digest

#endif  // TINYLAMB_DIGEST_HPP
