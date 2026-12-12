/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// #1055: Decode() must parse directly over the caller's bytes (a non-owning
// streambuf get area), not through a std::string copy fed to a
// std::stringstream.  These pins cover every behaviour the in-place buffer
// could break: EOF-at-end failbit on truncation, embedded NULs, the AtEnd()
// optional-trailing-field contract that peeks exactly one byte, and the
// zero-allocation performance contract itself.

#include "common/decoder.hpp"

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#ifdef _WIN32
#include <malloc.h>
#endif
#include <functional>
#include <limits>
#include <new>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/encoder.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "gtest/gtest.h"

namespace {

// Allocation counter driven by the global operator new replacement below;
// only the measuring thread's allocations count, so sanitizer runtime
// noise from background threads cannot flip the pin.
std::atomic<uint64_t> g_alloc_count{0};
std::atomic<bool> g_counting{false};
std::atomic<std::thread::id> g_measuring_thread;

inline void CountAllocationIfActive() {
  if (g_counting.load(std::memory_order_relaxed) &&
      std::this_thread::get_id() ==
          g_measuring_thread.load(std::memory_order_relaxed)) {
    g_alloc_count.fetch_add(1, std::memory_order_relaxed);
  }
}

[[maybe_unused]] const auto kKeepCounterHelper = &CountAllocationIfActive;

}  // namespace

#ifdef __has_feature
#define TINYLAMB_HAS_SANITIZER_FEATURE \
  (__has_feature(address_sanitizer) || __has_feature(thread_sanitizer))
#else
#define TINYLAMB_HAS_SANITIZER_FEATURE 0
#endif

#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__) && \
    !TINYLAMB_HAS_SANITIZER_FEATURE
// NOLINTBEGIN(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory):
// This test executable replaces the global allocation pair to count
// allocations. The replaceable global allocation functions delegate to
// malloc/free. Replace the allocation and deallocation paths together to
// preserve pairing.
[[gnu::noinline]] void* operator new(std::size_t n) {
  CountAllocationIfActive();
  // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory):
  // global operator new.
  void* p = std::malloc(n == 0 ? 1 : n);
  // NOLINTNEXTLINE(cppcoreguidelines-no-malloc) raw-buffer test
  if (p == nullptr) {
    throw std::bad_alloc();
  }
  return p;
}
void* operator new[](std::size_t n) {
  CountAllocationIfActive();
  // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory):
  // global operator new[].
  void* p = std::malloc(n == 0 ? 1 : n);
  if (p == nullptr) {
    // NOLINTNEXTLINE(cppcoreguidelines-no-malloc) raw-buffer test
    throw std::bad_alloc();
  }
  return p;
}
void* operator new(std::size_t n, std::align_val_t a) {
  CountAllocationIfActive();
  const auto align = std::max(static_cast<std::size_t>(a), sizeof(void*));
  std::size_t size = n == 0 ? 1 : n;
  if (!std::has_single_bit(align) ||
      size > std::numeric_limits<std::size_t>::max() - (align - 1)) {
    throw std::bad_alloc();
  }
  size = (size + align - 1) & ~(align - 1);
  // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory):
  // aligned operator new.
#ifdef _WIN32
  void* p = _aligned_malloc(size, align);
#else
  void* p = std::aligned_alloc(align, size);
#endif
  if (p == nullptr) {
    throw std::bad_alloc();
  }
  return p;
}
void* operator new[](std::size_t n, std::align_val_t a) {
  return operator new(n, a);
}
[[gnu::noinline]] void operator delete(void* p) noexcept {
  // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory):
  // paired global delete.
  std::free(p);
}
[[gnu::noinline]] void operator delete[](void* p) noexcept {
  // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory):
  // paired global delete[].
  std::free(p);
}
void operator delete(void* p, std::size_t /*unused*/) noexcept {
  // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory):
  // sized global delete.
  ::operator delete(p);
}
void operator delete[](void* p, std::size_t /*unused*/) noexcept {
  // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory):
  // sized global delete[].
  ::operator delete[](p);
}
void operator delete(void* p, std::align_val_t /*unused*/) noexcept {
  // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory):
  // aligned global delete.
#ifdef _WIN32
  _aligned_free(p);
#else
  std::free(p);
#endif
}
void operator delete[](void* p, std::align_val_t /*unused*/) noexcept {
  // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory):
  // aligned global delete[].
#ifdef _WIN32
  _aligned_free(p);
#else
  std::free(p);
#endif
}
void operator delete(void* p, std::size_t /*unused*/,
                     std::align_val_t /*unused*/) noexcept {
  // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory):
  // aligned sized delete.
#ifdef _WIN32
  _aligned_free(p);
#else
  std::free(p);
#endif
}
// NOLINTNEXTLINE(cppcoreguidelines-no-malloc) raw-buffer test
void operator delete[](void* p, std::size_t /*unused*/,
                       std::align_val_t /*unused*/) noexcept {
  // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory):
  // aligned sized delete[].
#ifdef _WIN32
  _aligned_free(p);
#else
  std::free(p);
#endif
}
// NOLINTEND(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)
#endif
#undef TINYLAMB_HAS_SANITIZER_FEATURE

namespace tinylamb {

// NOLINTNEXTLINE(cppcoreguidelines-no-malloc) raw-buffer test
namespace {

class
    ScopedAllocationCount {  // NOLINT(cppcoreguidelines-special-member-functions):
                             // scope-owned cleanup.

 public:
  ScopedAllocationCount() {
    g_alloc_count.store(0, std::memory_order_relaxed);
    g_measuring_thread.store(std::this_thread::get_id(),
                             std::memory_order_relaxed);
    g_counting.store(true, std::memory_order_seq_cst);
  }
  ~ScopedAllocationCount() {
    g_counting.store(false, std::memory_order_seq_cst);
  }
};

uint64_t MeasureAllocations(const std::function<void()>& fn) {
  const ScopedAllocationCount measuring;
  fn();
  return g_alloc_count.load(std::memory_order_relaxed);
}

// Reads an optional trailing double the way ColumnStats::correlation_ does:
// the payload may legally end after the first field.
struct TrailingField final {
  uint64_t head{0};
  double tail{0.0};

  friend Decoder& operator>>(Decoder& dec, TrailingField& f) {
    dec >> f.head;
    if (!dec.Failed() && !dec.AtEnd()) {
      dec >> f.tail;
    }
    return dec;
  }
  friend Encoder& operator<<(Encoder& enc, const TrailingField& f) {
    enc << f.head << f.tail;
    return enc;
  }
};

struct ThrowingBadAlloc {
  friend Encoder& operator<<(Encoder& /*enc*/,
                             const ThrowingBadAlloc& /*unused*/) {
    throw std::bad_alloc();
  }
};

struct ThrowingLengthError {
  friend Encoder& operator<<(Encoder& /*enc*/,
                             const ThrowingLengthError& /*unused*/) {
    throw std::length_error("too long");
  }
};

struct ThrowingElement {
  friend Decoder& operator>>(Decoder& /*dec*/, ThrowingElement& /*unused*/) {
    throw std::bad_alloc();
  }
};

}  // namespace

TEST(DecoderTest, DecodeRejectsTrailingBytes) {
  const std::string encoded = Encode(uint64_t{123});
  ASSERT_TRUE(Decode<uint64_t>(encoded).HasValue());
  const auto trailing = Decode<uint64_t>(encoded + "garbage");
  EXPECT_EQ(trailing.GetStatus(), Status::kCorrupt);
}

TEST(DecoderTest, EncoderSnapshotsAliasedStringViewBeforeGrowth) {
  std::string bytes = "abcdefghijklmnop";
  bytes.shrink_to_fit();
  const std::string original = bytes.substr(3, 9);
  const size_t prefix = bytes.size();
  Encoder encoder(bytes);
  encoder << std::string_view(bytes).substr(3, 9);
  const auto decoded =
      Decode<std::string>(std::string_view(bytes).substr(prefix));
  ASSERT_TRUE(decoded.HasValue());
  EXPECT_EQ(decoded.Value(), original);
}

TEST(DecoderTest, TryEncodeChecksStringLengthWithoutTruncation) {
  constexpr size_t limit = std::numeric_limits<bin_size_t>::max();
  const std::string supported(limit, 'a');
  const auto encoded = TryEncode(supported);
  ASSERT_TRUE(encoded.HasValue());
  const auto decoded = Decode<std::string>(encoded.Value());
  ASSERT_TRUE(decoded.HasValue());
  EXPECT_EQ(decoded.Value(), supported);
  const std::string oversized(limit + 1, 'a');
  EXPECT_EQ(TryEncode(oversized).GetStatus().GetCode(),
            StatusCode::kTooBigData);
}

TEST(DecoderTest, EncodedVectorLengthMatchesDecoderLimit) {
  std::vector<uint8_t> values(kMaxSerializedVectorElements, uint8_t{7});
  const auto encoded = TryEncode(values);
  ASSERT_TRUE(encoded.HasValue());
  const auto decoded = Decode<std::vector<uint8_t>>(encoded.Value());
  ASSERT_TRUE(decoded.HasValue());
  EXPECT_EQ(decoded.Value(), values);

  values.push_back(7);
  std::string bytes;
  Encoder encoder(bytes);
  encoder << values << uint8_t{1};
  EXPECT_EQ(encoder.GetStatus().GetCode(), StatusCode::kTooBigData);
  EXPECT_TRUE(bytes.empty());
}

TEST(DecoderTest, DecodeRoundTripsOverStringViewStorage) {
  std::string payload;
  {
    Encoder enc(payload);
    enc << uint64_t(0xdeadbeefcafeULL) << std::string("ab\0cd", 5)
        << uint32_t(7);
  }
  // A char vector has no NUL terminator guarantee at the view end; Decode
  // must rely on the length alone.
  const std::vector<char> storage(payload.begin(), payload.end());
  const std::string_view view(storage.data(), storage.size());

  using Head = std::pair<uint64_t, std::string>;
  ASSIGN_OR_ASSERT_FAIL(
      Head, head, Decode<Head>(view.substr(0, view.size() - sizeof(uint32_t))));
  EXPECT_EQ(head.first, 0xdeadbeefcafeULL);
  EXPECT_EQ(head.second, std::string("ab\0cd", 5));
}

TEST(DecoderTest, DecodeRejectsTruncatedPayload) {
  std::string payload;
  {
    Encoder enc(payload);
    enc << std::vector<uint64_t>{1, 2, 3};
  }
  for (size_t cut = 1; cut < payload.size(); ++cut) {
    auto decoded = Decode<std::vector<uint64_t>>(payload.substr(0, cut));
    ASSERT_FALSE(decoded.HasValue()) << "cut=" << cut;
    EXPECT_EQ(decoded.GetStatus(), Status::kCorrupt) << "cut=" << cut;
  }
  ASSIGN_OR_ASSERT_FAIL(std::vector<uint64_t>, full,
                        Decode<std::vector<uint64_t>>(payload));
  EXPECT_EQ(full, (std::vector<uint64_t>{1, 2, 3}));
}

TEST(DecoderTest, DecodeEmptyInputFailsCorrupt) {
  auto decoded = Decode<uint64_t>(std::string_view());
  ASSERT_FALSE(decoded.HasValue());
  EXPECT_EQ(decoded.GetStatus(), Status::kCorrupt);
}

TEST(DecoderTest, AtEndSeesTrueExactlyAtBufferEnd) {
  std::string head_only;
  {
    Encoder enc(head_only);
    enc << uint64_t(41);
  }
  std::string both;
  {
    Encoder enc(both);
    enc << TrailingField{.head = 42, .tail = 0.5};
  }
  ASSIGN_OR_ASSERT_FAIL(TrailingField, missing,
                        Decode<TrailingField>(head_only));
  EXPECT_EQ(missing.head, 41U);
  EXPECT_EQ(missing.tail, 0.0);
  ASSIGN_OR_ASSERT_FAIL(TrailingField, present, Decode<TrailingField>(both));
  EXPECT_EQ(present.head, 42U);
  EXPECT_EQ(present.tail, 0.5);
}

// #1055's performance contract: decoding a POD payload must not touch the
// heap at all.  The old body (std::string copy feeding a std::stringstream)
// allocated at least twice per Decode; the in-place get area does neither.
TEST(DecoderTest, AllocationMeasurementStopsOnException) {
  EXPECT_THROW(MeasureAllocations([] { throw std::bad_alloc(); }),
               std::bad_alloc);
  EXPECT_FALSE(g_counting.load(std::memory_order_relaxed));
}

TEST(DecoderTest, DecodeOfPlainPayloadPerformsNoHeapAllocation) {
  std::string payload;
  {
    Encoder enc(payload);
    enc << TrailingField{.head = 7, .tail = 0.25};
  }
  // Warm up: the first Decode may pull in lazy static init outside the
  // measurement window.
  (void)Decode<TrailingField>(payload);
  std::atomic<uint64_t> sink{0};
  const auto measured = MeasureAllocations([&] {
    for (int i = 0; i < 100; ++i) {
      StatusOr<TrailingField> decoded = Decode<TrailingField>(payload);
      if (decoded.HasValue()) {
        sink.fetch_add(decoded.Value().head, std::memory_order_relaxed);
      }
    }
  });
  EXPECT_EQ(sink.load(), 700U);
  EXPECT_EQ(measured, 0U) << "Decode of a 16-byte POD payload allocated "
                          << measured
                          << " times (copy + stringstream regression?)";
}

TEST(DecoderTest, VectorBoolRoundTripsThroughEncodeAndDecode) {
  const std::vector<bool> input = {true, false, true, true, false, false, true};

  ASSIGN_OR_ASSERT_FAIL(std::string, encoded, TryEncode(input));
  ASSIGN_OR_ASSERT_FAIL(std::vector<bool>, decoded,
                        Decode<std::vector<bool>>(encoded));

  EXPECT_EQ(decoded, input);
}

TEST(DecoderTest, TryEncodeCatchesAllocationAndLengthErrors) {
  EXPECT_EQ(TryEncode(ThrowingBadAlloc{}).GetStatus().GetCode(),
            StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(TryEncode(ThrowingLengthError{}).GetStatus().GetCode(),
            StatusCode::kTooBigData);
}

TEST(DecoderTest, DecoderVectorElementBadAllocSetsFailbitWithoutThrowing) {
  std::string payload;
  {
    Encoder enc(payload);
    enc << uint64_t{2};
  }
  std::istringstream iss(payload);
  Decoder dec(iss);
  std::vector<ThrowingElement> out;

  EXPECT_NO_THROW(dec >> out);

  EXPECT_TRUE(dec.Failed());
  EXPECT_TRUE(out.empty());
}

TEST(DecoderTest, EncoderOstreamFailureReflectedInGetStatus) {
  class FailingStreambuf final : public std::streambuf {
   protected:
    int_type overflow(int_type /*ch*/) override { return traits_type::eof(); }
    std::streamsize xsputn(const char* /*s*/, std::streamsize /*n*/) override {
      return 0;
    }
  };
  FailingStreambuf buf;
  std::ostream failing_os(&buf);
  Encoder enc(failing_os);

  enc << std::string_view("hello world");

  EXPECT_EQ(enc.GetStatus().GetCode(), StatusCode::kIOError);
}

}  // namespace tinylamb
