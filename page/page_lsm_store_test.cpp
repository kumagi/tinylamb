/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "page/page_lsm_store.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <new>
#include <string>
#include <vector>

#include "common/crc32c.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/file_io.hpp"

namespace {

[[maybe_unused]] thread_local int allocations_before_failure = -1;

}  // namespace

#ifdef __has_feature
#define TINYLAMB_HAS_SANITIZER_FEATURE \
  (__has_feature(address_sanitizer) || __has_feature(thread_sanitizer))
#else
#define TINYLAMB_HAS_SANITIZER_FEATURE 0
#endif

#if !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__) && \
    !TINYLAMB_HAS_SANITIZER_FEATURE
constexpr bool kOomInjectionEnabled = true;
// Inject a single allocation failure in this test executable and thread.
[[gnu::noinline]] void* operator new(std::size_t bytes) {
  if (allocations_before_failure == 0) {
    allocations_before_failure = -1;
    throw std::bad_alloc();
  }
  if (allocations_before_failure > 0) {
    --allocations_before_failure;
  }
  // The replacement global operator new must allocate without calling itself.
  // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)
  if (void* result = std::malloc(bytes == 0 ? 1 : bytes)) {
    return result;
  }
  throw std::bad_alloc();
}

[[gnu::noinline]] void operator delete(void* ptr) noexcept {
  // The replacement global operator delete pairs with the malloc above.
  // NOLINTNEXTLINE(cppcoreguidelines-no-malloc,cppcoreguidelines-owning-memory)
  std::free(ptr);
}
void operator delete(void* ptr, std::size_t /*unused*/) noexcept {
  ::operator delete(ptr);
}
#else
constexpr bool kOomInjectionEnabled = false;
#endif
#undef TINYLAMB_HAS_SANITIZER_FEATURE

namespace tinylamb {
namespace {

TEST(LsmRunWriterTest, RejectsEntryLargerThanReadableBlock) {
  std::mutex mutex;
  uint64_t offset = 0, count = 0;
  bool tombstones = false, emitted = false;
  std::vector<LsmRunBlockMeta> blocks;
  const Status result = WriteLsmRunStream(
      -1, mutex, &offset,
      [&](LsmRunEntry* entry) {
        if (emitted) {
          return false;
        }
        emitted = true;
        entry->key = "k";
        entry->value.assign(size_t{64} << 20, 'x');
        return true;
      },
      &blocks, &count, &tombstones);
  EXPECT_EQ(result, Status::kTooBigData);
  EXPECT_TRUE(blocks.empty());
  EXPECT_EQ(offset, 0U);
}

struct TempRunFile {  // NOLINT(cppcoreguidelines-special-member-functions):
                      // scope-owned cleanup.
  int fd = platform::OpenUnlinkedTempFile();
  ~TempRunFile() {
    if (fd >= 0) {
      platform::CloseFile(fd);
    }
  }
};

// Prefix-shared keys, LSNs that go down as well as up, tombstones, empty and
// non-empty values, and enough entries to span several blocks all survive the
// v2 block encoding, read back through the cursor and through Find.
TEST(LsmRunWriterTest, PrefixCompressedBlocksRoundTrip) {
  TempRunFile run;
  ASSERT_GE(run.fd, 0);
  std::vector<LsmRunEntry> entries;
  for (int i = 0; i < 5000; ++i) {
    std::array<char, 32> key{};
    (void)std::snprintf(key.data(), key.size(), "gram%02d|%08d", i / 700,
                        i * 7);
    entries.push_back(LsmRunEntry{
        .key = key.data(),
        .value = i % 3 == 0 ? std::string() : std::string(i % 5, 'v'),
        .deleted = i % 11 == 0,
        .committed_lsn = static_cast<lsn_t>(1000000 - (((i * 37) % 5000) * 3)),
    });
  }
  entries.push_back(
      LsmRunEntry{.key = "gram99|dup", .value = {}, .committed_lsn = 9});
  entries.push_back(
      LsmRunEntry{.key = "gram99|dup", .value = {}, .committed_lsn = 3});
  std::mutex file_mu;
  uint64_t end = 0, count = 0;
  bool tombstones = false;
  std::vector<LsmRunBlockMeta> blocks;
  size_t next = 0;

  ASSERT_EQ(WriteLsmRunStream(
                run.fd, file_mu, &end,
                [&](LsmRunEntry* entry) {
                  if (next == entries.size()) {
                    return false;
                  }
                  *entry = entries[next++];
                  return true;
                },
                &blocks, &count, &tombstones),
            Status::kSuccess);

  EXPECT_EQ(count, entries.size());
  EXPECT_TRUE(tombstones);
  ASSERT_FALSE(blocks.empty());
  EXPECT_GT(blocks.front().FilterBytes(), 0U);
  EXPECT_FALSE(blocks.front().MayContain("gram00|00000001"));
  EXPECT_FALSE(
      blocks.front().MayContainRange("gram00|00000001", "gram00|00000006"));
  size_t checked = 0;
  for (const auto& block : blocks) {
    for (size_t i = 0; i < block.entry_count; ++i) {
      const auto& key = entries.at(checked++).key;
      ASSERT_TRUE(block.MayContain(key));
      ASSERT_TRUE(block.MayContainRange(key, key));
    }
  }
  EXPECT_GT(blocks.size(), 4U);         // the per-block entry cap splits them
  EXPECT_LT(end, entries.size() * 20);  // well under the v1 ~37 B/entry
  LsmBlockCache cache;
  LsmRunCursor cursor(run.fd, file_mu, cache, /*run_id=*/7, blocks,
                      /*cache_limit_bytes=*/8 << 20, /*populate_cache=*/true);
  ASSERT_EQ(cursor.SeekToFirst(), Status::kSuccess);
  for (const LsmRunEntry& expected : entries) {
    ASSERT_TRUE(cursor.Valid());
    const LsmRunEntry& got = cursor.Current();
    ASSERT_EQ(got.key, expected.key);
    ASSERT_EQ(got.value, expected.value);
    ASSERT_EQ(got.deleted, expected.deleted);
    ASSERT_EQ(got.committed_lsn, expected.committed_lsn);
    ASSERT_EQ(cursor.Next(), Status::kSuccess);
  }
  EXPECT_FALSE(cursor.Valid());
  ASSERT_EQ(cursor.Seek("gram03|"), Status::kSuccess);
  ASSERT_TRUE(cursor.Valid());
  EXPECT_EQ(cursor.Current().key, entries[2100].key);
}

TEST(LsmRunWriterTest, CorruptPrefixCompressedBlockIsRejected) {
  TempRunFile run;
  ASSERT_GE(run.fd, 0);
  std::mutex file_mu;
  uint64_t end = 0, count = 0;
  bool tombstones = false;
  std::vector<LsmRunBlockMeta> blocks;
  int next = 0;
  ASSERT_EQ(WriteLsmRunStream(
                run.fd, file_mu, &end,
                [&](LsmRunEntry* entry) {
                  if (next == 3) {
                    return false;
                  }
                  *entry = LsmRunEntry{.key = "key" + std::to_string(next++),
                                       .value = {}};
                  return true;
                },
                &blocks, &count, &tombstones),
            Status::kSuccess);
  ASSERT_EQ(blocks.size(), 1U);
  // Claim a longer shared prefix than the previous key has, then reseal the
  // CRC so only the structural check can reject it.
  std::string raw(blocks[0].length, '\0');
  ASSERT_EQ(platform::Pread(run.fd, raw.data(), raw.size(),
                            static_cast<int64_t>(blocks[0].offset)),
            static_cast<ssize_t>(raw.size()));
  const size_t second_entry = 8 + 1 + 1 + 4 + 1 + 1;  // header + entry 0
  raw[second_entry] = 0x7F;
  const uint32_t crc = Crc32C(raw.data(), raw.size() - sizeof(uint32_t));
  std::memcpy(raw.data() + raw.size() - sizeof(uint32_t), &crc, sizeof(crc));
  ASSERT_EQ(platform::Pwrite(run.fd, raw.data(), raw.size(),
                             static_cast<int64_t>(blocks[0].offset)),
            static_cast<ssize_t>(raw.size()));

  LsmBlockCache cache;
  EXPECT_EQ(cache.GetOrLoad(run.fd, file_mu, 1, 0, blocks[0], 1 << 20, false)
                .GetStatus(),
            Status::kCorrupt);
}

TEST(LsmBlockCacheTest, AllocationFailureReturnsStatusAndLeavesCacheUsable) {
  struct TempRun {  // NOLINT(cppcoreguidelines-special-member-functions):
                    // scope-owned cleanup.
    int fd = platform::OpenUnlinkedTempFile();
    ~TempRun() {
      if (fd >= 0) {
        platform::CloseFile(fd);
      }
    }
  } run;
  ASSERT_GE(run.fd, 0);
  std::mutex file_mu;
  uint64_t end = 0;
  uint64_t count = 0;
  bool tombstones = false;
  std::vector<LsmRunBlockMeta> blocks;
  bool wrote = false;
  const std::string payload(128, 'v');
  ASSERT_EQ(WriteLsmRunStream(
                run.fd, file_mu, &end,
                [&](LsmRunEntry* entry) {
                  if (wrote) {
                    return false;
                  }
                  *entry = LsmRunEntry{.key = "key", .value = payload};
                  wrote = true;
                  return true;
                },
                &blocks, &count, &tombstones),
            Status::kSuccess);
  ASSERT_EQ(blocks.size(), 1U);

  const size_t initial_storage = ProcessMemoryBudget::Global().StorageUsed();
  for (int fail_after = 0; fail_after < 32; ++fail_after) {
    SCOPED_TRACE(fail_after);
    LsmBlockCache cache;
    auto attempted = [&] {
      struct
          ResetFailure {  // NOLINT(cppcoreguidelines-special-member-functions):
                          // scope-owned cleanup.
        ~ResetFailure() { allocations_before_failure = -1; }
      } reset_failure;
      allocations_before_failure = fail_after;
      return cache.GetOrLoad(run.fd, file_mu, 1, 0, blocks.front(), 64 << 10,
                             /*populate_cache=*/true);
    }();
    if (attempted.HasValue()) {
      if (kOomInjectionEnabled) {
        EXPECT_GE(fail_after, 5);
      }
      ASSERT_NE(attempted.Value(), nullptr);
      return;
    }
    EXPECT_EQ(attempted.GetStatus(), Status::kMemoryLimitExceeded);
    EXPECT_EQ(cache.CachedBytes(), 0U);
    EXPECT_EQ(ProcessMemoryBudget::Global().StorageUsed(), initial_storage);
    const auto retry =
        cache.GetOrLoad(run.fd, file_mu, 1, 0, blocks.front(), 64 << 10, true);
    ASSERT_TRUE(retry.HasValue()) << retry.GetStatus();
    ASSERT_NE(retry.Value(), nullptr);
    ASSERT_NE(retry.Value()->Find("key"), nullptr);
    EXPECT_EQ(retry.Value()->Find("key")->value, payload);
    cache.Clear();
    EXPECT_EQ(ProcessMemoryBudget::Global().StorageUsed(), initial_storage);
  }
  ADD_FAILURE() << "the cache did not populate after all injected failures";
}

// T4094: Current() must not dereference a reset block_ (or index past the
// last decoded entry) when a consumer forgets to check Valid().
TEST(LsmRunCursorTest, CurrentOnInvalidCursorYieldsEmptyEntry) {
  std::mutex file_mu;
  LsmBlockCache cache;
  const int fd = -1;
  LsmRunCursor cursor(fd, file_mu, cache, /*run_id=*/1, /*blocks=*/{},
                      /*cache_limit_bytes=*/64 << 10,
                      /*populate_cache=*/false);
  ASSERT_FALSE(cursor.Valid());
  const LsmRunEntry& entry = cursor.Current();
  EXPECT_TRUE(entry.key.empty());
  EXPECT_TRUE(entry.value.empty());
  EXPECT_FALSE(entry.deleted);
}

TEST(LsmBlockCacheTest,
     RejectedNormalAndEmergencyReserveDoesNotRefundOtherOwnerBytes) {
  struct TempRun {  // NOLINT(cppcoreguidelines-special-member-functions):
                    // scope-owned cleanup.
    int fd = platform::OpenUnlinkedTempFile();
    ~TempRun() {
      if (fd >= 0) {
        platform::CloseFile(fd);
      }
    }
  } run;
  ASSERT_GE(run.fd, 0);
  std::mutex file_mu;
  uint64_t end = 0;
  uint64_t count = 0;
  bool tombstones = false;
  std::vector<LsmRunBlockMeta> blocks;
  bool wrote = false;
  const std::string payload(512, 'x');
  ASSERT_EQ(WriteLsmRunStream(
                run.fd, file_mu, &end,
                [&](LsmRunEntry* entry) {
                  if (wrote) {
                    return false;
                  }
                  *entry = LsmRunEntry{.key = "k", .value = payload};
                  wrote = true;
                  return true;
                },
                &blocks, &count, &tombstones),
            Status::kSuccess);
  ASSERT_EQ(blocks.size(), 1U);

  auto& budget = ProcessMemoryBudget::Global();
  const size_t initial_storage = budget.StorageUsed();
  const size_t other_owner_bytes = 4096;
  const size_t target_cap = initial_storage + other_owner_bytes;
  budget.SetStoragePoolLimitForTest(target_cap);
  const bool reserved_other =
      budget.TryReserve(MemoryPoolKind::kStorage, other_owner_bytes,
                        /*respect_soft_limit=*/false);
  const size_t emergency_fill =
      budget.EmergencyLimit() > budget.EmergencyUsed()
          ? budget.EmergencyLimit() - budget.EmergencyUsed()
          : 0;
  const bool reserved_emergency =
      emergency_fill > 0 &&
      budget.ReserveEmergency(MemoryPoolKind::kStorage, emergency_fill);
  struct RestoreBudget {  // NOLINT(cppcoreguidelines-special-member-functions):
                          // scope-owned cleanup.
    ProcessMemoryBudget& b;
    bool rel_other;
    size_t other_bytes;
    bool rel_em;
    size_t em_bytes;
    ~RestoreBudget() {
      if (rel_em) {
        b.ReleaseEmergency(MemoryPoolKind::kStorage, em_bytes);
      }
      if (rel_other) {
        b.Release(MemoryPoolKind::kStorage, other_bytes);
      }
      b.SetStoragePoolLimitForTest(0);
    }
  } restore{.b = budget,
            .rel_other = reserved_other,
            .other_bytes = other_owner_bytes,
            .rel_em = reserved_emergency,
            .em_bytes = emergency_fill};
  ASSERT_TRUE(reserved_other);
  const size_t baseline_storage = budget.StorageUsed();
  ASSERT_GE(baseline_storage, target_cap);

  LsmBlockCache cache;
  const auto loaded = cache.GetOrLoad(run.fd, file_mu, 1, 0, blocks.front(),
                                      64 << 10, /*populate_cache=*/true);
  ASSERT_TRUE(loaded.HasValue()) << loaded.GetStatus();
  ASSERT_GT(cache.CachedBytes(), 0U);
  EXPECT_EQ(budget.StorageUsed(), baseline_storage);

  cache.EvictToTarget(0);
  EXPECT_EQ(cache.CachedBytes(), 0U);
  EXPECT_EQ(budget.StorageUsed(), baseline_storage);

  const auto loaded2 = cache.GetOrLoad(run.fd, file_mu, 1, 0, blocks.front(),
                                       64 << 10, /*populate_cache=*/true);
  ASSERT_TRUE(loaded2.HasValue()) << loaded2.GetStatus();
  cache.Clear();
  EXPECT_EQ(cache.CachedBytes(), 0U);
  EXPECT_EQ(budget.StorageUsed(), baseline_storage);
}

TEST(LsmBlockCacheTest, RejectsV2BlockExceedingMaxEntriesOrDecodedPayloadCap) {
  struct TempRun {  // NOLINT(cppcoreguidelines-special-member-functions):
                    // scope-owned cleanup.
    int fd = platform::OpenUnlinkedTempFile();
    ~TempRun() {
      if (fd >= 0) {
        platform::CloseFile(fd);
      }
    }
  } run;
  ASSERT_GE(run.fd, 0);
  auto append_le32 = [](std::string* out, uint32_t v) {
    out->append(reinterpret_cast<const char*>(&v), sizeof(v));
  };
  auto append_varint = [](std::string* out, uint64_t v) {
    while (v >= 0x80U) {
      out->push_back(static_cast<char>((v & 0x7FU) | 0x80U));
      v >>= 7U;
    }
    out->push_back(static_cast<char>(v));
  };
  constexpr uint32_t kMagicV2 = 0x544C5232U;

  std::string too_many_entries;
  append_le32(&too_many_entries, kMagicV2);
  const uint32_t over_count = LsmRunBlockMeta::kMaxEntries + 1;
  append_le32(&too_many_entries, over_count);
  for (uint32_t i = 0; i < over_count; ++i) {
    append_varint(&too_many_entries, 0);
    append_varint(&too_many_entries, 0);
    append_varint(&too_many_entries, 0);
    append_varint(&too_many_entries, 0);
  }
  append_le32(&too_many_entries,
              Crc32C(too_many_entries.data(), too_many_entries.size()));

  std::string expanded_prefix;
  append_le32(&expanded_prefix, kMagicV2);
  constexpr uint32_t kSharedEntries = 80;
  constexpr size_t kBaseKeyLen = size_t{1} << 20;
  append_le32(&expanded_prefix, kSharedEntries);
  append_varint(&expanded_prefix, 0);
  append_varint(&expanded_prefix, kBaseKeyLen);
  expanded_prefix.append(kBaseKeyLen, 'a');
  append_varint(&expanded_prefix, 0);
  append_varint(&expanded_prefix, 0);
  for (uint32_t i = 1; i < kSharedEntries; ++i) {
    append_varint(&expanded_prefix, kBaseKeyLen);
    append_varint(&expanded_prefix, 0);
    append_varint(&expanded_prefix, 0);
    append_varint(&expanded_prefix, 0);
  }
  append_le32(&expanded_prefix,
              Crc32C(expanded_prefix.data(), expanded_prefix.size()));

  ASSERT_EQ(platform::Pwrite(run.fd, too_many_entries.data(),
                             too_many_entries.size(), 0),
            static_cast<ssize_t>(too_many_entries.size()));
  const uint64_t second_offset = too_many_entries.size();
  ASSERT_EQ(
      platform::Pwrite(run.fd, expanded_prefix.data(), expanded_prefix.size(),
                       static_cast<int64_t>(second_offset)),
      static_cast<ssize_t>(expanded_prefix.size()));
  std::mutex file_mu;
  LsmBlockCache cache;
  const LsmRunBlockMeta meta_count{
      .last_key = "",
      .offset = 0,
      .length = static_cast<uint32_t>(too_many_entries.size()),
      .entry_count = over_count,
  };
  const LsmRunBlockMeta meta_expand{
      .last_key = "",
      .offset = second_offset,
      .length = static_cast<uint32_t>(expanded_prefix.size()),
      .entry_count = kSharedEntries,
  };

  const auto res_count =
      cache.GetOrLoad(run.fd, file_mu, 1, 0, meta_count, size_t{64} << 20,
                      /*populate_cache=*/true);
  const auto res_expand =
      cache.GetOrLoad(run.fd, file_mu, 1, 1, meta_expand, size_t{64} << 20,
                      /*populate_cache=*/true);

  EXPECT_FALSE(res_count.HasValue());
  EXPECT_EQ(res_count.GetStatus(), Status::kCorrupt);
  EXPECT_FALSE(res_expand.HasValue());
  EXPECT_EQ(res_expand.GetStatus(), Status::kCorrupt);
}

}  // namespace
}  // namespace tinylamb
