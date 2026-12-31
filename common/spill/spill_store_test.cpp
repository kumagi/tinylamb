/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/spill/spill_store.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <numeric>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "common/container_util.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/file_io.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"

namespace tinylamb {
namespace {

struct TempDirGuard {
  std::filesystem::path path;
  explicit TempDirGuard(std::string_view prefix) {
    std::error_code ec;
    path = std::filesystem::temp_directory_path(ec) /
           (std::string(prefix) + "_" + RandomString());
    if (ec) {
      throw std::runtime_error("cannot create temp dir: " + ec.message());
    }
    std::filesystem::create_directories(path, ec);
    if (ec) {
      throw std::runtime_error("cannot create temp dir " + path.string() +
                               ": " + ec.message());
    }
  }
  TempDirGuard(const TempDirGuard&) = delete;
  TempDirGuard& operator=(const TempDirGuard&) = delete;
  TempDirGuard(TempDirGuard&&) = delete;
  TempDirGuard& operator=(TempDirGuard&&) = delete;
  ~TempDirGuard() {
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
  }
};

TEST(SpillStoreTest, LazyOpenAndUnlinkedTempDirRemainsEmpty) {
  TempDirGuard dir("spill_store_lazy");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  EXPECT_EQ(store.Stats().open_fds, 0);
  auto seg = store.AllocateSegment();
  ASSERT_EQ(seg.GetStatus().GetCode(), StatusCode::kSuccess);
  EXPECT_EQ(store.Stats().open_fds, 0);
  EXPECT_EQ(store.Stats().live_segments, 1U);

  std::vector<uint8_t> payload(200000, 0x5A);
  for (size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<uint8_t>((i * 31 + 7) & 0xff);
  }
  ASSERT_EQ(store.Append(seg.Value(), payload.data(), payload.size()),
            Status::kSuccess);
  EXPECT_EQ(store.Stats().open_fds, 1);

  std::error_code ec;
  EXPECT_TRUE(std::filesystem::is_empty(dir.path, ec)) << ec.message();

  std::vector<uint8_t> out(payload.size(), 0);
  ASSERT_EQ(store.Read(seg.Value(), 0, out.data(), out.size()),
            Status::kSuccess);
  EXPECT_EQ(out, payload);

  // Also test partial offset reads across block boundary.
  std::vector<uint8_t> slice(5000, 0);
  const uint64_t off = SpillStore::kBlockSize - 1000;
  ASSERT_EQ(store.Read(seg.Value(), off, slice.data(), slice.size()),
            Status::kSuccess);
  EXPECT_TRUE(std::equal(slice.begin(), slice.end(), payload.begin() + off));

  store.DropSegment(seg.Value());
  EXPECT_EQ(store.Stats().current_active_bytes, 0U);
  EXPECT_EQ(store.Stats().physical_file_bytes, 0U);
}

TEST(SpillStoreTest, TenThousandSegmentsMaintainConstantOpenFds) {
  TempDirGuard dir("spill_store_10k");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  constexpr int kSegments = 10000;
  std::vector<SpillSegmentId> ids;
  ids.reserve(kSegments);
  for (int i = 0; i < kSegments; ++i) {
    auto id_or = store.AllocateSegment();
    ASSERT_EQ(id_or.GetStatus().GetCode(), StatusCode::kSuccess);
    const SpillSegmentId id = id_or.Value();
    ids.push_back(id);
    const uint64_t val = static_cast<uint64_t>(i) * 1000003ULL;
    ASSERT_EQ(store.Append(id, &val, sizeof(val)), Status::kSuccess);
  }

  const SpillStoreStats stats = store.Stats();
  // Multi-stripe SpillStore opens at most stripe_count (default 8) unlinked
  // backing fds — still O(1) independent of the 10,000 logical segments.
  EXPECT_GE(stats.open_fds, 1);
  EXPECT_LE(stats.open_fds, static_cast<int>(store.StripeCount()));
  EXPECT_EQ(stats.open_fds, static_cast<int>(SpillStore::kDefaultStripeCount));
  EXPECT_EQ(stats.live_segments, static_cast<uint64_t>(kSegments));

  for (size_t i = 0; i < static_cast<size_t>(kSegments); i += 97) {
    uint64_t val = 0;
    ASSERT_EQ(store.Read(ids[i], 0, &val, sizeof(val)), Status::kSuccess);
    EXPECT_EQ(val, static_cast<uint64_t>(i) * 1000003ULL);
  }

  for (const SpillSegmentId id : ids) {
    store.DropSegment(id);
  }
  EXPECT_EQ(store.Stats().live_segments, 0U);
  EXPECT_EQ(store.Stats().current_active_bytes, 0U);
  EXPECT_EQ(store.Stats().physical_file_bytes, 0U);

  // Single-stripe configuration preserves the strict <= 1 open fd cap.
  SpillStore single_stripe(
      SpillStoreOptions{.temp_dir = dir.path, .stripe_count = 1});
  EXPECT_EQ(single_stripe.StripeCount(), 1U);
  for (int i = 0; i < 64; ++i) {
    auto id_or = single_stripe.AllocateSegment();
    ASSERT_TRUE(id_or.HasValue());
    const auto val = static_cast<uint64_t>(i);
    ASSERT_EQ(single_stripe.Append(id_or.Value(), &val, sizeof(val)),
              Status::kSuccess);
  }
  EXPECT_EQ(single_stripe.Stats().open_fds, 1);
}

TEST(SpillStoreTest, FreeBlockReuseBoundsPhysicalFileGrowth) {
  TempDirGuard dir("spill_store_reuse");

  // Single-stripe reuse: 6 segments -> drop 3 -> allocate 3 -> all 3 reused.
  {
    SpillStore store(
        SpillStoreOptions{.temp_dir = dir.path, .stripe_count = 1});
    std::vector<uint8_t> block(SpillStore::kBlockSize, 0xAB);
    std::vector<SpillSegmentId> batch1;
    batch1.reserve(6);
    for (int i = 0; i < 6; ++i) {
      auto id_or = store.AllocateSegment();
      ASSERT_EQ(id_or.GetStatus().GetCode(), StatusCode::kSuccess);
      batch1.push_back(id_or.Value());
      ASSERT_EQ(store.Append(id_or.Value(), block.data(), block.size()),
                Status::kSuccess);
    }
    const uint64_t file_bytes_after_batch1 = store.Stats().physical_file_bytes;
    EXPECT_EQ(file_bytes_after_batch1, 6ULL * SpillStore::kBlockSize);

    for (size_t i = 0; i < 3; ++i) {
      store.DropSegment(batch1[i]);
    }
    for (int i = 0; i < 3; ++i) {
      auto id_or = store.AllocateSegment();
      ASSERT_EQ(id_or.GetStatus().GetCode(), StatusCode::kSuccess);
      std::vector<uint8_t> data(SpillStore::kBlockSize,
                                static_cast<uint8_t>(i + 1));
      ASSERT_EQ(store.Append(id_or.Value(), data.data(), data.size()),
                Status::kSuccess);
      std::vector<uint8_t> read_back(SpillStore::kBlockSize, 0);
      ASSERT_EQ(
          store.Read(id_or.Value(), 0, read_back.data(), read_back.size()),
          Status::kSuccess);
      EXPECT_EQ(read_back, data);
    }
    const SpillStoreStats after_reuse = store.Stats();
    EXPECT_EQ(after_reuse.blocks_reused, 3U);
    EXPECT_EQ(after_reuse.physical_file_bytes, file_bytes_after_batch1);
  }

  // Multi-stripe reuse: keep 1 live segment per stripe so stripes recycle
  // dropped blocks via their free-extent pools without truncating.
  {
    SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
    const size_t stripes = store.StripeCount();
    std::vector<uint8_t> block(SpillStore::kBlockSize, 0xCD);
    std::vector<SpillSegmentId> batch1;
    batch1.reserve(stripes * 2);
    for (size_t i = 0; i < stripes * 2; ++i) {
      auto id_or = store.AllocateSegment();
      ASSERT_TRUE(id_or.HasValue());
      batch1.push_back(id_or.Value());
      ASSERT_EQ(store.Append(id_or.Value(), block.data(), block.size()),
                Status::kSuccess);
    }
    const uint64_t file_bytes_after_batch1 = store.Stats().physical_file_bytes;
    EXPECT_EQ(file_bytes_after_batch1,
              static_cast<uint64_t>(stripes * 2) * SpillStore::kBlockSize);

    for (size_t i = 0; i < stripes; ++i) {
      store.DropSegment(batch1[i]);
    }
    for (size_t i = 0; i < stripes; ++i) {
      auto id_or = store.AllocateSegment();
      ASSERT_TRUE(id_or.HasValue());
      std::vector<uint8_t> data(SpillStore::kBlockSize,
                                static_cast<uint8_t>(i + 10));
      ASSERT_EQ(store.Append(id_or.Value(), data.data(), data.size()),
                Status::kSuccess);
      std::vector<uint8_t> read_back(SpillStore::kBlockSize, 0);
      ASSERT_EQ(
          store.Read(id_or.Value(), 0, read_back.data(), read_back.size()),
          Status::kSuccess);
      EXPECT_EQ(read_back, data);
    }
    const SpillStoreStats after_reuse = store.Stats();
    EXPECT_EQ(after_reuse.blocks_reused, stripes);
    EXPECT_EQ(after_reuse.physical_file_bytes, file_bytes_after_batch1);
  }
}

TEST(SpillStoreTest, TempLimitEnforcesNoSpaceAndRecoversAfterDrop) {
  TempDirGuard dir("spill_store_limit");
  constexpr size_t kLimit = 4ULL * SpillStore::kBlockSize;  // 256 KiB
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path,
                                     .temp_limit_bytes = kLimit,
                                     .use_global_temp_limit = false});

  std::vector<uint8_t> two_blocks(2ULL * SpillStore::kBlockSize, 0x33);
  auto seg1_or = store.AllocateSegment();
  ASSERT_EQ(seg1_or.GetStatus().GetCode(), StatusCode::kSuccess);
  const SpillSegmentId seg1 = seg1_or.Value();
  auto seg2_or = store.AllocateSegment();
  ASSERT_EQ(seg2_or.GetStatus().GetCode(), StatusCode::kSuccess);
  const SpillSegmentId seg2 = seg2_or.Value();
  ASSERT_EQ(store.Append(seg1, two_blocks.data(), two_blocks.size()),
            Status::kSuccess);
  ASSERT_EQ(store.Append(seg2, two_blocks.data(), two_blocks.size()),
            Status::kSuccess);

  // Any further block allocation must fail cleanly with kNoSpace.
  auto seg3_or = store.AllocateSegment();
  ASSERT_EQ(seg3_or.GetStatus().GetCode(), StatusCode::kSuccess);
  const SpillSegmentId seg3 = seg3_or.Value();
  const Status over = store.Append(seg3, two_blocks.data(), 16);
  EXPECT_EQ(over.GetCode(), StatusCode::kNoSpace);
  EXPECT_EQ(store.Stats().current_active_bytes, kLimit);

  // Existing segments remain intact.
  std::vector<uint8_t> verify(two_blocks.size(), 0);
  ASSERT_EQ(store.Read(seg1, 0, verify.data(), verify.size()),
            Status::kSuccess);
  EXPECT_EQ(verify, two_blocks);

  // Dropping one segment frees space so `seg3` can succeed cleanly.
  store.DropSegment(seg2);
  ASSERT_EQ(store.Append(seg3, two_blocks.data(), two_blocks.size()),
            Status::kSuccess);
}

TEST(SpillStoreTest, WriterRejectsNullBufferWithNonzeroLength) {
  TempDirGuard dir("spill_store_null_buffer");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  SpillSegmentWriter writer(&store, /*buffer_bytes=*/4096);
  EXPECT_EQ(writer.Write(nullptr, 1), StatusCode::kInvalidArgument);
  EXPECT_EQ(writer.Write(nullptr, 4096), StatusCode::kInvalidArgument);
  EXPECT_EQ(store.Stats().live_segments, 0U);
  EXPECT_EQ(writer.BytesWritten(), 0U);

  ASSERT_EQ(writer.Write(nullptr, 0), Status::kSuccess);
  const uint8_t value = 42;
  ASSERT_EQ(writer.Write(&value, 1), Status::kSuccess);
  auto id = writer.Finish();
  ASSERT_TRUE(id.HasValue());
  SpillSegmentReader reader(&store, id.Value());
  uint8_t actual = 0;
  ASSERT_EQ(reader.ReadExact(&actual, 1), Status::kSuccess);
  EXPECT_EQ(actual, value);
}

TEST(SpillStoreTest, TelemetryCountsBufferFlushAndRefillOnlyOnce) {
  TempDirGuard dir("spill_store_telemetry");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  SpillSegmentWriter writer(&store, 16);
  const std::array<uint8_t, 6> payload{1, 2, 3, 4, 5, 6};
  std::array<uint8_t, 6> out{};
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics);

  ASSERT_EQ(writer.Write(payload.data(), payload.size()), Status::kSuccess);
  EXPECT_EQ(metrics.Snapshot().spill_ops, 0U);
  auto id = writer.Finish();
  ASSERT_TRUE(id.HasValue());
  SpillSegmentReader reader(&store, id.Value(), 4);
  ASSERT_EQ(reader.ReadExact(out.data(), 1), Status::kSuccess);
  const auto first = metrics.Snapshot();
  ASSERT_EQ(reader.ReadExact(out.data() + 1, 3), Status::kSuccess);
  const auto hit = metrics.Snapshot();
  ASSERT_EQ(reader.ReadExact(out.data() + 4, 2), Status::kSuccess);
  ASSERT_EQ(store.Read(id.Value(), 0, nullptr, 0), Status::kSuccess);
  ASSERT_EQ(store.Append(id.Value(), nullptr, 0), Status::kSuccess);

  EXPECT_EQ(out, payload);
  EXPECT_EQ(first.spill_read_bytes, 4U);
  EXPECT_EQ(first.spill_read_ops, 1U);
  EXPECT_EQ(hit.spill_read_bytes, first.spill_read_bytes);
  EXPECT_EQ(hit.spill_read_ops, first.spill_read_ops);
  EXPECT_EQ(hit.spill_read_ns, first.spill_read_ns);
  const auto total = metrics.Snapshot();
  EXPECT_EQ(total.spill_ops, 1U);
  EXPECT_EQ(total.spill_bytes, payload.size());
  EXPECT_EQ(total.spill_write_ns, first.spill_write_ns);
  EXPECT_EQ(total.spill_read_bytes, payload.size());
  EXPECT_EQ(total.spill_read_ops, 2U);
}

TEST(SpillStoreTest, InjectedIoFailureRollsBackWithoutLeakingBlocks) {
  TempDirGuard dir("spill_store_fault");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  ProcessMemoryBudget& mem = ProcessMemoryBudget::Global();
  struct Cleanup {
    explicit Cleanup(ProcessMemoryBudget* budget) : m(budget) {}
    Cleanup(const Cleanup&) = delete;
    Cleanup& operator=(const Cleanup&) = delete;
    Cleanup(Cleanup&&) = delete;
    Cleanup& operator=(Cleanup&&) = delete;
    ~Cleanup() { m->SetTestSpillIoFailCountdown(0); }
    ProcessMemoryBudget* m;
  } cleanup{&mem};

  {
    SpillSegmentWriter writer(&store, /*buffer_bytes=*/16384);
    ASSERT_EQ(writer.EnsureOpen(), Status::kSuccess);
    mem.SetTestSpillIoFailCountdown(1);
    std::vector<uint8_t> big(200000, 0x11);
    const Status st = writer.Write(big.data(), big.size());
    EXPECT_EQ(st.GetCode(), StatusCode::kIOError);
    // Destroy `writer` before Finish() -> auto-drops segment, leaking 0 blocks.
  }

  const SpillStoreStats after_abort = store.Stats();
  EXPECT_EQ(after_abort.live_segments, 0U);
  EXPECT_EQ(after_abort.current_active_bytes, 0U);
  EXPECT_EQ(after_abort.peak_physical_file_bytes, 0U);

  // Mid-multi-run failure (2nd coalesced Pwrite fails): verify full rollback
  // and uncommitted physical extent tracking on a single-stripe store so the
  // sentinel segment keeps the stripe non-empty until explicitly dropped.
  {
    SpillStore single_store(
        SpillStoreOptions{.temp_dir = dir.path, .stripe_count = 1});
    auto live = single_store.AllocateSegment();
    ASSERT_TRUE(live.HasValue());
    const uint8_t sentinel = 7;
    ASSERT_EQ(single_store.Append(live.Value(), &sentinel, 1),
              Status::kSuccess);
    EXPECT_EQ(single_store.Stats().physical_file_bytes, 1U);
    {
      SpillSegmentWriter writer(&single_store, /*buffer_bytes=*/0);
      ASSERT_EQ(writer.EnsureOpen(), Status::kSuccess);
      // Exceed one coalesced 1 MiB run so the Append emits 2 physical Pwrites.
      mem.SetTestSpillIoFailCountdown(2);
      std::vector<uint8_t> multi_run(SpillStore::kMaxCoalesceBytes + 4096,
                                     0x22);
      OocQueryMetrics metrics;
      OocQueryScope scope(&metrics);
      const Status st = writer.Write(multi_run.data(), multi_run.size());
      EXPECT_EQ(st.GetCode(), StatusCode::kIOError);
      const auto failed = metrics.Snapshot();
      EXPECT_EQ(failed.spill_ops, 0U);
      EXPECT_EQ(failed.spill_bytes, 0U);
      EXPECT_EQ(failed.spill_write_ns, 0U);
      const uint64_t expected_extent =
          (1ULL + SpillStore::kMaxCoalesceBlocks) * SpillStore::kBlockSize;
      EXPECT_EQ(single_store.Stats().physical_file_bytes, expected_extent);
      EXPECT_EQ(single_store.Stats().peak_physical_file_bytes, expected_extent);
    }
    single_store.DropSegment(live.Value());
    EXPECT_EQ(single_store.Stats().live_segments, 0U);
    EXPECT_EQ(single_store.Stats().current_active_bytes, 0U);
    EXPECT_EQ(single_store.Stats().physical_file_bytes, 0U);
  }

  // Subsequent clean write succeeds normally.
  SpillSegmentWriter writer(&store, /*buffer_bytes=*/4096);
  std::vector<uint8_t> ok_data(150000, 0);
  std::iota(ok_data.begin(), ok_data.end(), uint8_t{1});
  ASSERT_EQ(writer.Write(ok_data.data(), ok_data.size()), Status::kSuccess);
  auto id_or = writer.Finish();
  ASSERT_EQ(id_or.GetStatus().GetCode(), StatusCode::kSuccess);

  SpillSegmentReader reader(&store, id_or.Value(), /*buffer_bytes=*/8192);
  std::vector<uint8_t> out(ok_data.size(), 0);
  ASSERT_EQ(reader.ReadExact(out.data(), out.size()), Status::kSuccess);
  EXPECT_TRUE(reader.Eof());
  EXPECT_EQ(out, ok_data);
}

TEST(SpillStoreTest, ConcurrentSegmentWritesAndReads) {
  TempDirGuard dir("spill_store_threads");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  constexpr int kThreads = 4;
  constexpr size_t kPayloadBytes = 180000;
  std::vector<SpillSegmentId> segs(kThreads, kInvalidSpillSegmentId);

  std::vector<std::thread> writers;
  writers.reserve(kThreads);
  for (size_t t = 0; t < static_cast<size_t>(kThreads); ++t) {
    writers.emplace_back([&, t]() {
      SpillSegmentWriter w(&store, 8192);
      std::vector<uint8_t> buf(kPayloadBytes);
      for (size_t i = 0; i < buf.size(); ++i) {
        buf[i] = static_cast<uint8_t>((i + t * 13) & 0xff);
      }
      ASSERT_EQ(w.Write(buf.data(), buf.size()), Status::kSuccess);
      auto res = w.Finish();
      ASSERT_EQ(res.GetStatus().GetCode(), StatusCode::kSuccess);
      segs[t] = res.Value();
    });
  }
  for (auto& th : writers) {
    th.join();
  }

  std::vector<std::thread> readers;
  readers.reserve(kThreads);
  for (size_t t = 0; t < static_cast<size_t>(kThreads); ++t) {
    readers.emplace_back([&, t]() {
      SpillSegmentReader r(&store, segs[t], 8192);
      std::vector<uint8_t> out(kPayloadBytes, 0);
      ASSERT_EQ(r.ReadExact(out.data(), out.size()), Status::kSuccess);
      EXPECT_TRUE(r.Eof());
      for (size_t i = 0; i < out.size(); ++i) {
        ASSERT_EQ(out[i], static_cast<uint8_t>((i + t * 13) & 0xff));
      }
    });
  }
  for (auto& th : readers) {
    th.join();
  }

  store.Clear();
  EXPECT_EQ(store.Stats().live_segments, 0U);
  EXPECT_EQ(store.Stats().current_active_bytes, 0U);
}

TEST(SpillStoreTest, ConcurrentDropAndClearDeferWhileAppendInFlight) {
  TempDirGuard dir("spill_store_concurrent_drop");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  constexpr size_t kLargeAppend = size_t{4} << 20;  // 4 MiB = 64 blocks
  std::vector<uint8_t> payload(kLargeAppend, 0x5A);

  for (int iter = 0; iter < 8; ++iter) {
    const bool use_clear = (iter % 2) == 1;
    auto seg_or = store.AllocateSegment();
    ASSERT_EQ(seg_or.GetStatus().GetCode(), StatusCode::kSuccess);
    const SpillSegmentId seg = seg_or.Value();
    // Pre-populate 1 block so a concurrent DropSegment would overlap with
    // existing segment blocks if not deferred.
    std::vector<uint8_t> head(SpillStore::kBlockSize, 0x11);
    ASSERT_EQ(store.Append(seg, head.data(), head.size()), Status::kSuccess);

    Status append_status = Status::kSuccess;
    std::thread writer([&]() {
      append_status = store.Append(seg, payload.data(), payload.size());
    });

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    // Wait for the writer to reach the contending state, not for it to finish:
    // waiting on a completion flag instead would let a fast writer make the
    // test pass vacuously before Drop/Clear ever overlaps with the append.
    while (store.Stats().current_active_bytes <= SpillStore::kBlockSize &&
           std::chrono::steady_clock::now() < deadline) {
      std::this_thread::yield();
    }
    // If the writer never reached the contending state, the Clear/Drop below
    // cannot exercise the race and the test would pass vacuously.
    EXPECT_LT(std::chrono::steady_clock::now(), deadline)
        << "writer did not reach the contending state in time";
    if (use_clear) {
      store.Clear();
    } else {
      store.DropSegment(seg);
    }
    writer.join();

    // Either writer completed before Drop/Clear took the lock (kSuccess) or
    // saw pending_drop afterward (kNotExists). In both cases no blocks may
    // leak or corrupt store state.
    EXPECT_TRUE(append_status == Status::kSuccess ||
                append_status.GetCode() == StatusCode::kNotExists);
    const SpillStoreStats st = store.Stats();
    EXPECT_EQ(st.live_segments, 0U);
    EXPECT_EQ(st.current_active_bytes, 0U);
    EXPECT_EQ(store.SegmentSize(seg).GetStatus().GetCode(),
              StatusCode::kNotExists);

    // Subsequent writes and reads must still work cleanly after deferred
    // cleanup.
    SpillSegmentWriter check_writer(&store, SpillStore::kBlockSize);
    const std::string check_msg = "after_concurrent_drop";
    ASSERT_EQ(check_writer.Write(check_msg), Status::kSuccess);
    auto check_seg_or = check_writer.Finish();
    ASSERT_EQ(check_seg_or.GetStatus().GetCode(), StatusCode::kSuccess);
    SpillSegmentReader check_reader(&store, check_seg_or.Value(),
                                    SpillStore::kBlockSize);
    std::string out(check_msg.size(), '\0');
    ASSERT_EQ(check_reader.ReadExact(out.data(), out.size()), Status::kSuccess);
    EXPECT_EQ(out, check_msg);
    store.DropSegment(check_seg_or.Value());
    EXPECT_EQ(store.Stats().current_active_bytes, 0U);
  }
}

// #1094: a sequential read must never re-advise an already-completed block.
// The old body re-advised ALL completed blocks at every 64 KiB boundary,
// turning a B-block segment read into B(B+1)/2 AdviseDontNeed syscalls
// (≈134M for a 1 GiB spill); each block is now advised exactly once.
TEST(SpillStoreTest, SequentialReadAdvisesEachBlockExactlyOnce) {
  if (!platform::kSupportsAdviseDontNeed) {
    GTEST_SKIP() << "AdviseDontNeed unsupported on this platform";
  }
  TempDirGuard dir("spill_store_advise_once");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  constexpr size_t kBlocks = 8;
  std::vector<uint8_t> data(kBlocks * SpillStore::kBlockSize);
  for (size_t i = 0; i < data.size(); ++i) {
    data[i] = static_cast<uint8_t>((i * 31 + 7) & 0xff);
  }
  auto seg_or = store.AllocateSegment();
  ASSERT_EQ(seg_or.GetStatus().GetCode(), StatusCode::kSuccess);
  ASSERT_EQ(store.Append(seg_or.Value(), data.data(), data.size()),
            Status::kSuccess);

  const uint64_t baseline = store.AdviseDontNeedCalls();
  SpillSegmentReader reader(&store, seg_or.Value(), 16384);
  std::vector<uint8_t> out(data.size());
  for (size_t off = 0; off < data.size(); off += 4096) {
    const size_t len = std::min<size_t>(4096, data.size() - off);
    ASSERT_EQ(reader.ReadExact(out.data() + off, len), Status::kSuccess);
  }
  EXPECT_EQ(out, data);
  // Exactly one advisory per newly completed block, despite 8 separate
  // boundary crossings during the 128 small reads.  The last block stays
  // cached because the reader stops before a refill could start at EOF
  // (unchanged from the pre-fix boundary semantics: Refill computes the
  // boundary from the read START offset, so 7 of 8 blocks complete).
  EXPECT_EQ(store.AdviseDontNeedCalls() - baseline, kBlocks - 1);

  // Re-scan (the Band/Cross right-store pattern): nothing re-advises, and
  // the data still reads back intact.
  ASSERT_EQ(reader.Seek(0), Status::kSuccess);
  for (size_t off = 0; off < data.size(); off += 4096) {
    const size_t len = std::min<size_t>(4096, data.size() - off);
    ASSERT_EQ(reader.ReadExact(out.data() + off, len), Status::kSuccess);
  }
  EXPECT_EQ(out, data);
  EXPECT_EQ(store.AdviseDontNeedCalls(), baseline + kBlocks - 1);
}

// T37: the injected spill-I/O failure is consumed only at an actual Pwrite
// attempt.  A rejected Append (unknown / dropped segment, space limit)
// issues no I/O, so it must neither swallow the scheduled injection nor
// inflate the OOC fuzz sweep's fired-count for an unobservable injection.
TEST(SpillStoreTest, RejectedAppendDoesNotConsumeInjectionCountdown) {
  TempDirGuard dir("spill_store_reject_no_consume");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  ProcessMemoryBudget& mem = ProcessMemoryBudget::Global();
  struct Cleanup {  // NOLINT(cppcoreguidelines-special-member-functions)
    ProcessMemoryBudget* m;
    ~Cleanup() { m->SetTestSpillIoFailCountdown(0); }
  } cleanup{&mem};

  SpillSegmentId dropped = 0;
  {
    auto seg_or = store.AllocateSegment();
    ASSERT_EQ(seg_or.GetStatus().GetCode(), StatusCode::kSuccess);
    dropped = seg_or.Value();
  }
  store.DropSegment(dropped);

  mem.SetTestSpillIoFailCountdown(1);
  std::vector<uint8_t> data(4096, 0x33);
  const Status rejected = store.Append(dropped, data.data(), data.size());
  EXPECT_EQ(rejected.GetCode(), StatusCode::kNotExists);

  // The scheduled injection survived the rejected Append: the next real
  // write attempt is the one that fails.
  SpillSegmentWriter writer(&store, /*buffer_bytes=*/0);
  ASSERT_EQ(writer.EnsureOpen(), Status::kSuccess);
  EXPECT_EQ(writer.Write(data.data(), data.size()).GetCode(),
            StatusCode::kIOError);
  mem.SetTestSpillIoFailCountdown(0);
}

// T2978 + EXEC-03: write-path advisories are counted when issued, skipped when
// ProcessMemoryBudget is not under pressure, and coalesced to
// kWriteAdviseWindowBlocks (4 MiB) per segment under pressure.
TEST(SpillStoreTest, WritePathAdvisoriesAreCounted) {
  if (!platform::kSupportsAdviseDontNeed) {
    GTEST_SKIP() << "AdviseDontNeed unsupported on this platform";
  }
  TempDirGuard dir("spill_store_advise_write");
  ProcessMemoryBudget& mem = ProcessMemoryBudget::Global();
  mem.ResetForTest(/*limit_bytes=*/size_t{10} << 20, 0, 0,
                   /*check_rss_pressure=*/false);
  const ScopeExit restore_budget([&] { mem.ResetForTest(0); });
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  ASSERT_EQ(store.AdviseDontNeedCalls(), 0U);
  const std::vector<uint8_t> one_window(SpillStore::kWriteAdviseWindowBytes,
                                        0x5a);
  auto idle_seg = store.AllocateSegment();
  ASSERT_TRUE(idle_seg.HasValue());

  ASSERT_FALSE(mem.UnderMemoryPressure());
  ASSERT_EQ(
      store.Append(idle_seg.Value(), one_window.data(), one_window.size()),
      Status::kSuccess);

  EXPECT_EQ(store.AdviseDontNeedCalls(), 0U);

  const size_t soft = mem.SoftLimit();
  ASSERT_TRUE(mem.TryReserve(MemoryPoolKind::kQuery, soft, true));
  const ScopeExit release_mem(
      [&] { mem.Release(MemoryPoolKind::kQuery, soft); });
  ASSERT_TRUE(mem.UnderMemoryPressure());
  auto seg_or = store.AllocateSegment();
  ASSERT_TRUE(seg_or.HasValue());
  constexpr size_t kSmallBlocks = 3;
  const std::vector<uint8_t> small_data(kSmallBlocks * SpillStore::kBlockSize,
                                        0x5b);
  const std::vector<uint8_t> rest_data(
      (SpillStore::kWriteAdviseWindowBlocks - kSmallBlocks) *
          SpillStore::kBlockSize,
      0x5c);
  const std::vector<uint8_t> extra_block(SpillStore::kBlockSize, 0x5d);

  ASSERT_EQ(store.Append(seg_or.Value(), small_data.data(), small_data.size()),
            Status::kSuccess);
  EXPECT_EQ(store.AdviseDontNeedCalls(), 0U);
  ASSERT_EQ(store.Append(seg_or.Value(), rest_data.data(), rest_data.size()),
            Status::kSuccess);
  EXPECT_EQ(store.AdviseDontNeedCalls(), SpillStore::kWriteAdviseWindowBlocks);
  ASSERT_EQ(
      store.Append(seg_or.Value(), extra_block.data(), extra_block.size()),
      Status::kSuccess);

  EXPECT_EQ(store.AdviseDontNeedCalls(), SpillStore::kWriteAdviseWindowBlocks);
}

// T2066: an explicitly supplied (empty) temp_dir means the current working
// directory; only an option the caller never set falls through to
// TINYLAMB_TEMP_DIR.  The env var is pointed at a missing directory so the
// two paths are distinguishable: honored cwd succeeds, fallback fails.
TEST(SpillStoreTest, ExplicitlyEmptyTempDirBeatsEnvironmentFallback) {
  const char* saved = ::tinylamb::platform::GetEnv("TINYLAMB_TEMP_DIR");
  const std::string saved_copy = saved != nullptr ? saved : "";
  struct EnvRestore {  // NOLINT(cppcoreguidelines-special-member-functions)
    bool had;
    std::string value;
    ~EnvRestore() {
      if (had) {
        EXPECT_EQ(platform::SetEnv("TINYLAMB_TEMP_DIR", value.c_str(), 1), 0);
      } else {
        EXPECT_EQ(platform::UnsetEnv("TINYLAMB_TEMP_DIR"), 0);
      }
    }
  } restore{
      .had = saved != nullptr,
      .value = saved_copy};  // NOLINT(modernize-use-designated-initializers)
  ASSERT_EQ(platform::SetEnv("TINYLAMB_TEMP_DIR", "/nonexistent_t2066_dir", 1),
            0);

  std::vector<uint8_t> data(4096, 0x77);
  {
    SpillStoreOptions opts;
    opts.temp_dir_set = true;  // explicit "" from the caller
    SpillStore store(std::move(opts));
    SpillSegmentWriter writer(&store, /*buffer_bytes=*/0);
    ASSERT_EQ(writer.EnsureOpen(), Status::kSuccess);
    ASSERT_EQ(writer.Write(data.data(), data.size()), Status::kSuccess);
    auto id_or = writer.Finish();
    ASSERT_EQ(id_or.GetStatus().GetCode(), StatusCode::kSuccess);
    SpillSegmentReader reader(&store, id_or.Value(), 8192);
    std::vector<uint8_t> out(data.size(), 0);
    ASSERT_EQ(reader.ReadExact(out.data(), out.size()), Status::kSuccess);
    EXPECT_EQ(out, data);
  }
  {
    SpillStore store(SpillStoreOptions{});  // unset -> env fallback
    SpillSegmentWriter writer(&store, /*buffer_bytes=*/0);
    ASSERT_EQ(writer.EnsureOpen(), Status::kSuccess);
    EXPECT_NE(writer.Write(data.data(), data.size()), Status::kSuccess);
  }
}

TEST(SpillStoreTest, ExpiredStoreGuardsWriterReaderAndAbortDropSafely) {
  TempDirGuard dir("spill_store_expired_guard");
  std::unique_ptr<SpillSegmentWriter> dangling_writer;
  std::unique_ptr<SpillSegmentReader> dangling_reader;
  std::unique_ptr<SpillSegmentReader> unbuffered_dangling_reader;
  SpillSegmentId finished_seg = kInvalidSpillSegmentId;

  {
    SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
    dangling_writer = std::make_unique<SpillSegmentWriter>(&store, 64);
    ASSERT_EQ(dangling_writer->Write("part1", 5), Status::kSuccess);

    SpillSegmentWriter w2(&store, 64);
    ASSERT_EQ(w2.Write("hello world", 11), Status::kSuccess);
    auto seg_or = w2.Finish();
    ASSERT_EQ(seg_or.GetStatus(), Status::kSuccess);
    finished_seg = seg_or.Value();

    dangling_reader =
        std::make_unique<SpillSegmentReader>(&store, finished_seg, 64);
    char first_byte = 0;
    ASSERT_EQ(dangling_reader->ReadExact(&first_byte, 1), Status::kSuccess);
    EXPECT_EQ(first_byte, 'h');

    unbuffered_dangling_reader =
        std::make_unique<SpillSegmentReader>(&store, finished_seg, 4);
    ASSERT_EQ(unbuffered_dangling_reader->Open(), Status::kSuccess);
  }

  EXPECT_EQ(dangling_writer->Write("more", 4).GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(dangling_writer->Flush().GetCode(), StatusCode::kInvalidArgument);
  std::array<char, 8> buf{};
  EXPECT_EQ(dangling_reader->Seek(6), Status::kSuccess);
  EXPECT_EQ(dangling_reader->Seek(20).GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(dangling_reader->ReadExact(buf.data(), 5), Status::kSuccess);
  EXPECT_EQ(std::string(buf.data(), 5), "world");
  EXPECT_EQ(unbuffered_dangling_reader->ReadExact(buf.data(), 6).GetCode(),
            StatusCode::kInvalidArgument);

  SpillSegmentReader unopened_expired(nullptr, finished_seg, 0);
  EXPECT_EQ(unopened_expired.Open().GetCode(), StatusCode::kInvalidArgument);

  dangling_writer.reset();
}

TEST(SpillStoreTest, WriterReaderEdgeCasesAndSeekReadUpTo) {
  TempDirGuard dir("spill_store_rw_edges");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path,
                                     .temp_limit_bytes = size_t{1} << 20});

  EXPECT_EQ(store.EffectiveTempLimitBytes(), size_t{1} << 20);
  SpillSegmentWriter w1(&store, 16);
  EXPECT_EQ(w1.Write("abcd", 4), Status::kSuccess);
  SpillSegmentWriter w2(std::move(w1));
  EXPECT_EQ(w2.Write("efghijklmnop", 12), Status::kSuccess);
  SpillSegmentWriter w3(&store, 16);
  w3 = std::move(w2);
  // NOLINTNEXTLINE(bugprone-use-after-move,clang-analyzer-cplusplus.Move)
  auto empty_or = w1.Finish(/*keep_empty=*/false);
  ASSERT_TRUE(empty_or.HasValue());
  EXPECT_EQ(empty_or.Value(), kInvalidSpillSegmentId);
  auto id_or = w3.Finish();
  ASSERT_TRUE(id_or.HasValue());

  SpillSegmentReader r(&store, id_or.Value(), 8);
  ASSERT_EQ(r.Open(), Status::kSuccess);
  EXPECT_EQ(r.TotalSize(), 16U);
  EXPECT_FALSE(r.Eof());
  EXPECT_EQ(r.Remaining(), 16U);
  std::array<char, 16> out{};
  auto up_to = r.ReadUpTo(out.data(), 6);
  ASSERT_TRUE(up_to.HasValue());
  EXPECT_EQ(up_to.Value(), 6U);
  EXPECT_EQ(std::string(out.data(), 6), "abcdef");
  ASSERT_EQ(r.Seek(2), Status::kSuccess);
  ASSERT_EQ(r.ReadExact(out.data(), 4), Status::kSuccess);
  EXPECT_EQ(std::string(out.data(), 4), "cdef");
  ASSERT_EQ(r.Seek(10), Status::kSuccess);
  EXPECT_EQ(r.ReadExact(out.data(), 8).GetCode(), StatusCode::kInvalidArgument);
  up_to = r.ReadUpTo(out.data(), 20);
  ASSERT_TRUE(up_to.HasValue());
  EXPECT_EQ(up_to.Value(), 6U);
  EXPECT_TRUE(r.Eof());
  EXPECT_EQ(store.Read(99999, 0, out.data(), 4).GetCode(),
            StatusCode::kNotExists);

  store.Clear();
  EXPECT_EQ(store.Stats().live_segments, 0U);
}

TEST(SpillStoreTest, MultiBlockReleaseSegmentPageCacheUsesStackAndHeapPaths) {
  TempDirGuard dir("spill_store_page_cache");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});

  constexpr size_t kLargeBytes = (66 * SpillStore::kBlockSize) + 128;
  std::string payload(kLargeBytes, '\0');
  for (size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<char>((i * 131U) & 0xffU);
  }
  SpillSegmentWriter writer(&store, /*buffer_bytes=*/4096);
  ASSERT_EQ(writer.Write(payload.data(), 100), Status::kSuccess);
  ASSERT_EQ(writer.Write(payload.data() + 100, payload.size() - 100),
            Status::kSuccess);
  auto id_or = writer.Finish(/*keep_empty=*/true);
  ASSERT_TRUE(id_or.HasValue());
  const SpillSegmentId seg_id = id_or.Value();

  auto seg_size = store.SegmentSize(seg_id);
  ASSERT_TRUE(seg_size.HasValue());
  EXPECT_EQ(seg_size.Value(), kLargeBytes);
  EXPECT_EQ(store.SegmentSize(kInvalidSpillSegmentId).GetStatus().GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(store.SegmentSize(999999).GetStatus().GetCode(),
            StatusCode::kNotExists);

  store.ReleaseSegmentPageCache(kInvalidSpillSegmentId,
                                2 * SpillStore::kBlockSize);
  store.ReleaseSegmentPageCache(seg_id, 2 * SpillStore::kBlockSize);
  store.ReleaseSegmentPageCache(seg_id, 66 * SpillStore::kBlockSize);

  SpillSegmentReader reader(&store, seg_id, 4096);
  std::string actual(kLargeBytes, '\0');
  ASSERT_EQ(reader.ReadExact(actual.data(), 50), Status::kSuccess);
  ASSERT_EQ(reader.ReadExact(actual.data() + 50, actual.size() - 50),
            Status::kSuccess);
  EXPECT_EQ(actual, payload);

  SpillSegmentWriter empty_writer(&store, /*buffer_bytes=*/0);
  auto empty_kept = empty_writer.Finish(/*keep_empty=*/true);
  ASSERT_TRUE(empty_kept.HasValue());
  EXPECT_NE(empty_kept.Value(), kInvalidSpillSegmentId);
  auto empty_kept_size = store.SegmentSize(empty_kept.Value());
  ASSERT_TRUE(empty_kept_size.HasValue());
  EXPECT_EQ(empty_kept_size.Value(), 0U);
}

TEST(SpillStoreTest, RejectsInvalidArgumentsAndRecoversBlocksOnDrop) {
  TempDirGuard dir("spill_store_errors");
  SpillStore store(SpillStoreOptions{
      .temp_dir = dir.path,
      .temp_limit_bytes = 2 * SpillStore::kBlockSize,
      .use_global_temp_limit = false,
  });

  const char dummy = 'x';
  std::array<char, 16> out{};

  EXPECT_EQ(store.Append(kInvalidSpillSegmentId, &dummy, 1).GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(store.Append(999999, nullptr, 0).GetCode(), StatusCode::kNotExists);
  EXPECT_EQ(store.Append(999999, &dummy, 1).GetCode(), StatusCode::kNotExists);

  auto seg1_or = store.AllocateSegment();
  ASSERT_TRUE(seg1_or.HasValue());
  const SpillSegmentId seg1 = seg1_or.Value();
  EXPECT_EQ(store.Append(seg1, nullptr, 0), Status::kSuccess);
  EXPECT_EQ(store.Append(seg1, nullptr, 1).GetCode(),
            StatusCode::kInvalidArgument);

  EXPECT_EQ(store.Read(kInvalidSpillSegmentId, 0, out.data(), 1).GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(store.Read(seg1, 0, nullptr, 0), Status::kSuccess);
  EXPECT_EQ(store.Read(seg1, 0, nullptr, 1).GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(store.Read(seg1, 10, out.data(), 1).GetCode(),
            StatusCode::kInvalidArgument);

  std::string one_block(SpillStore::kBlockSize, 'a');
  ASSERT_EQ(store.Append(seg1, one_block.data(), one_block.size()),
            Status::kSuccess);

  auto seg2_or = store.AllocateSegment();
  ASSERT_TRUE(seg2_or.HasValue());
  const SpillSegmentId seg2 = seg2_or.Value();
  std::string two_blocks(2 * SpillStore::kBlockSize, 'b');
  EXPECT_EQ(store.Append(seg2, two_blocks.data(), two_blocks.size()).GetCode(),
            StatusCode::kNoSpace);

  store.DropSegment(kInvalidSpillSegmentId);
  store.DropSegment(seg1);
  store.DropSegment(seg1);
  EXPECT_EQ(store.Append(seg1, nullptr, 0).GetCode(), StatusCode::kNotExists);

  ASSERT_EQ(store.Append(seg2, two_blocks.data(), two_blocks.size()),
            Status::kSuccess);
  EXPECT_EQ(store.Stats().live_segments, 1U);
  store.DropSegment(seg2);
}

TEST(SpillStoreTest, PositiveSubBlockTempLimitRoundsUpToWholeBlocks) {
  TempDirGuard dir("spill_store_subblock_limit");
  SpillStore small_store(
      SpillStoreOptions{.temp_dir = dir.path,
                        .temp_limit_bytes = SpillStore::kBlockSize - 1,
                        .use_global_temp_limit = false});

  auto seg_or = small_store.AllocateSegment();
  ASSERT_TRUE(seg_or.HasValue());
  const char byte = 'x';
  EXPECT_EQ(small_store.Append(seg_or.Value(), &byte, 1), Status::kSuccess);

  std::vector<uint8_t> full_block(SpillStore::kBlockSize, 0x42);
  EXPECT_EQ(
      small_store.Append(seg_or.Value(), full_block.data(), full_block.size())
          .GetCode(),
      StatusCode::kNoSpace);

  SpillStore unaligned_store(SpillStoreOptions{.temp_dir = dir.path,
                                               .temp_limit_bytes = 100000,
                                               .use_global_temp_limit = false});
  auto seg2_or = unaligned_store.AllocateSegment();
  ASSERT_TRUE(seg2_or.HasValue());
  std::vector<uint8_t> payload(100000, 0x55);
  EXPECT_EQ(
      unaligned_store.Append(seg2_or.Value(), payload.data(), payload.size()),
      Status::kSuccess);
}

TEST(SpillStoreTest, RefillFailureInvalidatesBufferBeforeSubsequentSeek) {
  TempDirGuard dir("spill_store_refill_fail_seek");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  auto seg_or = store.AllocateSegment();
  ASSERT_TRUE(seg_or.HasValue());
  const SpillSegmentId seg = seg_or.Value();
  std::vector<uint8_t> payload(9000);
  for (size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<uint8_t>((i * 31 + 7) & 0xffU);
  }
  ASSERT_EQ(store.Append(seg, payload.data(), payload.size()),
            Status::kSuccess);
  SpillSegmentReader reader(&store, seg, /*buffer_bytes=*/8192);
  std::vector<uint8_t> head(8192);
  ASSERT_EQ(reader.ReadExact(head.data(), head.size()), Status::kSuccess);

  auto& budget = ProcessMemoryBudget::Global();
  budget.SetTestSpillIoFailCountdown(1);
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics);
  std::vector<uint8_t> tail(808);
  const Status refill_st = reader.ReadExact(tail.data(), tail.size());
  budget.SetTestSpillIoFailCountdown(0);
  ASSERT_EQ(refill_st.GetCode(), StatusCode::kIOError);
  const auto failed = metrics.Snapshot();
  EXPECT_EQ(failed.spill_read_ops, 0U);
  EXPECT_EQ(failed.spill_read_bytes, 0U);
  EXPECT_EQ(failed.spill_read_ns, 0U);
  ASSERT_EQ(reader.Seek(8000), Status::kSuccess);
  std::vector<uint8_t> after_seek(1000);
  const Status read_st = reader.ReadExact(after_seek.data(), after_seek.size());

  ASSERT_EQ(read_st, Status::kSuccess);
  EXPECT_EQ(after_seek,
            std::vector<uint8_t>(payload.begin() + 8000, payload.end()));
  store.DropSegment(seg);
}

TEST(SpillStoreTest, ReaderRejectsNullDestinationOnBufferedPath) {
  TempDirGuard dir("spill_store_null_dst");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  auto seg_or = store.AllocateSegment();
  ASSERT_TRUE(seg_or.HasValue());
  const SpillSegmentId seg = seg_or.Value();
  const std::string payload = "hello world 123456";
  ASSERT_EQ(store.Append(seg, payload.data(), payload.size()),
            Status::kSuccess);

  SpillSegmentReader reader(&store, seg, /*buffer_bytes=*/64);
  char first = 0;
  ASSERT_EQ(reader.ReadExact(&first, 1), Status::kSuccess);
  EXPECT_EQ(first, 'h');

  EXPECT_EQ(reader.ReadExact(nullptr, 0), Status::kSuccess);
  EXPECT_EQ(reader.ReadExact(nullptr, 4).GetCode(),
            StatusCode::kInvalidArgument);
  auto zero_up_to = reader.ReadUpTo(nullptr, 0);
  ASSERT_TRUE(zero_up_to.HasValue());
  EXPECT_EQ(zero_up_to.Value(), 0U);
  EXPECT_EQ(reader.ReadUpTo(nullptr, 4).GetStatus().GetCode(),
            StatusCode::kInvalidArgument);
  store.DropSegment(seg);
}

TEST(SpillStoreTest, ReserveGeometricGrowsLogarithmicallyAndChecksOverflow) {
  std::vector<uint32_t> values;
  size_t reallocs = 0;
  size_t prev_cap = values.capacity();
  constexpr size_t kItems = 10000;

  for (size_t i = 0; i < kItems; ++i) {
    ReserveGeometric(values, 1);
    if (values.capacity() != prev_cap) {
      ++reallocs;
      prev_cap = values.capacity();
    }
    values.push_back(static_cast<uint32_t>(i));
  }

  EXPECT_EQ(values.size(), kItems);
  EXPECT_LE(reallocs, 20U);
  EXPECT_THROW(ReserveGeometric(values, std::numeric_limits<size_t>::max()),
               std::length_error);
  EXPECT_THROW(ReserveGeometric(values, values.max_size() - values.size() + 1),
               std::length_error);
}

TEST(SpillStoreTest, RepeatedSingleBlockAppendsReadBackExact) {
  TempDirGuard dir("spill_store_geom");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  auto seg_or = store.AllocateSegment();
  ASSERT_TRUE(seg_or.HasValue());
  const SpillSegmentId seg = seg_or.Value();
  constexpr size_t kBlocks = 128;
  std::vector<uint8_t> block(SpillStore::kBlockSize, 0);

  for (size_t i = 0; i < kBlocks; ++i) {
    block[0] = static_cast<uint8_t>(i & 0xFFU);
    block[SpillStore::kBlockSize - 1] = static_cast<uint8_t>((i * 7U) & 0xFFU);
    ASSERT_EQ(store.Append(seg, block.data(), block.size()), Status::kSuccess);
  }

  const auto seg_size = store.SegmentSize(seg);
  ASSERT_TRUE(seg_size.HasValue());
  EXPECT_EQ(seg_size.Value(), kBlocks * SpillStore::kBlockSize);
  std::vector<uint8_t> read_buf(SpillStore::kBlockSize, 0);
  for (size_t i : {size_t{0}, size_t{63}, size_t{kBlocks - 1}}) {
    ASSERT_EQ(store.Read(seg, i * SpillStore::kBlockSize, read_buf.data(),
                         read_buf.size()),
              Status::kSuccess);
    EXPECT_EQ(read_buf[0], static_cast<uint8_t>(i & 0xFFU));
    EXPECT_EQ(read_buf[SpillStore::kBlockSize - 1],
              static_cast<uint8_t>((i * 7U) & 0xFFU));
  }
  store.DropSegment(seg);
}

TEST(SpillStoreTest, CoalescedMultiBlockIoAndExtentReuseMinimizeSyscalls) {
  TempDirGuard dir("spill_store_coalesced");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path, .stripe_count = 1});

  // 2 MiB = 32 blocks should coalesce into exactly 2 physical Pwrites and
  // 2 physical Preads (1 MiB / 16 blocks per run).
  constexpr size_t kBlocks = 32;
  std::vector<uint8_t> payload(kBlocks * SpillStore::kBlockSize);
  for (size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<uint8_t>((i * 29U + 11U) & 0xFFU);
  }

  auto sentinel_or = store.AllocateSegment();
  ASSERT_TRUE(sentinel_or.HasValue());
  const uint8_t sentinel = 0xEE;
  ASSERT_EQ(store.Append(sentinel_or.Value(), &sentinel, 1), Status::kSuccess);

  auto seg_or = store.AllocateSegment();
  ASSERT_TRUE(seg_or.HasValue());
  const uint64_t writes_before = store.PhysicalWriteOps();
  const uint64_t advises_before = store.AdviseDontNeedCalls();
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics);
  ASSERT_EQ(store.Append(seg_or.Value(), payload.data(), payload.size()),
            Status::kSuccess);
  EXPECT_EQ(store.PhysicalWriteOps() - writes_before, 2U);
  if (platform::kSupportsAdviseDontNeed) {
    EXPECT_EQ(store.AdviseDontNeedCalls() - advises_before, 0U);
  }

  std::vector<uint8_t> read_back(payload.size(), 0);
  const uint64_t reads_before = store.PhysicalReadOps();
  ASSERT_EQ(store.Read(seg_or.Value(), 0, read_back.data(), read_back.size()),
            Status::kSuccess);
  EXPECT_EQ(store.PhysicalReadOps() - reads_before, 2U);
  EXPECT_EQ(read_back, payload);
  const auto io = metrics.Snapshot();
  EXPECT_EQ(io.spill_read_ops, 1U);
  EXPECT_EQ(io.spill_read_bytes, payload.size());
  EXPECT_EQ(io.spill_ops, 1U);
  EXPECT_EQ(io.spill_bytes, payload.size());

  // Drop the 32-block segment (while sentinel stays live so free_extents holds
  // a single contiguous 32-block extent) and verify a 1 MiB (16-block)
  // replacement reuses contiguous blocks in 1 physical Pwrite.
  store.DropSegment(seg_or.Value());
  auto reused_or = store.AllocateSegment();
  ASSERT_TRUE(reused_or.HasValue());
  const uint64_t reused_writes_before = store.PhysicalWriteOps();
  ASSERT_EQ(store.Append(reused_or.Value(), payload.data(),
                         SpillStore::kMaxCoalesceBytes),
            Status::kSuccess);
  EXPECT_EQ(store.PhysicalWriteOps() - reused_writes_before, 1U);
  EXPECT_EQ(store.Stats().blocks_reused, SpillStore::kMaxCoalesceBlocks);

  // Larger SpillSegmentWriter / SpillSegmentReader buffer sizes (256 KiB =
  // 4 blocks) seamlessly coalesce without extra syscalls.
  constexpr size_t kLargeBuf = 4ULL * SpillStore::kBlockSize;
  SpillSegmentWriter big_writer(&store, kLargeBuf);
  const uint64_t bw_before = store.PhysicalWriteOps();
  for (size_t off = 0; off < SpillStore::kMaxCoalesceBytes; off += 16384) {
    ASSERT_EQ(big_writer.Write(payload.data() + off, 16384), Status::kSuccess);
  }
  auto bw_seg = big_writer.Finish();
  ASSERT_TRUE(bw_seg.HasValue());
  EXPECT_EQ(store.PhysicalWriteOps() - bw_before, 4U);

  SpillSegmentReader big_reader(&store, bw_seg.Value(), kLargeBuf);
  std::vector<uint8_t> bw_out(SpillStore::kMaxCoalesceBytes, 0);
  const uint64_t br_before = store.PhysicalReadOps();
  for (size_t off = 0; off < bw_out.size(); off += 16384) {
    ASSERT_EQ(big_reader.ReadExact(bw_out.data() + off, 16384),
              Status::kSuccess);
  }
  EXPECT_EQ(store.PhysicalReadOps() - br_before, 4U);
  EXPECT_TRUE(std::equal(bw_out.begin(), bw_out.end(), payload.begin()));

  store.Clear();
  EXPECT_EQ(store.Stats().current_active_bytes, 0U);
  EXPECT_EQ(store.Stats().physical_file_bytes, 0U);
}

TEST(SpillStoreTest, MultiStripeConcurrentAppendReadAndStripeCountClamp) {
  TempDirGuard dir("spill_store_multistripe");

  // Verify stripe_count clamping to [1, kMaxStripeCount].
  SpillStore min_clamped(
      SpillStoreOptions{.temp_dir = dir.path, .stripe_count = 0});
  EXPECT_EQ(min_clamped.StripeCount(), 1U);
  SpillStore max_clamped(
      SpillStoreOptions{.temp_dir = dir.path, .stripe_count = 64});
  EXPECT_EQ(max_clamped.StripeCount(), SpillStore::kMaxStripeCount);

  SpillStore store(SpillStoreOptions{.temp_dir = dir.path});
  ASSERT_EQ(store.StripeCount(), SpillStore::kDefaultStripeCount);

  constexpr size_t kThreads = 16;
  constexpr size_t kSegsPerThread = 4;
  constexpr size_t kPayloadBytes = (5 * SpillStore::kBlockSize) + 137;
  std::atomic<int> failures{0};
  std::vector<std::thread> workers;
  workers.reserve(kThreads);

  for (size_t t = 0; t < kThreads; ++t) {
    workers.emplace_back([&, t]() {
      std::vector<uint8_t> data(kPayloadBytes);
      std::vector<uint8_t> out(kPayloadBytes);
      std::vector<SpillSegmentId> local_segs;
      local_segs.reserve(kSegsPerThread);
      for (size_t s = 0; s < kSegsPerThread; ++s) {
        const auto seed = static_cast<uint8_t>((t * 17 + s * 5 + 1) & 0xFFU);
        for (size_t i = 0; i < data.size(); ++i) {
          data[i] = static_cast<uint8_t>((seed + (i & 0xFFU)) & 0xFFU);
        }
        auto seg_or = store.AllocateSegment();
        if (!seg_or.HasValue()) {
          failures.fetch_add(1, std::memory_order_relaxed);
          return;
        }
        const SpillSegmentId seg = seg_or.Value();
        local_segs.push_back(seg);
        if (store.Append(seg, data.data(), data.size()) != Status::kSuccess) {
          failures.fetch_add(1, std::memory_order_relaxed);
          return;
        }
        if (store.Read(seg, 0, out.data(), out.size()) != Status::kSuccess ||
            out != data) {
          failures.fetch_add(1, std::memory_order_relaxed);
          return;
        }
        store.ReleaseSegmentPageCache(seg, 4 * SpillStore::kBlockSize);
      }
      for (SpillSegmentId seg : local_segs) {
        store.DropSegment(seg);
      }
    });
  }
  for (std::thread& th : workers) {
    th.join();
  }

  EXPECT_EQ(failures.load(), 0);
  const SpillStoreStats stats = store.Stats();
  EXPECT_EQ(stats.open_fds, static_cast<int>(SpillStore::kDefaultStripeCount));
  EXPECT_EQ(stats.live_segments, 0U);
  EXPECT_EQ(stats.current_active_bytes, 0U);
  EXPECT_EQ(stats.physical_file_bytes, 0U);
  EXPECT_EQ(stats.segments_created, kThreads * kSegsPerThread);
  EXPECT_EQ(stats.segments_dropped, kThreads * kSegsPerThread);
}

TEST(SpillStoreTest, MultiStripeEnforcesAggregateTempLimitConcurrently) {
  TempDirGuard dir("spill_store_agg_limit");
  constexpr size_t kLimitBlocks = 8;
  constexpr size_t kLimitBytes = kLimitBlocks * SpillStore::kBlockSize;
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path,
                                     .temp_limit_bytes = kLimitBytes,
                                     .use_global_temp_limit = false,
                                     .stripe_count = 8});

  constexpr size_t kThreads = 16;
  std::atomic<size_t> succeeded{0};
  std::atomic<size_t> no_space{0};
  std::vector<std::thread> workers;
  workers.reserve(kThreads);

  for (size_t t = 0; t < kThreads; ++t) {
    workers.emplace_back([&]() {
      auto seg_or = store.AllocateSegment();
      ASSERT_TRUE(seg_or.HasValue());
      std::vector<uint8_t> two_blocks(2 * SpillStore::kBlockSize, 0x44);
      const Status st =
          store.Append(seg_or.Value(), two_blocks.data(), two_blocks.size());
      if (st == Status::kSuccess) {
        succeeded.fetch_add(1, std::memory_order_relaxed);
      } else {
        EXPECT_EQ(st.GetCode(), StatusCode::kNoSpace);
        no_space.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }
  for (std::thread& th : workers) {
    th.join();
  }

  EXPECT_EQ(succeeded.load(), 4U);
  EXPECT_EQ(no_space.load(), kThreads - 4U);
  EXPECT_EQ(store.Stats().current_active_bytes, kLimitBytes);
  EXPECT_LE(store.Stats().peak_active_bytes, kLimitBytes);

  store.Clear();
  EXPECT_EQ(store.Stats().current_active_bytes, 0U);
  EXPECT_EQ(store.Stats().physical_file_bytes, 0U);
}

TEST(SpillStoreTest, TempDirPrecedenceUnifiesWithProcessMemoryBudget) {
  TempDirGuard dir("spill_store_temp_precedence");
  const std::filesystem::path blocker = dir.path / "blocker";
  const int blocker_fd = platform::OpenFile(
      blocker, {.mode = platform::OpenMode::kReadWrite, .create = true});
  ASSERT_GE(blocker_fd, 0);
  platform::ReleaseFile(blocker_fd);
  const std::filesystem::path bad_dir = blocker / "nested";

  struct EnvState {
    EnvState(bool had_td, std::string td, bool had_t, std::string t)
        : had_temp_dir(had_td),
          temp_dir(std::move(td)),
          had_temp(had_t),
          temp(std::move(t)) {}
    EnvState(const EnvState&) = delete;
    EnvState& operator=(const EnvState&) = delete;
    EnvState(EnvState&&) = delete;
    EnvState& operator=(EnvState&&) = delete;
    bool had_temp_dir{false};
    std::string temp_dir;
    bool had_temp{false};
    std::string temp;
    ~EnvState() {
      if (had_temp_dir) {
        EXPECT_EQ(platform::SetEnv("TINYLAMB_TEMP_DIR", temp_dir.c_str(), 1),
                  0);
      } else {
        EXPECT_EQ(platform::UnsetEnv("TINYLAMB_TEMP_DIR"), 0);
      }
      if (had_temp) {
        EXPECT_EQ(platform::SetEnv("TINYLAMB_TEMP", temp.c_str(), 1), 0);
      } else {
        EXPECT_EQ(platform::UnsetEnv("TINYLAMB_TEMP"), 0);
      }
      ProcessMemoryBudget::SetDefaultTempDirectory({});
    }
  };
  const char* saved_temp_dir = platform::GetEnv("TINYLAMB_TEMP_DIR");
  const char* saved_temp = platform::GetEnv("TINYLAMB_TEMP");
  EnvState restore(saved_temp_dir != nullptr,
                   saved_temp_dir != nullptr ? saved_temp_dir : "",
                   saved_temp != nullptr,
                   saved_temp != nullptr ? saved_temp : "");
  (void)restore;

  const auto try_append = [](SpillStore& store) {
    auto seg_or = store.AllocateSegment();
    if (!seg_or.HasValue()) {
      return seg_or.GetStatus();
    }
    const uint8_t byte = 0x5A;
    const Status st = store.Append(seg_or.Value(), &byte, 1);
    store.DropSegment(seg_or.Value());
    return st;
  };

  ASSERT_EQ(platform::SetEnv("TINYLAMB_TEMP_DIR", bad_dir.c_str(), 1), 0);
  ASSERT_EQ(platform::SetEnv("TINYLAMB_TEMP", bad_dir.c_str(), 1), 0);
  ProcessMemoryBudget::SetDefaultTempDirectory(bad_dir);
  SpillStoreOptions explicit_empty;
  explicit_empty.temp_dir_set = true;
  SpillStore explicit_empty_store(std::move(explicit_empty));
  EXPECT_EQ(try_append(explicit_empty_store), Status::kSuccess);

  ASSERT_EQ(platform::SetEnv("TINYLAMB_TEMP_DIR", bad_dir.c_str(), 1), 0);
  ASSERT_EQ(platform::SetEnv("TINYLAMB_TEMP", dir.path.c_str(), 1), 0);
  ProcessMemoryBudget::SetDefaultTempDirectory(dir.path);
  SpillStore env_dir_wins_store;
  EXPECT_NE(try_append(env_dir_wins_store), Status::kSuccess);
  EXPECT_EQ(ProcessMemoryBudget::ResolveTempDirectory(), bad_dir);

  ASSERT_EQ(platform::SetEnv("TINYLAMB_TEMP_DIR", "", 1), 0);
  ASSERT_EQ(platform::SetEnv("TINYLAMB_TEMP", dir.path.c_str(), 1), 0);
  ProcessMemoryBudget::SetDefaultTempDirectory(bad_dir);
  SpillStore env_temp_wins_ok;
  EXPECT_EQ(try_append(env_temp_wins_ok), Status::kSuccess);
  EXPECT_EQ(ProcessMemoryBudget::ResolveTempDirectory(), dir.path);

  ASSERT_EQ(platform::SetEnv("TINYLAMB_TEMP", bad_dir.c_str(), 1), 0);
  ProcessMemoryBudget::SetDefaultTempDirectory(dir.path);
  SpillStore env_temp_wins_fail;
  EXPECT_NE(try_append(env_temp_wins_fail), Status::kSuccess);
  EXPECT_EQ(ProcessMemoryBudget::ResolveTempDirectory(), bad_dir);

  ASSERT_EQ(platform::UnsetEnv("TINYLAMB_TEMP_DIR"), 0);
  ASSERT_EQ(platform::UnsetEnv("TINYLAMB_TEMP"), 0);
  ProcessMemoryBudget::SetDefaultTempDirectory(bad_dir);
  SpillStore default_dir_fail;
  EXPECT_NE(try_append(default_dir_fail), Status::kSuccess);
  EXPECT_EQ(ProcessMemoryBudget::ResolveTempDirectory(), bad_dir);

  ProcessMemoryBudget::SetDefaultTempDirectory(dir.path);
  SpillStore default_dir_ok;
  EXPECT_EQ(try_append(default_dir_ok), Status::kSuccess);
  EXPECT_EQ(ProcessMemoryBudget::ResolveTempDirectory(), dir.path);
}

TEST(SpillStoreTest, OutOfOrderBlockFreesCoalesceIntoSingleContiguousExtent) {
  TempDirGuard dir("spill_store_coalesce_ooo");
  SpillStore store(SpillStoreOptions{.temp_dir = dir.path, .stripe_count = 1});
  std::vector<uint8_t> one_block(SpillStore::kBlockSize, 0x11);
  auto seg0_or = store.AllocateSegment();
  auto seg1_or = store.AllocateSegment();
  auto seg2_or = store.AllocateSegment();
  auto sentinel_or = store.AllocateSegment();
  ASSERT_TRUE(seg0_or.HasValue());
  ASSERT_TRUE(seg1_or.HasValue());
  ASSERT_TRUE(seg2_or.HasValue());
  ASSERT_TRUE(sentinel_or.HasValue());
  ASSERT_EQ(store.Append(seg0_or.Value(), one_block.data(), one_block.size()),
            Status::kSuccess);
  ASSERT_EQ(store.Append(seg1_or.Value(), one_block.data(), one_block.size()),
            Status::kSuccess);
  ASSERT_EQ(store.Append(seg2_or.Value(), one_block.data(), one_block.size()),
            Status::kSuccess);
  ASSERT_EQ(
      store.Append(sentinel_or.Value(), one_block.data(), one_block.size()),
      Status::kSuccess);

  store.DropSegment(seg0_or.Value());
  store.DropSegment(seg2_or.Value());
  store.DropSegment(seg1_or.Value());
  std::vector<uint8_t> three_blocks(3ULL * SpillStore::kBlockSize);
  for (size_t i = 0; i < three_blocks.size(); ++i) {
    three_blocks[i] = static_cast<uint8_t>((i * 17U + 3U) & 0xFFU);
  }
  auto reused_or = store.AllocateSegment();
  ASSERT_TRUE(reused_or.HasValue());
  const uint64_t writes_before = store.PhysicalWriteOps();
  const uint64_t reads_before = store.PhysicalReadOps();
  const uint64_t reused_before = store.Stats().blocks_reused;
  ASSERT_EQ(
      store.Append(reused_or.Value(), three_blocks.data(), three_blocks.size()),
      Status::kSuccess);
  std::vector<uint8_t> read_back(three_blocks.size(), 0);
  ASSERT_EQ(
      store.Read(reused_or.Value(), 0, read_back.data(), read_back.size()),
      Status::kSuccess);

  EXPECT_EQ(store.PhysicalWriteOps() - writes_before, 1U);
  EXPECT_EQ(store.PhysicalReadOps() - reads_before, 1U);
  EXPECT_EQ(store.Stats().blocks_reused - reused_before, 3U);
  EXPECT_EQ(store.Stats().physical_file_bytes, 4ULL * SpillStore::kBlockSize);
  EXPECT_EQ(read_back, three_blocks);

  store.DropSegment(reused_or.Value());
  auto r0 = store.AllocateSegment();
  auto r1 = store.AllocateSegment();
  auto r2 = store.AllocateSegment();
  ASSERT_TRUE(r0.HasValue());
  ASSERT_TRUE(r1.HasValue());
  ASSERT_TRUE(r2.HasValue());
  ASSERT_EQ(store.Append(r0.Value(), one_block.data(), one_block.size()),
            Status::kSuccess);
  ASSERT_EQ(store.Append(r1.Value(), one_block.data(), one_block.size()),
            Status::kSuccess);
  ASSERT_EQ(store.Append(r2.Value(), one_block.data(), one_block.size()),
            Status::kSuccess);

  store.DropSegment(r2.Value());
  store.DropSegment(r1.Value());
  store.DropSegment(r0.Value());
  auto rev_or = store.AllocateSegment();
  ASSERT_TRUE(rev_or.HasValue());
  const uint64_t rev_writes_before = store.PhysicalWriteOps();
  const uint64_t rev_reads_before = store.PhysicalReadOps();
  ASSERT_EQ(
      store.Append(rev_or.Value(), three_blocks.data(), three_blocks.size()),
      Status::kSuccess);
  std::vector<uint8_t> rev_out(three_blocks.size(), 0);
  ASSERT_EQ(store.Read(rev_or.Value(), 0, rev_out.data(), rev_out.size()),
            Status::kSuccess);

  EXPECT_EQ(store.PhysicalWriteOps() - rev_writes_before, 1U);
  EXPECT_EQ(store.PhysicalReadOps() - rev_reads_before, 1U);
  EXPECT_EQ(store.Stats().physical_file_bytes, 4ULL * SpillStore::kBlockSize);
  EXPECT_EQ(rev_out, three_blocks);

  store.Clear();
  std::vector<uint8_t> two_blocks(2ULL * SpillStore::kBlockSize, 0x22);
  auto m0 = store.AllocateSegment();
  auto m1 = store.AllocateSegment();
  auto m2 = store.AllocateSegment();
  auto m_sentinel = store.AllocateSegment();
  ASSERT_TRUE(m0.HasValue());
  ASSERT_TRUE(m1.HasValue());
  ASSERT_TRUE(m2.HasValue());
  ASSERT_TRUE(m_sentinel.HasValue());
  ASSERT_EQ(store.Append(m0.Value(), two_blocks.data(), two_blocks.size()),
            Status::kSuccess);
  ASSERT_EQ(store.Append(m1.Value(), two_blocks.data(), two_blocks.size()),
            Status::kSuccess);
  ASSERT_EQ(store.Append(m2.Value(), two_blocks.data(), two_blocks.size()),
            Status::kSuccess);
  ASSERT_EQ(
      store.Append(m_sentinel.Value(), one_block.data(), one_block.size()),
      Status::kSuccess);

  store.DropSegment(m0.Value());
  store.DropSegment(m2.Value());
  store.DropSegment(m1.Value());
  std::vector<uint8_t> six_blocks(6ULL * SpillStore::kBlockSize);
  for (size_t i = 0; i < six_blocks.size(); ++i) {
    six_blocks[i] = static_cast<uint8_t>((i * 23U + 5U) & 0xFFU);
  }
  auto m_reused = store.AllocateSegment();
  ASSERT_TRUE(m_reused.HasValue());
  const uint64_t m_writes_before = store.PhysicalWriteOps();
  const uint64_t m_reads_before = store.PhysicalReadOps();
  const uint64_t m_reused_before = store.Stats().blocks_reused;
  ASSERT_EQ(
      store.Append(m_reused.Value(), six_blocks.data(), six_blocks.size()),
      Status::kSuccess);
  std::vector<uint8_t> m_out(six_blocks.size(), 0);
  ASSERT_EQ(store.Read(m_reused.Value(), 0, m_out.data(), m_out.size()),
            Status::kSuccess);

  EXPECT_EQ(store.PhysicalWriteOps() - m_writes_before, 1U);
  EXPECT_EQ(store.PhysicalReadOps() - m_reads_before, 1U);
  EXPECT_EQ(store.Stats().blocks_reused - m_reused_before, 6U);
  EXPECT_EQ(store.Stats().physical_file_bytes, 7ULL * SpillStore::kBlockSize);
  EXPECT_EQ(m_out, six_blocks);

  store.Clear();
}

TEST(SpillStoreTest, ConcurrentWriterReaderAndStoreDestructionNoUaf) {
  TempDirGuard dir("spill_store_concurrent_destroy");
  constexpr int kIterations = 64;
  std::vector<uint8_t> payload(4096, 0x42);

  for (int iter = 0; iter < kIterations; ++iter) {
    auto store =
        std::make_unique<SpillStore>(SpillStoreOptions{.temp_dir = dir.path});
    SpillSegmentWriter setup_writer(store.get(), /*buffer_bytes=*/64);
    ASSERT_EQ(setup_writer.Write(payload.data(), payload.size()),
              Status::kSuccess);
    auto seg_or = setup_writer.Finish();
    ASSERT_TRUE(seg_or.HasValue()) << seg_or.GetStatus();

    SpillSegmentWriter writer(store.get(), /*buffer_bytes=*/64);
    SpillSegmentReader reader(store.get(), seg_or.Value(), /*buffer_bytes=*/64);
    std::atomic<bool> start{false};

    std::thread writer_thread([&] {
      while (!start.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      for (int i = 0; i < 8; ++i) {
        const size_t write_len = (i % 2 == 0) ? 32U : 128U;
        const Status st = writer.Write(payload.data(), write_len);
        EXPECT_TRUE(st == Status::kSuccess ||
                    st.GetCode() == StatusCode::kInvalidArgument)
            << st;
        if (st != Status::kSuccess) {
          break;
        }
        const Status fl = writer.Flush();
        EXPECT_TRUE(fl == Status::kSuccess ||
                    fl.GetCode() == StatusCode::kInvalidArgument)
            << fl;
        if (fl != Status::kSuccess) {
          break;
        }
      }
    });

    std::thread reader_thread([&] {
      std::vector<uint8_t> out(128, 0);
      while (!start.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      for (int i = 0; i < 8; ++i) {
        const Status open_st = reader.Open();
        EXPECT_TRUE(open_st == Status::kSuccess ||
                    open_st.GetCode() == StatusCode::kInvalidArgument)
            << open_st;
        if (open_st != Status::kSuccess) {
          break;
        }
        const Status seek_st = reader.Seek(0);
        if (seek_st != Status::kSuccess) {
          EXPECT_EQ(seek_st.GetCode(), StatusCode::kInvalidArgument) << seek_st;
          break;
        }
        const size_t read_len = (i % 2 == 0) ? 16U : 128U;
        const Status rd = reader.ReadExact(out.data(), read_len);
        EXPECT_TRUE(rd == Status::kSuccess ||
                    rd.GetCode() == StatusCode::kInvalidArgument)
            << rd;
        if (rd != Status::kSuccess) {
          break;
        }
      }
    });

    start.store(true, std::memory_order_release);
    if ((iter % 2) == 1) {
      std::this_thread::yield();
    }
    store.reset();
    writer_thread.join();
    reader_thread.join();
  }
}

}  // namespace
}  // namespace tinylamb
