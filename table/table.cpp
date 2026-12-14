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

#include "table/table.hpp"

#include <algorithm>
#include <atomic>
#include <bit>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/crc32c.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/hash.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/endian.hpp"
#include "common/platform/file_io.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "full_scan_iterator.hpp"
#include "index/index_scan_iterator.hpp"
#include "index/index_schema.hpp"
#include "index/lsm_index.hpp"
#include "iterator.hpp"
#include "page/page_manager.hpp"
#include "page/page_type.hpp"
#include "page/row_position.hpp"
#include "table/lstable_bridge.hpp"
#include "table/scan_options.hpp"
#include "table/search_index.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"
#include "type/vector.hpp"

namespace tinylamb {

namespace {
// Upper bound on an encoded LSM index key (well below PageLsmStore's
// kMaxDecodedBlockBytes = 64 MiB) so oversized keys are rejected at write time
// rather than failing lazily during flush/compaction.
constexpr size_t kMaxIndexKeyBytes = 16ULL * 1024ULL * 1024ULL;
std::atomic<bool> g_composite_non_unique_index_writes{true};

constexpr uint32_t kHnswSidecarMagic = 0x43534E48U;  // "HNSC"
constexpr uint32_t kHnswSidecarVersion = 1U;
constexpr size_t kHnswSidecarHeaderBytes = 40;
constexpr size_t kHnswSidecarShardCount = 64;

struct PersistedHnswAnchor {
  std::weak_ptr<TableIncarnation> inc;
  std::string db_prefix;
  uint64_t expected_wal_lsn{0};
  uint64_t initial_gen{0};
};

struct alignas(64) HnswAnchorShard {
  std::mutex mu;
  std::unordered_map<const TableIncarnation*, PersistedHnswAnchor> entries;
};

HnswAnchorShard& AnchorShardFor(const TableIncarnation* inc) {
  static std::array<HnswAnchorShard, kHnswSidecarShardCount> shards;
  const size_t idx =
      static_cast<size_t>(SplitMix64(reinterpret_cast<uintptr_t>(inc))) &
      (kHnswSidecarShardCount - 1);
  return shards[idx];
}

struct HnswSingleflightEntry {
  std::condition_variable cv;
  bool in_flight{true};
  uint64_t built_generation{0};
  std::shared_ptr<const HnswIndex> graph;
  Status status{Status::kSuccess};
};

struct alignas(64) HnswSingleflightShard {
  std::mutex mu;
  std::unordered_map<std::string, std::shared_ptr<HnswSingleflightEntry>>
      entries;
};

HnswSingleflightShard& SingleflightShardFor(const TableIncarnation* inc,
                                            std::string_view lower_name) {
  static std::array<HnswSingleflightShard, kHnswSidecarShardCount> shards;
  const uint64_t h = HashCombine64(SplitMix64(reinterpret_cast<uintptr_t>(inc)),
                                   Fnv1a64(lower_name));
  return shards[static_cast<size_t>(h) & (kHnswSidecarShardCount - 1)];
}

std::string HexEncodeLowerName(std::string_view name) {
  constexpr char kHex[] = "0123456789abcdef";
  std::string out;
  out.reserve(name.size() * 2);
  for (unsigned char c : AsciiToLower(name)) {
    out.push_back(kHex[c >> 4]);
    out.push_back(kHex[c & 0x0F]);
  }
  return out;
}

template <typename T>
void AppendLe(std::string* dst, T v) {
  const size_t off = dst->size();
  dst->resize(off + sizeof(T));
  if constexpr (sizeof(T) == 2) {
    uint16_t bits = 0;
    std::memcpy(&bits, &v, sizeof(bits));
    bits = htole16(bits);
    std::memcpy(dst->data() + off, &bits, sizeof(bits));
  } else if constexpr (sizeof(T) == 4) {
    uint32_t bits = 0;
    std::memcpy(&bits, &v, sizeof(bits));
    bits = htole32(bits);
    std::memcpy(dst->data() + off, &bits, sizeof(bits));
  } else if constexpr (sizeof(T) == 8) {
    uint64_t bits = 0;
    std::memcpy(&bits, &v, sizeof(bits));
    bits = htole64(bits);
    std::memcpy(dst->data() + off, &bits, sizeof(bits));
  } else {
    std::memcpy(dst->data() + off, &v, sizeof(v));
  }
}

template <typename T>
bool ConsumeLe(std::string_view* src, T* out) {
  if (src->size() < sizeof(T)) {
    return false;
  }
  if constexpr (sizeof(T) == 2) {
    uint16_t bits = 0;
    std::memcpy(&bits, src->data(), sizeof(bits));
    bits = le16toh(bits);
    std::memcpy(out, &bits, sizeof(bits));
  } else if constexpr (sizeof(T) == 4) {
    uint32_t bits = 0;
    std::memcpy(&bits, src->data(), sizeof(bits));
    bits = le32toh(bits);
    std::memcpy(out, &bits, sizeof(bits));
  } else if constexpr (sizeof(T) == 8) {
    uint64_t bits = 0;
    std::memcpy(&bits, src->data(), sizeof(bits));
    bits = le64toh(bits);
    std::memcpy(out, &bits, sizeof(bits));
  } else {
    std::memcpy(out, src->data(), sizeof(T));
  }
  src->remove_prefix(sizeof(T));
  return true;
}

bool WriteAllFd(int fd, const void* data, size_t len) {
  const auto* p = static_cast<const uint8_t*>(data);
  size_t done = 0;
  while (done < len) {
    const ssize_t n = platform::Write(fd, p + done, len - done);
    if (n <= 0) {
      if (n < 0 && errno == EINTR) {
        continue;
      }
      return false;
    }
    done += static_cast<size_t>(n);
  }
  return true;
}

Status ScanVectorRowsBudgeted(
    const Table& table, Transaction& txn, slot_t col_slot,
    std::vector<std::pair<RowPosition, std::string>>* rows,
    ProcessMemoryCharge* charge) {
  size_t accounted_bytes = charge->Bytes();
  size_t elem_count = 0;
  size_t string_bytes = 0;
  constexpr size_t kChargeBatchBytes = 64 * 1024;
  auto sync_budget = [&](size_t next_elem_count, size_t next_str_bytes,
                         bool force_flush) -> Status {
    const size_t approx_cap =
        next_elem_count * sizeof(std::pair<RowPosition, std::string>) +
        next_str_bytes;
    if (!force_flush && approx_cap < accounted_bytes + kChargeBatchBytes) {
      return Status::kSuccess;
    }
    if (approx_cap > accounted_bytes) {
      const size_t delta = approx_cap - accounted_bytes;
      if (!charge->TryAddWithReclaim(delta)) {
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "vector index build staging buffer exceeded "
                           "storage memory budget");
      }
      accounted_bytes += delta;
    }
    return Status::kSuccess;
  };
  Iterator it = table.BeginFullScan(txn);
  while (it.IsValid()) {
    const Row& row = *it;
    if (col_slot < row.values_.size() && !row[col_slot].IsNull() &&
        row[col_slot].IsVector()) {
      const std::string_view payload = row[col_slot].value.varchar_value;
      const size_t str_alloc = payload.size() > 15 ? payload.size() + 1 : 0;
      RETURN_IF_FAIL(
          sync_budget(elem_count + 1, string_bytes + str_alloc, false));
      rows->emplace_back(it.Position(), std::string(payload));
      ++elem_count;
      string_bytes += str_alloc;
    }
    ++it;
  }
  RETURN_IF_FAIL(it.GetStatus());
  return sync_budget(rows->capacity(), string_bytes, true);
}

bool TryFindPersistedHnswAnchor(const TableIncarnation* inc,
                                PersistedHnswAnchor* out) {
  if (inc == nullptr) {
    return false;
  }
  HnswAnchorShard& shard = AnchorShardFor(inc);
  std::scoped_lock lock(shard.mu);
  auto it = shard.entries.find(inc);
  if (it == shard.entries.end()) {
    return false;
  }
  if (it->second.inc.expired()) {
    shard.entries.erase(it);
    return false;
  }
  *out = it->second;
  return true;
}
}  // namespace

void Table::RegisterPersistedHnswAnchor(
    const std::shared_ptr<TableIncarnation>& inc, std::string db_prefix,
    uint64_t expected_wal_lsn, uint64_t initial_gen) {
  if (inc == nullptr || db_prefix.empty() || expected_wal_lsn == 0) {
    return;
  }
  HnswAnchorShard& shard = AnchorShardFor(inc.get());
  std::scoped_lock lock(shard.mu);
  // Prune expired entries opportunistically so repeated Create/Drop cycles
  // never grow shard maps unboundedly.
  for (auto it = shard.entries.begin(); it != shard.entries.end();) {
    if (it->second.inc.expired()) {
      it = shard.entries.erase(it);
    } else {
      ++it;
    }
  }
  shard.entries[inc.get()] = PersistedHnswAnchor{
      .inc = inc,
      .db_prefix = std::move(db_prefix),
      .expected_wal_lsn = expected_wal_lsn,
      .initial_gen = initial_gen,
  };
}

void Table::ClearPersistedHnswAnchor(const TableIncarnation* inc) {
  if (inc == nullptr) {
    return;
  }
  HnswAnchorShard& shard = AnchorShardFor(inc);
  std::scoped_lock lock(shard.mu);
  shard.entries.erase(inc);
}

std::string Table::HnswSidecarPath(std::string_view db_prefix,
                                   page_id_t first_pid,
                                   std::string_view index_name) {
  std::string path(db_prefix);
  path.append(".hnsw.");
  path.append(std::to_string(first_pid));
  path.push_back('.');
  path.append(HexEncodeLowerName(index_name));
  return path;
}

Status Table::WriteHnswSidecar(const std::string& path, const HnswIndex& graph,
                               uint16_t dim, const HnswParams& params,
                               uint64_t wal_lsn) {
  std::string payload;
  RETURN_IF_FAIL(graph.Serialize(&payload));
  std::string header;
  header.reserve(kHnswSidecarHeaderBytes);
  AppendLe(&header, kHnswSidecarMagic);
  AppendLe(&header, kHnswSidecarVersion);
  AppendLe(&header, wal_lsn);
  AppendLe(&header, dim);
  AppendLe(&header, params.m);
  AppendLe(&header, params.ef_construction);
  AppendLe(&header, params.ef_search);
  AppendLe(&header, params.seed);
  const uint64_t payload_size = payload.size();
  const uint32_t payload_crc = Crc32C(payload.data(), payload.size());
  AppendLe(&header, payload_size);
  AppendLe(&header, payload_crc);
  const std::string tmp_path = path + ".tmp";
  const int fd = platform::OpenFile(
      tmp_path,
      platform::OpenFlags{.mode = platform::OpenMode::kReadWrite,
                          .create = true,
                          .truncate = true},
      0644);
  if (fd < 0) {
    return StatusError(StatusCode::kIOError,
                       "failed to open temp HNSW sidecar: " + tmp_path);
  }
  const bool wrote = WriteAllFd(fd, header.data(), header.size()) &&
                     WriteAllFd(fd, payload.data(), payload.size()) &&
                     platform::DataSync(fd) == 0;
  const int close_rc = platform::CloseFile(fd);
  if (!wrote || close_rc != 0) {
    std::error_code ec;
    std::filesystem::remove(tmp_path, ec);
    return StatusError(StatusCode::kIOError,
                       "failed to write HNSW sidecar: " + path);
  }
  std::error_code ec;
  std::filesystem::rename(tmp_path, path, ec);
  if (ec) {
    std::error_code rm_ec;
    std::filesystem::remove(tmp_path, rm_ec);
    return StatusError(StatusCode::kIOError,
                       "failed to rename HNSW sidecar: " + ec.message());
  }
  const std::filesystem::path parent =
      std::filesystem::path(path).parent_path();
  if (!parent.empty()) {
    (void)platform::SyncDirectory(parent);
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<HnswIndex>> Table::TryReadHnswSidecar(
    const std::string& path, uint16_t expected_dim,
    const HnswParams& expected_params, uint64_t expected_wal_lsn) {
  platform::MemoryMap mmap_file;
  if (mmap_file.Open(path) != 0) {
    if (errno == ENOENT) {
      return Status::kNotExists;
    }
    return StatusError(StatusCode::kIOError,
                       "failed to open HNSW sidecar: " + path);
  }
  if (mmap_file.Size() < kHnswSidecarHeaderBytes) {
    return StatusError(StatusCode::kCorrupt, "truncated HNSW sidecar header");
  }
  std::string_view view(reinterpret_cast<const char*>(mmap_file.Data()),
                        mmap_file.Size());
  uint32_t magic = 0;
  uint32_t version = 0;
  uint64_t file_lsn = 0;
  uint16_t dim = 0;
  HnswParams params{};
  uint64_t payload_size = 0;
  uint32_t expected_crc = 0;
  if (!ConsumeLe(&view, &magic) || !ConsumeLe(&view, &version) ||
      !ConsumeLe(&view, &file_lsn) || !ConsumeLe(&view, &dim) ||
      !ConsumeLe(&view, &params.m) ||
      !ConsumeLe(&view, &params.ef_construction) ||
      !ConsumeLe(&view, &params.ef_search) || !ConsumeLe(&view, &params.seed) ||
      !ConsumeLe(&view, &payload_size) || !ConsumeLe(&view, &expected_crc)) {
    return StatusError(StatusCode::kCorrupt, "truncated HNSW sidecar header");
  }
  if (magic != kHnswSidecarMagic || version != kHnswSidecarVersion) {
    return StatusError(StatusCode::kCorrupt, "invalid HNSW sidecar magic");
  }
  if (file_lsn != expected_wal_lsn) {
    return StatusError(StatusCode::kConflicts,
                       "stale HNSW sidecar WAL LSN mismatch");
  }
  if (dim != expected_dim || params != expected_params) {
    return StatusError(StatusCode::kConflicts,
                       "HNSW sidecar metadata mismatch");
  }
  if (payload_size != view.size()) {
    return StatusError(StatusCode::kCorrupt, "HNSW sidecar payload length");
  }
  if (Crc32C(view.data(), view.size()) != expected_crc) {
    return StatusError(StatusCode::kCorrupt, "HNSW sidecar checksum mismatch");
  }
  return HnswIndex::Deserialize(view);
}

void Table::RemoveTableHnswSidecars(std::string_view db_prefix,
                                    page_id_t first_pid) {
  if (db_prefix.empty() || first_pid == 0) {
    return;
  }
  const std::filesystem::path base(db_prefix);
  const std::filesystem::path parent = base.parent_path().empty()
                                           ? std::filesystem::path(".")
                                           : base.parent_path();
  const std::string target_prefix =
      base.filename().string() + ".hnsw." + std::to_string(first_pid) + ".";
  std::error_code ec;
  std::filesystem::directory_iterator it(parent, ec);
  const std::filesystem::directory_iterator end;
  while (!ec && it != end) {
    const std::string fname = it->path().filename().string();
    if (fname.starts_with(target_prefix)) {
      std::error_code rm_ec;
      std::filesystem::remove(it->path(), rm_ec);
    }
    it.increment(ec);
  }
}

bool Table::CompositeNonUniqueIndexWritesEnabled() {
  return g_composite_non_unique_index_writes.load(std::memory_order_acquire);
}

void Table::SetCompositeNonUniqueIndexWritesForTest(bool enabled) {
  g_composite_non_unique_index_writes.store(enabled, std::memory_order_release);
}

Encoder& operator<<(Encoder& e, const Table::IndexValueType& v) {
  e << v.pos << v.include;
  return e;
}

Decoder& operator>>(Decoder& d, Table::IndexValueType& t) {
  d >> t.pos >> t.include;
  return d;
}

void Table::NoteRowMutationEnd(Transaction& txn) const {
  if (incarnation_state_ != nullptr) {
    incarnation_state_->BumpLayoutGeneration();
    txn.AdvanceOwnLayoutGenerationCheck(incarnation_state_, 1);
  }
}

bool Table::RecordVectorDeltas(const Transaction& txn,
                               const RowPosition* positions, size_t count,
                               bool pre_end_bump) const {
  if (incarnation_state_ == nullptr || positions == nullptr || count == 0) {
    return false;
  }
  if (!incarnation_state_->HasVectorIndex() && vector_indexes_.empty()) {
    return false;
  }
  const uint64_t gen =
      incarnation_state_->LayoutGeneration() + (pre_end_bump ? 1ULL : 0ULL);
  const txn_id_t txn_id = txn.ID();
  for (size_t i = 0; i < count; ++i) {
    incarnation_state_->RecordVectorDelta(gen, positions[i].page_id,
                                          positions[i].slot, txn_id);
  }
  return true;
}

Status Table::CreateIndex(Transaction& txn, const IndexSchema& idx) {
  const auto out_of_range = [width = schema_.ColumnCount()](slot_t column) {
    return column >= width;
  };
  if (std::ranges::any_of(idx.key_, out_of_range)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "index key column out of range");
  }
  if (std::ranges::any_of(idx.include_, out_of_range)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "index INCLUDE column out of range");
  }
  ASSIGN_OR_RETURN(TableLease, lease, AcquireLease(txn.ID()));
  // A concurrent DML that commits while the build scan is running is not
  // visible to the scan's snapshot, so its rows would be missing from the new
  // index forever (and a UNIQUE index could accept their duplicate keys).
  // Bracket the build with the same layout-generation gate ANALYZE uses.
  const uint64_t generation = LayoutGeneration();
  if (txn.HasCommitsAfterSnapshot()) {
    // A concurrent commit published after this transaction's snapshot was
    // frozen may already be reflected in `generation`, so the build scan would
    // miss its rows while the post-scan and PreCommit generation checks pass.
    return StatusError(
        StatusCode::kConflicts,
        "table snapshot is stale due to concurrent commits while starting "
        "CREATE INDEX; retry");
  }
  page_id_t root_pid = 0;
  {
    ASSIGN_OR_RETURN(
        PageRef, root_page,
        txn.GetPageManager()->AllocateNewPage(txn, PageType::kRowPage));
    root_pid = root_page->PageID();
  }
  // Keep the new index off indexes_ until the build scan and generation check
  // succeed so concurrent readers never observe a half-built index.
  Index new_index(idx.name_, idx.key_, root_pid, idx.include_, idx.mode_);
  new_index.sc_.PopulateKeyCollations(schema_);
  const auto undo = [&] {
    const Status cleanup = LsmIndex(root_pid).Destroy(txn);
    if (cleanup != Status::kSuccess) {
      LOG(WARN) << "CreateIndex compensation failed: " << cleanup;
      txn.MarkFailed();
    }
  };

  std::map<std::string, std::vector<IndexValueType>> grouped_multi;
  size_t grouped_reserved_bytes = 0;
  bool streaming_multi = false;
  auto release_grouped_budget = [&] {
    if (grouped_reserved_bytes > 0) {
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kStorage,
                                            grouped_reserved_bytes);
      grouped_reserved_bytes = 0;
    }
  };
  struct GroupedBudgetGuard {
    decltype(release_grouped_budget)& fn;
    explicit GroupedBudgetGuard(decltype(release_grouped_budget)& f) : fn(f) {}
    GroupedBudgetGuard(const GroupedBudgetGuard&) = delete;
    GroupedBudgetGuard& operator=(const GroupedBudgetGuard&) = delete;
    GroupedBudgetGuard(GroupedBudgetGuard&&) = delete;
    GroupedBudgetGuard& operator=(GroupedBudgetGuard&&) = delete;
    ~GroupedBudgetGuard() { fn(); }
  } grouped_budget_guard(release_grouped_budget);
  auto flush_grouped_multi = [&]() -> Status {
    if (grouped_multi.empty()) {
      return Status::kSuccess;
    }
    auto index_write_guard = txn.AcquireIndexWriteGuard(root_pid);
    BPlusTree bpt(root_pid);
    for (const auto& [key, rps] : grouped_multi) {
      ASSIGN_OR_RETURN(std::string, encoded, TryEncode(rps));
      Status status = bpt.Insert(txn, key, encoded);
      if (status != Status::kSuccess) {
        return status;
      }
    }
    grouped_multi.clear();
    release_grouped_budget();
    return Status::kSuccess;
  };
  constexpr size_t kMaxGroupedMultiBytes = size_t{64} << 20;

  Iterator it = BeginFullScan(txn);
  while (it.IsValid()) {
    const Row row = *it;
    const bool key_has_null = std::ranges::any_of(
        new_index.sc_.key_,
        [&row](const slot_t key_column) { return row[key_column].IsNull(); });
    const bool use_composite = CompositeNonUniqueIndexWritesEnabled() &&
                               !new_index.RetainsDeletedEntries();
    if ((!new_index.IsUnique() || key_has_null) && !streaming_multi &&
        !use_composite) {
      std::vector<Value> include_values;
      include_values.reserve(new_index.sc_.include_.size());
      for (const slot_t& i : new_index.sc_.include_) {
        if (i >= row.values_.size()) {
          undo();
          return StatusError(StatusCode::kInvalidArgument,
                             "index INCLUDE column out of range");
        }
        include_values.push_back(row[i]);
      }
      std::string key = new_index.GenerateKey(row);
      if (key.size() > kMaxIndexKeyBytes) {
        undo();
        return StatusError(StatusCode::kTooBigData,
                           "index key exceeds maximum size");
      }
      const size_t est_bytes = key.size() + sizeof(IndexValueType) +
                               (include_values.size() * sizeof(Value)) + 64;
      const bool within_cap =
          grouped_reserved_bytes + est_bytes <= kMaxGroupedMultiBytes &&
          ProcessMemoryBudget::Global().TryReserve(MemoryPoolKind::kStorage,
                                                   est_bytes);
      if (within_cap) {
        grouped_reserved_bytes += est_bytes;
        grouped_multi[std::move(key)].push_back(
            IndexValueType{it.Position(), Row(std::move(include_values))});
        ++it;
        continue;
      }
      // Budget reached: flush buffered keys and stream remaining rows directly.
      Status flush_st = flush_grouped_multi();
      if (flush_st != Status::kSuccess) {
        undo();
        return flush_st;
      }
      streaming_multi = true;
    }
    Status status = IndexInsert(txn, new_index, row, it.Position());
    if (status != Status::kSuccess) {
      undo();
      return status;
    }
    ++it;
  }
  if (Status flush_st = flush_grouped_multi(); flush_st != Status::kSuccess) {
    undo();
    return flush_st;
  }
  if (const Status scan_status = it.GetStatus();
      scan_status != Status::kSuccess) {
    undo();
    return scan_status;
  }
  if (LayoutGeneration() != generation) {
    undo();
    // NOLINTNEXTLINE(modernize-return-braced-init-list) intentional pattern in
    // this code
    return {StatusCode::kConflicts,
            "table was modified while CREATE INDEX was scanning; retry"};
  }
  indexes_.push_back(std::move(new_index));
  // Extend the freshness bracket until PreCommit so a concurrent DML staged
  // between scan completion and DDL commit is also caught.
  txn.AddLayoutGenerationCheck(incarnation_state_, generation);
  return Status::kSuccess;
}

Status Table::CreateSearchIndex(Transaction& txn, const IndexSchema& idx) {
  if (idx.mode_ != IndexMode::kSearchBigram || idx.key_.size() != 1 ||
      !idx.include_.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "a search index covers exactly one column");
  }
  if (idx.key_[0] >= schema_.ColumnCount()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "search index column out of range");
  }
  if (schema_.GetColumn(idx.key_[0]).Type() != ValueType::kVarChar) {
    return StatusError(StatusCode::kInvalidArgument,
                       "a search index requires a STRING column");
  }
  const std::string lower_name = AsciiToLower(idx.name_);
  for (const Index& existing : indexes_) {
    if (AsciiToLower(existing.sc_.name_) == lower_name) {
      return StatusError(StatusCode::kAlreadyExists,
                         "index already exists: " + idx.name_);
    }
  }
  for (const Index& existing : search_indexes_) {
    if (AsciiToLower(existing.sc_.name_) == lower_name) {
      return StatusError(StatusCode::kAlreadyExists,
                         "index already exists: " + idx.name_);
    }
  }
  for (const VectorIndexEntry& existing : vector_indexes_) {
    if (AsciiToLower(existing.sc.name_) == lower_name) {
      return StatusError(StatusCode::kAlreadyExists,
                         "index already exists: " + idx.name_);
    }
  }
  ASSIGN_OR_RETURN(TableLease, lease, AcquireLease(txn.ID()));
  // Same freshness bracket as CreateIndex: a DML that commits while the
  // build scan runs is invisible to the scan, so its postings would be
  // missing forever.
  const uint64_t generation = LayoutGeneration();
  if (txn.HasCommitsAfterSnapshot()) {
    // A concurrent commit published after this transaction's snapshot was
    // frozen may already be reflected in `generation`, so the build scan would
    // miss its rows while the post-scan and PreCommit generation checks pass.
    return StatusError(
        StatusCode::kConflicts,
        "table snapshot is stale due to concurrent commits while starting "
        "CREATE INDEX; retry");
  }
  page_id_t root_pid = 0;
  {
    ASSIGN_OR_RETURN(
        PageRef, root_page,
        txn.GetPageManager()->AllocateNewPage(txn, PageType::kRowPage));
    root_pid = root_page->PageID();
  }
  Index new_index(idx.name_, idx.key_, root_pid, {}, IndexMode::kSearchBigram);
  const auto fail = [&](Status failure) -> Status {
    const Status cleanup = LsmIndex(root_pid).Destroy(txn);
    if (cleanup != Status::kSuccess) {
      LOG(WARN) << "CreateSearchIndex compensation failed: " << cleanup;
      txn.MarkFailed();
    }
    return failure;
  };
  Iterator it = BeginFullScan(txn);
  while (it.IsValid()) {
    const Row row = *it;
    const RowPosition pos = it.Position();
    Status status = Status::kSuccess;
    {
      auto index_write_guard = txn.AcquireIndexWriteGuard(root_pid);
      status = AddSearchPostings(txn, new_index, row, pos);
    }
    if (status != Status::kSuccess) {
      return fail(status);
    }
    ++it;
  }
  if (const Status scan_status = it.GetStatus();
      scan_status != Status::kSuccess) {
    return fail(scan_status);
  }
  if (LayoutGeneration() != generation) {
    // NOLINTNEXTLINE(modernize-return-braced-init-list) intentional pattern
    return fail({StatusCode::kConflicts,
                 "table was modified while CREATE SEARCH INDEX was scanning; "
                 "retry"});
  }
  search_indexes_.push_back(std::move(new_index));
  txn.AddLayoutGenerationCheck(incarnation_state_, generation);
  return Status::kSuccess;
}

const VectorIndexEntry* Table::FindVectorIndex(std::string_view name) const {
  const std::string target = AsciiToLower(name);
  for (const VectorIndexEntry& entry : vector_indexes_) {
    if (AsciiToLower(entry.sc.name_) == target) {
      return &entry;
    }
  }
  return nullptr;
}

const VectorIndexEntry* Table::FindVectorIndexForColumn(slot_t col) const {
  for (const VectorIndexEntry& entry : vector_indexes_) {
    if (entry.sc.key_.size() == 1 && entry.sc.key_[0] == col) {
      return &entry;
    }
  }
  return nullptr;
}

Status Table::CreateVectorIndex(Transaction& txn, const IndexSchema& idx,
                                const HnswParams& params) {
  if (idx.key_.size() != 1 || !idx.include_.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "a vector index covers exactly one column");
  }
  if (idx.key_[0] >= schema_.ColumnCount()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "vector index column out of range");
  }
  const Column& col = schema_.GetColumn(idx.key_[0]);
  if (!col.IsVector()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "a vector index requires a VECTOR column");
  }
  const std::string lower_name = AsciiToLower(idx.name_);
  for (const Index& existing : indexes_) {
    if (AsciiToLower(existing.sc_.name_) == lower_name) {
      return StatusError(StatusCode::kAlreadyExists,
                         "index already exists: " + idx.name_);
    }
  }
  for (const Index& existing : search_indexes_) {
    if (AsciiToLower(existing.sc_.name_) == lower_name) {
      return StatusError(StatusCode::kAlreadyExists,
                         "index already exists: " + idx.name_);
    }
  }
  for (const VectorIndexEntry& existing : vector_indexes_) {
    if (AsciiToLower(existing.sc.name_) == lower_name) {
      return StatusError(StatusCode::kAlreadyExists,
                         "index already exists: " + idx.name_);
    }
  }
  ASSIGN_OR_RETURN(TableLease, lease, AcquireLease(txn.ID()));
  if (incarnation_state_ != nullptr) {
    incarnation_state_->EnableVectorDeltaTracking();
    std::atomic_thread_fence(std::memory_order_seq_cst);
  }
  const uint64_t generation = LayoutGeneration();
  if (txn.HasCommitsAfterSnapshot()) {
    // A concurrent commit published after this transaction's snapshot was
    // frozen may already be reflected in `generation`, so the build scan would
    // miss its rows while the post-scan and PreCommit generation checks pass.
    return StatusError(
        StatusCode::kConflicts,
        "table snapshot is stale due to concurrent commits while starting "
        "CREATE INDEX; retry");
  }
  const slot_t col_slot = idx.key_[0];
  const uint16_t dim = col.VectorDimension();
  std::vector<std::pair<RowPosition, std::string>> rows;
  ProcessMemoryCharge rows_charge(MemoryPoolKind::kStorage);
  RETURN_IF_FAIL(
      ScanVectorRowsBudgeted(*this, txn, col_slot, &rows, &rows_charge));
  if (LayoutGeneration() != generation) {
    return StatusError(
        StatusCode::kConflicts,
        "table was modified while CREATE VECTOR INDEX was scanning; retry");
  }
  ASSIGN_OR_RETURN(std::shared_ptr<HnswIndex>, graph,
                   HnswIndex::Build(dim, rows, params));
  {
    std::vector<std::pair<RowPosition, std::string>>().swap(rows);
    rows_charge.ReleaseAll();
  }
  if (LayoutGeneration() != generation) {
    return StatusError(
        StatusCode::kConflicts,
        "table was modified while CREATE VECTOR INDEX was building; retry");
  }
  VectorIndexEntry entry{
      .sc = idx,
      .dim = dim,
      .params = params,
      .generation = generation,
      .graph = std::move(graph),
  };
  vector_indexes_.push_back(std::move(entry));
  // Extend the freshness bracket until PreCommit so a concurrent DML staged
  // between graph build and DDL commit is also caught.
  txn.AddLayoutGenerationCheck(incarnation_state_, generation);
  return Status::kSuccess;
}

StatusOr<std::vector<std::pair<Row, double>>> Table::VectorSearch(
    Transaction& txn, std::string_view index_name,
    std::string_view query_payload, size_t k, size_t ef_search,
    const std::function<bool(const Row&)>& predicate,
    HnswSearchStats* stats) const {
  const VectorIndexEntry* entry = FindVectorIndex(index_name);
  if (entry == nullptr) {
    return StatusError(StatusCode::kNotExists,
                       "vector index not found: " + std::string(index_name));
  }
  uint16_t query_dim = 0;
  RETURN_IF_FAIL(PeekVectorDimension(query_payload, &query_dim));
  if (query_dim != entry->dim) {
    return StatusError(StatusCode::kInvalidArgument,
                       "vector dimension mismatch: expected " +
                           std::to_string(entry->dim) + ", got " +
                           std::to_string(query_dim));
  }
  if (k == 0) {
    return std::vector<std::pair<Row, double>>{};
  }
  ASSIGN_OR_RETURN(TableLease, lease, AcquireLease(txn.ID()));
  const slot_t col_slot = entry->sc.key_[0];

  uint64_t built_generation = entry->generation;
  std::shared_ptr<const HnswIndex> graph = entry->graph;
  if (!graph && incarnation_state_ != nullptr) {
    uint64_t cached_generation = 0;
    graph = std::static_pointer_cast<const HnswIndex>(
        incarnation_state_->GetVectorIndexGraphRaw(entry->sc.name_,
                                                   &cached_generation));
    if (graph && cached_generation != 0) {
      built_generation = cached_generation;
    }
  }
  bool rebuilt_now = false;
  if (!graph) {
    const bool cache_eligible = incarnation_state_ != nullptr &&
                                txn.WriteSetEmpty() &&
                                !txn.HasCommitsAfterSnapshot();
    const auto build_local =
        [&](uint64_t* gen_out) -> StatusOr<std::shared_ptr<const HnswIndex>> {
      if (incarnation_state_ != nullptr) {
        incarnation_state_->EnableVectorDeltaTracking();
        std::atomic_thread_fence(std::memory_order_seq_cst);
      }
      const uint64_t rebuild_generation = LayoutGeneration();
      std::vector<std::pair<RowPosition, std::string>> rows;
      ProcessMemoryCharge rows_charge(MemoryPoolKind::kStorage);
      RETURN_IF_FAIL(
          ScanVectorRowsBudgeted(*this, txn, col_slot, &rows, &rows_charge));
      ASSIGN_OR_RETURN(std::shared_ptr<HnswIndex>, built,
                       HnswIndex::Build(entry->dim, rows, entry->params));
      {
        std::vector<std::pair<RowPosition, std::string>>().swap(rows);
        rows_charge.ReleaseAll();
      }
      *gen_out = rebuild_generation;
      return std::shared_ptr<const HnswIndex>(std::move(built));
    };

    if (!cache_eligible) {
      ASSIGN_OR_RETURN(std::shared_ptr<const HnswIndex>, local_graph,
                       build_local(&built_generation));
      graph = std::move(local_graph);
      rebuilt_now = true;
    } else {
      const std::string lower_name = AsciiToLower(entry->sc.name_);
      HnswSingleflightShard& shard =
          SingleflightShardFor(incarnation_state_.get(), lower_name);
      const std::string flight_key = std::to_string(reinterpret_cast<uintptr_t>(
                                         incarnation_state_.get())) +
                                     ":" + lower_name;

      while (!graph) {
        std::shared_ptr<HnswSingleflightEntry> active_flight;
        bool is_leader = false;
        {
          std::unique_lock lock(shard.mu);
          uint64_t cached_generation = 0;
          graph = std::static_pointer_cast<const HnswIndex>(
              incarnation_state_->GetVectorIndexGraphRaw(entry->sc.name_,
                                                         &cached_generation));
          if (graph) {
            if (cached_generation != 0) {
              built_generation = cached_generation;
            }
            break;
          }
          auto it = shard.entries.find(flight_key);
          if (it != shard.entries.end() && it->second != nullptr &&
              it->second->in_flight) {
            active_flight = it->second;
            const uint64_t wait_gen = LayoutGeneration();
            active_flight->cv.wait(lock,
                                   [&] { return !active_flight->in_flight; });
            graph = std::static_pointer_cast<const HnswIndex>(
                incarnation_state_->GetVectorIndexGraphRaw(entry->sc.name_,
                                                           &cached_generation));
            if (graph) {
              if (cached_generation != 0) {
                built_generation = cached_generation;
              }
              break;
            }
            if (active_flight->graph != nullptr &&
                active_flight->built_generation == wait_gen &&
                !txn.HasCommitsAfterSnapshot()) {
              graph = active_flight->graph;
              built_generation = active_flight->built_generation;
              break;
            }
            if (!active_flight->status.ok() &&
                active_flight->status.GetCode() != StatusCode::kConflicts) {
              return active_flight->status;
            }
            continue;
          }
          active_flight = std::make_shared<HnswSingleflightEntry>();
          shard.entries[flight_key] = active_flight;
          is_leader = true;
        }
        if (!is_leader) {
          continue;
        }
        struct FlightGuard {
          HnswSingleflightShard& shard;
          const std::string& key;
          std::shared_ptr<HnswSingleflightEntry> entry;
          ~FlightGuard() {
            std::scoped_lock lock(shard.mu);
            entry->in_flight = false;
            auto it = shard.entries.find(key);
            if (it != shard.entries.end() && it->second == entry) {
              shard.entries.erase(it);
            }
            entry->cv.notify_all();
          }
        } guard{shard, flight_key, active_flight};

        PersistedHnswAnchor anchor;
        if (TryFindPersistedHnswAnchor(incarnation_state_.get(), &anchor) &&
            LayoutGeneration() == anchor.initial_gen &&
            !txn.HasCommitsAfterSnapshot() && !txn.HasAnyPageVersionChains()) {
          const std::string sidecar_path =
              HnswSidecarPath(anchor.db_prefix, first_pid_, entry->sc.name_);
          StatusOr<std::shared_ptr<HnswIndex>> loaded = TryReadHnswSidecar(
              sidecar_path, entry->dim, entry->params, anchor.expected_wal_lsn);
          if (loaded.HasValue()) {
            incarnation_state_->EnableVectorDeltaTracking();
            std::atomic_thread_fence(std::memory_order_seq_cst);
            if (LayoutGeneration() == anchor.initial_gen &&
                !txn.HasCommitsAfterSnapshot() &&
                !txn.HasAnyPageVersionChains()) {
              graph = loaded.Value();
              built_generation = anchor.initial_gen;
              incarnation_state_->SetVectorIndexGraphRaw(entry->sc.name_, graph,
                                                         anchor.initial_gen);
              active_flight->graph = graph;
              active_flight->built_generation = anchor.initial_gen;
              break;
            }
          } else if (loaded.GetStatus().GetCode() ==
                     StatusCode::kMemoryLimitExceeded) {
            active_flight->status = loaded.GetStatus();
            return loaded.GetStatus();
          } else if (loaded.GetStatus() != Status::kNotExists &&
                     loaded.GetStatus().GetCode() != StatusCode::kConflicts) {
            LOG(WARN) << "VectorSearch: ignoring persisted HNSW sidecar "
                      << sidecar_path << ": "
                      << loaded.GetStatus().GetMessage();
          }
        }

        uint64_t rebuild_generation = 0;
        StatusOr<std::shared_ptr<const HnswIndex>> built_or =
            build_local(&rebuild_generation);
        if (!built_or.HasValue()) {
          active_flight->status = built_or.GetStatus();
          return built_or.GetStatus();
        }
        graph = built_or.MoveValue();
        built_generation = rebuild_generation;
        if (LayoutGeneration() == rebuild_generation &&
            !txn.HasCommitsAfterSnapshot()) {
          if (txn.HasAnyPageVersionChains()) {
            txn.SweepCommittedVersionChains();
          }
          if (!txn.HasAnyPageVersionChains() &&
              LayoutGeneration() == rebuild_generation &&
              !txn.HasCommitsAfterSnapshot()) {
            incarnation_state_->SetVectorIndexGraphRaw(entry->sc.name_, graph,
                                                       rebuild_generation);
          }
        }
        active_flight->graph = graph;
        active_flight->built_generation = rebuild_generation;
        rebuilt_now = true;
        break;
      }
    }
  }

  auto is_invisible_read_status = [&](const Status& st,
                                      RowPosition pos) -> bool {
    if (st == Status::kNotExists) {
      return true;
    }
    return st == Status::kConflicts && txn.GetPageManager() != nullptr &&
           txn.GetPageManager()->TailPageInvisibleToSnapshot(txn, first_pid_,
                                                             pos.page_id);
  };

  std::unordered_map<RowPosition, std::pair<Row, double>> candidate_cache;
  std::unordered_set<RowPosition> rejected_positions;
  Status read_error = Status::kSuccess;
  const auto is_visible = [&](RowPosition pos) -> bool {
    if (read_error != Status::kSuccess) {
      return false;
    }
    if (candidate_cache.contains(pos)) {
      return true;
    }
    if (rejected_positions.contains(pos)) {
      return false;
    }
    StatusOr<Row> row_or = Read(txn, pos);
    if (!row_or.HasValue()) {
      if (!is_invisible_read_status(row_or.GetStatus(), pos)) {
        read_error = row_or.GetStatus();
      }
      rejected_positions.insert(pos);
      return false;
    }
    Row& row = row_or.Value();
    if (col_slot >= row.values_.size() || row[col_slot].IsNull() ||
        !row[col_slot].IsVector()) {
      rejected_positions.insert(pos);
      return false;
    }
    if (predicate && !predicate(row)) {
      rejected_positions.insert(pos);
      return false;
    }
    StatusOr<double> dist_or =
        VectorCosineDistance(row[col_slot].value.varchar_value, query_payload);
    if (!dist_or.HasValue()) {
      read_error = dist_or.GetStatus();
      rejected_positions.insert(pos);
      return false;
    }
    if (std::isnan(dist_or.Value())) {
      rejected_positions.insert(pos);
      return false;
    }
    candidate_cache.emplace(pos,
                            std::make_pair(std::move(row), dist_or.Value()));
    return true;
  };

  std::vector<HnswHit> hits;
  const size_t graph_k = std::min(k, graph->NodeCount());
  const size_t graph_ef = std::min(ef_search, graph->NodeCount());
  RETURN_IF_FAIL(graph->Search(query_payload, graph_k, graph_ef, is_visible,
                               &hits, stats));
  RETURN_IF_FAIL(read_error);

  struct RankedCandidate {
    RowPosition pos;
    Row row;
    double distance{0.0};
  };
  const auto better = [](const RankedCandidate& a, const RankedCandidate& b) {
    if (a.distance != b.distance) {
      return a.distance < b.distance;
    }
    if (a.pos.page_id != b.pos.page_id) {
      return a.pos.page_id < b.pos.page_id;
    }
    return a.pos.slot < b.pos.slot;
  };
  std::vector<RankedCandidate> top_k;
  top_k.reserve(std::min(k, hits.size()));
  std::unordered_set<RowPosition> seen_positions;
  seen_positions.reserve(hits.size());
  const auto push_candidate = [&](RowPosition pos, Row row, double dist) {
    if (!seen_positions.insert(pos).second) {
      return;
    }
    RankedCandidate cand{.pos = pos, .row = std::move(row), .distance = dist};
    if (top_k.size() < k) {
      top_k.push_back(std::move(cand));
      std::push_heap(top_k.begin(), top_k.end(), better);
    } else if (better(cand, top_k.front())) {
      std::pop_heap(top_k.begin(), top_k.end(), better);
      top_k.back() = std::move(cand);
      std::push_heap(top_k.begin(), top_k.end(), better);
    }
  };
  for (const HnswHit& hit : hits) {
    auto it = candidate_cache.find(hit.pos);
    if (it != candidate_cache.end()) {
      push_candidate(hit.pos, std::move(it->second.first), it->second.second);
    }
  }

  // Cover delta rows inserted/updated since the graph generation was built,
  // or uncommitted writes in the current transaction.
  const bool need_delta_scan =
      !rebuilt_now &&
      (LayoutGeneration() != built_generation || !txn.WriteSetEmpty());
  if (need_delta_scan) {
    const txn_id_t viewer_txn_id = txn.WriteSetEmpty() ? 0 : txn.ID();
    std::vector<std::pair<page_id_t, slot_t>> delta_positions;
    const bool delta_ok =
        incarnation_state_ != nullptr &&
        incarnation_state_->CollectVectorDeltas(
            built_generation, &delta_positions, viewer_txn_id);
    if (delta_ok) {
      for (const auto& [page_id, slot] : delta_positions) {
        const RowPosition pos(page_id, slot);
        if (seen_positions.contains(pos) || rejected_positions.contains(pos)) {
          continue;
        }
        if (stats != nullptr) {
          ++stats->delta_rows_scanned;
        }
        auto cached_it = candidate_cache.find(pos);
        if (cached_it != candidate_cache.end()) {
          push_candidate(pos, std::move(cached_it->second.first),
                         cached_it->second.second);
          continue;
        }
        StatusOr<Row> row_or = Read(txn, pos);
        if (!row_or.HasValue()) {
          if (is_invisible_read_status(row_or.GetStatus(), pos)) {
            rejected_positions.insert(pos);
            continue;
          }
          return row_or.GetStatus();
        }
        Row row = row_or.MoveValue();
        if (col_slot >= row.values_.size() || row[col_slot].IsNull() ||
            !row[col_slot].IsVector() || (predicate && !predicate(row))) {
          rejected_positions.insert(pos);
          continue;
        }
        if (stats != nullptr) {
          ++stats->distance_computations;
        }
        StatusOr<double> dist_or = VectorCosineDistance(
            row[col_slot].value.varchar_value, query_payload);
        if (!dist_or.HasValue()) {
          return dist_or.GetStatus();
        }
        if (!std::isnan(dist_or.Value())) {
          push_candidate(pos, std::move(row), dist_or.Value());
        }
      }
    } else {
      if (stats != nullptr) {
        stats->used_full_scan_fallback = true;
      }
      const bool check_rewritten = RowsRewrittenInPlace();
      Iterator it = BeginFullScan(txn);
      while (it.IsValid()) {
        const RowPosition pos = it.Position();
        if (!seen_positions.contains(pos) &&
            !rejected_positions.contains(pos) &&
            (check_rewritten || !graph->ContainsPosition(pos))) {
          if (stats != nullptr) {
            ++stats->delta_rows_scanned;
          }
          auto cached_it = candidate_cache.find(pos);
          if (cached_it != candidate_cache.end()) {
            push_candidate(pos, std::move(cached_it->second.first),
                           cached_it->second.second);
          } else {
            const Row& row = *it;
            if (col_slot < row.values_.size() && !row[col_slot].IsNull() &&
                row[col_slot].IsVector() && (!predicate || predicate(row))) {
              if (stats != nullptr) {
                ++stats->distance_computations;
              }
              StatusOr<double> dist_or = VectorCosineDistance(
                  row[col_slot].value.varchar_value, query_payload);
              if (!dist_or.HasValue()) {
                return dist_or.GetStatus();
              }
              if (!std::isnan(dist_or.Value())) {
                push_candidate(pos, row, dist_or.Value());
              }
            }
          }
        }
        ++it;
      }
      RETURN_IF_FAIL(it.GetStatus());
    }
  }

  std::sort_heap(top_k.begin(), top_k.end(), better);
  std::vector<std::pair<Row, double>> result;
  result.reserve(top_k.size());
  for (auto& cand : top_k) {
    result.emplace_back(std::move(cand.row), cand.distance);
  }
  return result;
}

namespace {
thread_local SplitVectorScanStats last_split_vector_scan_stats_{};
}  // namespace

SplitVectorScanStats Table::LastSplitVectorScanStats() {
  return last_split_vector_scan_stats_;
}

void Table::ResetLastSplitVectorScanStats() {
  last_split_vector_scan_stats_ = SplitVectorScanStats{};
}

StatusOr<bool> Table::TrySplitVectorRangeScan(
    Transaction& txn, slot_t col_idx, std::span<const float> query,
    double threshold, bool strict_less, std::vector<Row>* matched_rows,
    SplitVectorScanStats* stats) const {
  if (matched_rows == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "matched_rows must not be null");
  }
  matched_rows->clear();
  if (col_idx >= schema_.ColumnCount() ||
      !schema_.GetColumn(col_idx).IsVector()) {
    return false;
  }
  if (incarnation_state_ == nullptr) {
    return false;
  }
  const std::string prefix = incarnation_state_->SplitVectorPrefix();
  if (prefix.empty()) {
    return false;
  }
  const uint64_t built_gen = incarnation_state_->SplitVectorBuiltGen();
  if (built_gen == std::numeric_limits<uint64_t>::max() ||
      incarnation_state_->LayoutGeneration() != built_gen ||
      incarnation_state_->RowsRewrittenInPlace() || !txn.WriteSetEmpty()) {
    return false;
  }
  const uint16_t expected_dim = schema_.GetColumn(col_idx).VectorDimension();
  if (query.size() != expected_dim) {
    return false;
  }
  const auto disable_fast_path = [&](const std::string& reason) {
    LOG(WARN) << "TrySplitVectorRangeScan: " << reason
              << "; falling back to exact scan";
    incarnation_state_->SetSplitVectorBuiltGen(
        std::numeric_limits<uint64_t>::max());
    incarnation_state_->SetSplitVectorReaderRaw(static_cast<uint32_t>(col_idx),
                                                nullptr);
  };
  ASSIGN_OR_RETURN(TableLease, lease, AcquireLease(txn.ID()));
  std::shared_ptr<const SplitVectorFileReader> reader =
      std::static_pointer_cast<const SplitVectorFileReader>(
          incarnation_state_->GetSplitVectorReaderRaw(
              static_cast<uint32_t>(col_idx)));
  if (!reader) {
    const std::string path = prefix + std::to_string(col_idx);
    StatusOr<SplitVectorFileReader> opened = SplitVectorFileReader::Open(path);
    if (!opened.HasValue()) {
      if (opened.GetStatus() != Status::kNotExists) {
        disable_fast_path("failed to open split vector file " + path + " (" +
                          std::string(opened.GetStatus().GetMessage()) + ")");
      }
      return false;
    }
    if (opened.Value().Dimension() != expected_dim) {
      disable_fast_path("split vector file " + path + " dimension mismatch (" +
                        std::to_string(opened.Value().Dimension()) +
                        " != " + std::to_string(expected_dim) + ")");
      return false;
    }
    reader = std::make_shared<SplitVectorFileReader>(opened.MoveValue());
    incarnation_state_->SetSplitVectorReaderRaw(static_cast<uint32_t>(col_idx),
                                                reader);
  } else if (reader->Dimension() != expected_dim) {
    disable_fast_path("cached split vector reader dimension mismatch (" +
                      std::to_string(reader->Dimension()) +
                      " != " + std::to_string(expected_dim) + ")");
    return false;
  }
  std::vector<std::pair<uint64_t, uint32_t>> matched_keys;
  SplitVectorScanStats local_stats{};
  if (const Status filter_st = reader->FilterRange(
          query, threshold, strict_less, &matched_keys, &local_stats);
      !filter_st.ok()) {
    if (filter_st == Status::kCorrupt || filter_st == Status::kIOError) {
      disable_fast_path("split vector filter failed (" +
                        std::string(filter_st.GetMessage()) + ")");
    }
    return false;
  }
  if (incarnation_state_->LayoutGeneration() != built_gen ||
      incarnation_state_->RowsRewrittenInPlace()) {
    matched_rows->clear();
    return false;
  }
  matched_rows->reserve(matched_keys.size());
  for (const auto& [page_id, slot] : matched_keys) {
    const RowPosition pos(static_cast<page_id_t>(page_id),
                          static_cast<slot_t>(slot));
    StatusOr<Row> row_or = Read(txn, pos);
    if (!row_or.HasValue()) {
      if (row_or.GetStatus() == Status::kNotExists) {
        if (incarnation_state_->LayoutGeneration() != built_gen ||
            incarnation_state_->RowsRewrittenInPlace()) {
          matched_rows->clear();
          return false;
        }
        continue;
      }
      matched_rows->clear();
      return row_or.GetStatus();
    }
    matched_rows->push_back(row_or.MoveValue());
  }
  if (incarnation_state_->LayoutGeneration() != built_gen ||
      incarnation_state_->RowsRewrittenInPlace()) {
    matched_rows->clear();
    return false;
  }
  last_split_vector_scan_stats_ = local_stats;
  if (stats != nullptr) {
    *stats = local_stats;
  }
  return true;
}

namespace {
// Canonicalize INT64 signedness tags and NUMERIC cells on write so heap rows
// and index keys agree with the table schema (matching Row::TryDeserialize).
const Row* CanonicalizeIntSignForSchema(const Schema& schema, const Row* row,
                                        Row* scratch) {
  bool mismatch = false;
  for (slot_t i = 0; i < schema.ColumnCount() && i < row->values_.size(); ++i) {
    const Column& col = schema.GetColumn(i);
    if (col.Type() == ValueType::kInt64 && !(*row)[i].IsNull() &&
        (*row)[i].IsUnsigned() != col.IsUnsigned()) {
      mismatch = true;
      break;
    }
    if (col.Type() == ValueType::kNumeric && !(*row)[i].IsNull() &&
        (*row)[i].type != ValueType::kNumeric) {
      mismatch = true;
      break;
    }
  }
  if (!mismatch) {
    return row;
  }
  *scratch = *row;
  for (slot_t i = 0; i < schema.ColumnCount() && i < scratch->values_.size();
       ++i) {
    const Column& col = schema.GetColumn(i);
    if (col.Type() == ValueType::kInt64 && !(*scratch)[i].IsNull()) {
      if (col.IsUnsigned()) {
        scratch->values_[i].SetUnsigned();
      } else {
        scratch->values_[i].SetCollation(0);
      }
    } else if (col.Type() == ValueType::kNumeric && !(*scratch)[i].IsNull() &&
               (*scratch)[i].type != ValueType::kNumeric) {
      Value coerced = scratch->values_[i];
      if (col.ValidateAndCoerceValue(&coerced) == Status::kSuccess) {
        scratch->values_[i] = std::move(coerced);
      }
    }
  }
  return scratch;
}

bool IsOutOfLineCandidateColumn(const Column& col, const Value& val) noexcept {
  if (val.IsNull()) {
    return false;
  }
  if (col.Type() == ValueType::kBytes) {
    return val.type == ValueType::kBytes && !val.value.varchar_value.empty();
  }
  if (col.Type() == ValueType::kVarChar && !col.IsInterval()) {
    return val.type == ValueType::kVarChar && !val.IsInterval() &&
           !val.value.varchar_value.empty();
  }
  return false;
}

// Decides which BYTES/VARCHAR columns go out-of-line according to
// docs/out_of_line_storage.md:
//   1. Any eligible column > kOutOfLineInlineMaxBytes (65,535 B) is placed
//      out-of-line unconditionally.
//   2. While the serialized row exceeds the empty RowPage budget
//      (RowPage::kBlockBudgetBytes - RowPage::kSlotEntryBytes), spill the
//      remaining eligible column with the largest net byte savings
//      (tie-breaking by lowest column slot).
//   3. If still over budget, return kTooBigData before writing any blobs.
//   4. On UPDATE, unchanged out-of-line columns reuse their existing
//      OutOfLineValueId without writing new chunks or WAL records.
Status SerializeRowWithOutOfLinePlacement(
    Transaction& txn, const Schema& schema, const Row& row,
    const std::vector<OutOfLineRef>* reuse_refs, const Row* before_row,
    std::string* out_image) {
  constexpr size_t kEmptyBlockRowBudget =
      RowPage::kBlockBudgetBytes - RowPage::kSlotEntryBytes;

  std::vector<slot_t> chosen;
  std::vector<std::pair<size_t, slot_t>> spillable;  // (value_len, col_slot)
  for (slot_t i = 0; i < schema.ColumnCount() && i < row.values_.size(); ++i) {
    if (!IsOutOfLineCandidateColumn(schema.GetColumn(i), row[i])) {
      continue;
    }
    const size_t len = row[i].value.varchar_value.size();
    if (len > kOutOfLineInlineMaxBytes) {
      chosen.push_back(i);
    } else if (len + sizeof(bin_size_t) > OutOfLineRef::kWireBytes) {
      spillable.emplace_back(len, i);
    }
  }

  auto build_placeholder_refs = [&]() {
    std::ranges::sort(chosen);
    std::vector<OutOfLineRef> placeholders;
    placeholders.reserve(chosen.size());
    for (const slot_t col : chosen) {
      OutOfLineRef r;
      r.column = col;
      r.logical_length = row[col].value.varchar_value.size();
      placeholders.push_back(r);
    }
    return placeholders;
  };

  size_t cur_size = row.SizeWithOutOfLine(build_placeholder_refs());
  if (cur_size > kEmptyBlockRowBudget && !spillable.empty()) {
    // Largest byte savings first; tie-break by ascending column slot.
    std::ranges::sort(spillable, [](const auto& a, const auto& b) {
      if (a.first != b.first) {
        return a.first > b.first;
      }
      return a.second < b.second;
    });
    for (const auto& [len, col] : spillable) {
      if (cur_size <= kEmptyBlockRowBudget) {
        break;
      }
      chosen.push_back(col);
      cur_size = row.SizeWithOutOfLine(build_placeholder_refs());
    }
  }

  if (cur_size > kEmptyBlockRowBudget) {
    return StatusError(StatusCode::kTooBigData,
                       "row exceeds empty block budget even with out-of-line "
                       "placement");
  }

  if (chosen.empty()) {
    RETURN_IF_FAIL(row.CheckSerializable());
    out_image->assign(row.Size(), '\0');
    row.Serialize(out_image->data());
    return Status::kSuccess;
  }

  std::ranges::sort(chosen);
  std::vector<OutOfLineRef> refs;
  refs.reserve(chosen.size());
  for (const slot_t col : chosen) {
    const std::string_view payload = row[col].value.varchar_value;
    bool reused = false;
    if (reuse_refs != nullptr && before_row != nullptr &&
        col < before_row->values_.size() && (*before_row)[col] == row[col]) {
      for (const OutOfLineRef& prev : *reuse_refs) {
        if (prev.column == col && prev.logical_length == payload.size()) {
          refs.push_back(prev);
          reused = true;
          break;
        }
      }
    }
    if (!reused) {
      ASSIGN_OR_RETURN(OutOfLineValueId, id, txn.WriteOutOfLineValue(payload));
      refs.push_back(OutOfLineRef{
          .column = col,
          .id = id,
          .logical_length = payload.size(),
      });
    }
  }
  out_image->assign(row.SizeWithOutOfLine(refs), '\0');
  row.SerializeWithOutOfLine(refs, out_image->data());
  return Status::kSuccess;
}

// Best-effort compensations run after the primary failure is already decided;
// their own failures must stay observable instead of vanishing into
// std::ignore, or heap/index divergence goes undiagnosed.
void LogCompensationFailure(Transaction& txn, std::string_view operation,
                            const Status& status) {
  if (status != Status::kSuccess) {
    LOG(WARN) << "Table compensation " << operation << " failed: " << status;
    txn.MarkFailed();
  }
}
}  // namespace

Status Table::CheckRowConstraints(const Row& row) const {
  if (row.values_.size() != schema_.ColumnCount()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "row column count does not match table schema");
  }
  for (slot_t i = 0; i < schema_.ColumnCount(); ++i) {
    const Column& col = schema_.GetColumn(i);
    if (!row[i].IsNull()) {
      if (col.IsVector()) {
        if (!row[i].IsVector()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "VECTOR column requires a VECTOR value");
        }
        uint16_t dim = 0;
        RETURN_IF_FAIL(PeekVectorDimension(row[i].value.varchar_value, &dim));
        if (dim != col.VectorDimension()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "vector dimension mismatch for column " +
                                 col.Name().name + ": expected " +
                                 std::to_string(col.VectorDimension()) +
                                 ", got " + std::to_string(dim));
        }
      } else if (col.Type() == ValueType::kBytes) {
        if (row[i].type != ValueType::kBytes) {
          return StatusError(StatusCode::kInvalidArgument,
                             "BYTES column requires a BYTES value");
        }
        if (row[i].IsVector()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "BYTES column cannot accept a VECTOR value");
        }
      }
      if (col.Type() == ValueType::kVarChar &&
          row[i].type == ValueType::kBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "STRING column cannot accept a BYTES value");
      }
      if (col.Type() == ValueType::kVarChar &&
          row[i].type == ValueType::kVarChar &&
          !IsValidUtf8Text(row[i].value.varchar_value)) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "invalid UTF-8 string for column " + col.Name().name);
      }
    }
    if (!row[i].IsNull() && col.IsInterval() != row[i].IsInterval()) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "INTERVAL assignment requires an explicit matching type");
    }
    if (!schema_.GetColumn(i).IntegerValueFits(row[i])) {
      return StatusError(StatusCode::kInvalidArgument,
                         "assignment out of range for column " +
                             schema_.GetColumn(i).Name().name);
    }
    if (schema_.GetColumn(i).IsNotNull() && row[i].IsNull()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "NULL value in non-nullable column " +
                             std::string(schema_.GetColumn(i).Name().name));
    }
  }
  return Status::kSuccess;
}

Status Table::LinkReservedTableTail(Transaction& txn, page_id_t predecessor_pid,
                                    PageRef& successor,
                                    bool best_effort) const {
  PageManager* const page_manager = txn.GetPageManager();
  const page_id_t successor_pid = successor->PageID();
  Status reserved = page_manager->LinkReservedTableTail(
      txn.ID(), first_pid_, predecessor_pid, successor_pid);
  if (reserved != Status::kSuccess) {
    if (best_effort) {
      // A best-effort tail preallocation does not fail the transaction on
      // link contention, so destroy the unlinked RowPage immediately instead
      // of stranding it as an orphaned page on commit.
      Page* dead_page = &*successor;
      successor.PageReleaseLatch();
      const Status destroy_status = page_manager->DestroyPage(txn, dead_page);
      successor.PageUnlock();
      LogCompensationFailure(txn, "tail-prealloc DestroyPage", destroy_status);
      return destroy_status == Status::kSuccess ? reserved : destroy_status;
    }
    successor.PageUnlock();
    txn.MarkFailed();
    return reserved;
  }
  Status previous = successor->SetPrevPage(txn, predecessor_pid);
  successor.PageUnlock();
  if (previous != Status::kSuccess) {
    txn.MarkFailed();
    return previous;
  }
  StatusOr<PageRef> pred_result = page_manager->GetPage(predecessor_pid);
  if (!pred_result.HasValue()) {
    txn.MarkFailed();
    return pred_result.GetStatus();
  }
  PageRef predecessor = pred_result.MoveValue();
  if (predecessor.IsNull()) {
    txn.MarkFailed();
    return StatusError(StatusCode::kCorrupt,
                       "table tail predecessor page is unreadable: " +
                           std::to_string(predecessor_pid));
  }
  Status next = predecessor->SetNextPage(txn, successor_pid);
  predecessor.PageUnlock();
  if (next != Status::kSuccess) {
    txn.MarkFailed();
    return next;
  }
  return Status::kSuccess;
}

void Table::NoteRowMutationStart(Transaction& txn,
                                 bool rewrites_in_place) const {
  if (incarnation_state_ == nullptr) {
    return;
  }
  incarnation_state_->BumpLayoutGeneration();
  txn.AdvanceOwnLayoutGenerationCheck(incarnation_state_, 1);
  txn.NoteMutatedTableIncarnation(incarnation_state_);
  if (rewrites_in_place) {
    incarnation_state_->LatchRowRewrite();
  }
}

StatusOr<RowPosition> Table::Insert(Transaction& txn, const Row& input_row) {
  // Opening the generation window first (and closing it on every exit below)
  // is what makes a concurrent ANALYZE unable to certify the chain: the row
  // this call appends may commit after the ANALYZE's snapshot yet still be
  // visible to a later reader.
  RowMutationScope mutation(*this, txn, /*rewrites_in_place=*/false);
  ASSIGN_OR_RETURN(TableLease, lease, AcquireLease(txn.ID()));
  PageManager* const page_manager = txn.GetPageManager();
  RETURN_IF_FAIL(CheckRowConstraints(input_row));
  RETURN_IF_FAIL(input_row.CheckLogicalSerializable(schema_));
  Row canonical_buf;
  const Row& row =
      *CanonicalizeIntSignForSchema(schema_, &input_row, &canonical_buf);
  std::string serialized_row;
  RETURN_IF_FAIL(SerializeRowWithOutOfLinePlacement(txn, schema_, row, nullptr,
                                                    nullptr, &serialized_row));
  const page_id_t cached_tail =
      page_manager->GetTableTailFor(txn.ID(), first_pid_, last_pid_);
  ASSIGN_OR_RETURN(PageRef, ref, page_manager->GetPage(cached_tail));
  if (ref.IsNull() && cached_tail != first_pid_) {
    // The tail cache can outrun reality: it is seeded from the catalog's
    // DDL-persisted hint, and a healer may have published a page id whose
    // allocation an abort later undid. GetPage answers such an id with an
    // empty PageRef; restart the walk at the chain head, whose live links
    // lead back to the real tail (or to a clean grow-from-scratch below).
    LOG(ERROR) << "table " << schema_.Name() << " tail page " << cached_tail
               << " is unreadable; falling back to the chain head";
    ASSIGN_OR_RETURN(PageRef, head, page_manager->GetPage(first_pid_));
    ref = std::move(head);
  }
  if (ref.IsNull()) {
    return StatusError(StatusCode::kCorrupt, "table head page is unreadable: " +
                                                 std::to_string(first_pid_));
  }
  txn.DebugSetPhase("rowpage-insert");
  StatusOr<slot_t> pos = ref->Insert(txn, serialized_row);
  txn.DebugSetPhase(nullptr);
  RowPosition rp;
  bool check_prealloc = false;
  if (pos.HasValue()) {
    rp.page_id = ref->PageID();
    rp.slot = pos.Value();
    check_prealloc = true;
  } else if (pos.GetStatus() == Status::kNoSpace) {
    constexpr int kMaxUnreadableRetries = 250;
    int unreadable_retries = 0;
    for (;;) {
      const page_id_t predecessor = ref->PageID();
      const page_id_t next = ref->body.row_page.next_page_id_;
      if (next != 0) {
        const Status visible =
            page_manager->CheckTableTailPage(txn.ID(), first_pid_, next);
        if (visible == Status::kSuccess) {
          // Heal the tail cache while walking committed links: the cache is
          // seeded from the catalog's `last_pid_` hint, which only DDL
          // persists, so after a restart it is arbitrarily stale and
          // ReserveTableTail's expected-match guard below would reject every
          // growth attempt (kConflicts) for the life of the process.
          page_manager->AdvanceTableTail(first_pid_, predecessor, next);
          ref.PageUnlock();
          ASSIGN_OR_RETURN(PageRef, next_page, page_manager->GetPage(next));
          if (next_page.IsNull()) {
            // The link this walk followed outran a later abort: the growth
            // that installed it lost its transaction, and its undo -- which
            // needs this page's latch -- is still pending. Yield the latch
            // and give the undo a real chance to land before re-reading.
            if (++unreadable_retries > kMaxUnreadableRetries) {
              return StatusError(
                  StatusCode::kCorrupt,
                  "table chain page is unreadable: " + std::to_string(next));
            }
            LOG(ERROR) << "table " << schema_.Name() << " chain page " << next
                       << " is unreadable; waiting for its undo";
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
            ASSIGN_OR_RETURN(PageRef, walk_retry,
                             page_manager->GetPage(predecessor));
            if (walk_retry.IsNull() && predecessor != first_pid_) {
              ASSIGN_OR_RETURN(PageRef, head,
                               page_manager->GetPage(first_pid_));
              walk_retry = std::move(head);
            }
            if (walk_retry.IsNull() ||
                walk_retry->Type() != PageType::kRowPage) {
              return StatusError(StatusCode::kCorrupt,
                                 "table predecessor page is unreadable: " +
                                     std::to_string(predecessor));
            }
            ref = std::move(walk_retry);
            continue;
          }
          unreadable_retries = 0;
          ref = std::move(next_page);
          StatusOr<slot_t> next_pos = ref->Insert(txn, serialized_row);
          if (next_pos.GetStatus() == Status::kSuccess) {
            rp.page_id = ref->PageID();
            rp.slot = next_pos.Value();
            check_prealloc = true;
            break;
          }
          if (next_pos.GetStatus() != Status::kNoSpace) {
            ref.PageUnlock();
            return next_pos.GetStatus();
          }
          continue;
        }
        ref.PageUnlock();
        RETURN_IF_FAIL(
            page_manager->WaitForTableTailPage(txn, first_pid_, next));
        ASSIGN_OR_RETURN(PageRef, retry, page_manager->GetPage(predecessor));
        if (retry.IsNull()) {
          ASSIGN_OR_RETURN(PageRef, head, page_manager->GetPage(first_pid_));
          retry = std::move(head);
        }
        if (retry.IsNull()) {
          return StatusError(
              StatusCode::kCorrupt,
              "table head page is unreadable: " + std::to_string(first_pid_));
        }
        ref = std::move(retry);
        continue;
      }

      ref.PageUnlock();
      const Status reserved =
          page_manager->ReserveTableTail(txn, first_pid_, predecessor);
      if (reserved == Status::kConflicts && reserved.GetMessage().empty()) {
        // A concurrent growth linked and published a successor between this
        // walk's kNoSpace read and the claim, so the expected predecessor is
        // stale. That is a "retry the walk" answer, not a failed append:
        // re-lock the page and follow the chain (the 5s-wait timeout below
        // carries a message and stays a hard failure).
        ASSIGN_OR_RETURN(PageRef, retry, page_manager->GetPage(predecessor));
        if (retry.IsNull()) {
          ASSIGN_OR_RETURN(PageRef, head, page_manager->GetPage(first_pid_));
          retry = std::move(head);
        }
        if (retry.IsNull()) {
          return StatusError(
              StatusCode::kCorrupt,
              "table head page is unreadable: " + std::to_string(first_pid_));
        }
        ref = std::move(retry);
        continue;
      }
      RETURN_IF_FAIL(reserved);
      StatusOr<PageRef> retry_result = page_manager->GetPage(predecessor);
      if (!retry_result.HasValue()) {
        page_manager->CancelTableTailReservation(txn.ID(), first_pid_);
        return retry_result.GetStatus();
      }
      if (retry_result.Value().IsNull()) {
        page_manager->CancelTableTailReservation(txn.ID(), first_pid_);
        ASSIGN_OR_RETURN(PageRef, head, page_manager->GetPage(first_pid_));
        if (head.IsNull()) {
          return StatusError(
              StatusCode::kCorrupt,
              "table head page is unreadable: " + std::to_string(first_pid_));
        }
        ref = std::move(head);
        continue;
      }
      ref = retry_result.MoveValue();
      if (ref->body.row_page.next_page_id_ != 0) {
        page_manager->CancelTableTailReservation(txn.ID(), first_pid_);
        continue;
      }
      // Release the landing page latch before AllocateNewPage: blocks_mu_
      // precedes PageRef latches in docs/lock_order.md. The table-tail
      // reservation keeps predecessor's tail position exclusive until linked.
      ref.PageUnlock();
      StatusOr<PageRef> new_page_result =
          page_manager->AllocateNewPage(txn, PageType::kRowPage);
      if (!new_page_result.HasValue()) {
        page_manager->CancelTableTailReservation(txn.ID(), first_pid_);
        return new_page_result.GetStatus();
      }
      PageRef new_page = new_page_result.MoveValue();
      StatusOr<slot_t> new_pos = new_page->Insert(txn, serialized_row);
      if (!new_pos.HasValue()) {
        Page* dead_page = &*new_page;
        new_page.PageReleaseLatch();
        const Status destroy_status = page_manager->DestroyPage(txn, dead_page);
        LogCompensationFailure(txn, "insert-grow DestroyPage", destroy_status);
        page_manager->CancelTableTailReservation(txn.ID(), first_pid_);
        return new_pos.GetStatus();
      }
      rp.page_id = new_page->PageID();
      rp.slot = new_pos.Value();
      const Status link_status =
          LinkReservedTableTail(txn, predecessor, new_page);
      if (link_status != Status::kSuccess) {
        // The reservation is still ours when the link was refused; dropping
        // it here keeps other appenders from parking on a tail that will
        // never be published by this failed transaction.
        page_manager->CancelTableTailReservation(txn.ID(), first_pid_);
        return link_status;
      }
      break;
    }
  } else {
    return pos.GetStatus();
  }
  // Release the latch early: the index updates below re-enter row pages via
  // GetPage(), and preallocation below calls AllocateNewPage() which takes
  // blocks_mu_ (docs/lock_order.md: never hold a PageRef latch across
  // blocks_mu_). PageRef::PageUnlock is idempotent, so the destructor stays
  // safe.
  //
  // Phase1-4 hotspot spread: when the landing page is nearly full and still
  // the chain tail, pre-link an empty successor after releasing its latch.
  // TryReserveTableTail serializes concurrent appenders so whoever runs
  // second gets kConflicts and skips.
  const bool should_prealloc =
      check_prealloc && ref->body.row_page.ShouldPreallocateNextBlock() &&
      ref->body.row_page.next_page_id_ == 0;
  const page_id_t prealloc_predecessor = should_prealloc ? ref->PageID() : 0;
  ref.PageUnlock();
  if (should_prealloc) {
    // Preallocating the next tail page is a best-effort hotspot-spread
    // optimization after the heap insert has already succeeded. Never fail the
    // insert or poison the transaction on non-fatal reservation/allocation/link
    // errors; only propagate if the underlying operation already fatally marked
    // the transaction failed (e.g. a WAL write failure).
    const Status claim = page_manager->TryReserveTableTail(
        txn.ID(), first_pid_, prealloc_predecessor);
    if (claim != Status::kSuccess) {
      if (claim != Status::kConflicts) {
        LOG(WARN) << "best-effort tail preallocation reservation failed: "
                  << claim;
      }
    } else {
      StatusOr<PageRef> successor_result =
          page_manager->AllocateNewPage(txn, PageType::kRowPage);
      if (!successor_result.HasValue()) {
        page_manager->CancelTableTailReservation(txn.ID(), first_pid_);
        if (txn.IsFailed()) {
          LOG(ERROR) << "failed to allocate new tail page: "
                     << successor_result.GetStatus();
          return successor_result.GetStatus();
        }
        LOG(WARN) << "best-effort tail preallocation skipped: "
                  << successor_result.GetStatus();
      } else {
        PageRef successor = successor_result.MoveValue();
        const Status link_status = LinkReservedTableTail(
            txn, prealloc_predecessor, successor, /*best_effort=*/true);
        if (link_status != Status::kSuccess) {
          // Same cleanup as the grow-from-scratch path: a failed link must not
          // strand the preallocated tail reservation until abort.
          page_manager->CancelTableTailReservation(txn.ID(), first_pid_);
          if (txn.IsFailed()) {
            return link_status;
          }
          LOG(WARN) << "best-effort tail preallocation link skipped: "
                    << link_status;
        }
      }
    }
  }
  for (size_t i = 0; i < indexes_.size(); ++i) {
    const Status status = IndexInsert(txn, indexes_[i], row, rp);
    if (status != Status::kSuccess) {
      // A rejected insert (e.g. a unique-key violation) must be atomic: undo
      // the index entries added before the failing one and remove the row
      // that was already written to the row page.
      for (size_t j = 0; j < i; ++j) {
        LogCompensationFailure(txn, "insert-rollback IndexDelete",
                               IndexDelete(txn, indexes_[j], rp));
      }
      auto written_result = txn.GetPageManager()->GetPage(rp.page_id);
      if (!written_result.HasValue()) {
        LogCompensationFailure(txn, "insert-rollback page lookup",
                               written_result.GetStatus());
        return status;
      }
      PageRef written = written_result.MoveValue();
      if (written.IsNull()) {
        LogCompensationFailure(
            txn, "insert-rollback heap Delete",
            StatusError(StatusCode::kCorrupt, "inserted page is unreadable"));
      } else {
        LogCompensationFailure(txn, "insert-rollback heap Delete",
                               written->Delete(txn, rp.slot));
      }
      return status;
    }
  }
  for (const Index& idx : search_indexes_) {
    const Status status = IndexInsert(txn, idx, row, rp);
    if (status != Status::kSuccess) {
      // Postings already added are harmless false positives; undo the
      // ordinary index entries and the row exactly as above.
      for (const Index& index : indexes_) {
        LogCompensationFailure(txn, "insert-rollback IndexDelete",
                               IndexDelete(txn, index, rp));
      }
      auto written_result = txn.GetPageManager()->GetPage(rp.page_id);
      if (!written_result.HasValue()) {
        LogCompensationFailure(txn, "insert-rollback page lookup",
                               written_result.GetStatus());
        return status;
      }
      PageRef written = written_result.MoveValue();
      if (written.IsNull()) {
        LogCompensationFailure(
            txn, "insert-rollback heap Delete",
            StatusError(StatusCode::kCorrupt, "inserted page is unreadable"));
      } else {
        LogCompensationFailure(txn, "insert-rollback heap Delete",
                               written->Delete(txn, rp.slot));
      }
      return status;
    }
  }
  mutation.RecordVectorDelta(rp);
  return rp;
}

namespace {
// Phase2-5: index-maintenance decisions come from comparing column offsets,
// not from regenerating every index key. Only columns some index consumes
// are examined.
// Key columns feed GenerateKey, i.e. EncodeMemcomparableFormat: equality
// must mirror the encoded bytes exactly, so doubles compare bit-wise here
// (Value::operator== applies an epsilon that would miss real key drift).
bool KeyColumnChanged(const Value& a, const Value& b) {
  if (a.type != b.type) {
    return true;
  }
  switch (a.type) {
    case ValueType::kInt64:
      if (a.IsUnsigned() != b.IsUnsigned()) {
        return true;
      }
      return a.value.int_value != b.value.int_value;
    case ValueType::kDate:
      return a.value.int_value != b.value.int_value;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      return a.value.varchar_value != b.value.varchar_value;
    case ValueType::kDouble:
      return std::bit_cast<uint64_t>(a.value.double_value) !=
             std::bit_cast<uint64_t>(b.value.double_value);
    case ValueType::kArray:
      return a.ArrayElementSqlType() != b.ArrayElementSqlType() ||
             a.ArrayElements() != b.ArrayElements();
    case ValueType::kStruct:
      return a.StructFields() != b.StructFields();
    case ValueType::kNumeric:
      return Numeric128::Compare(a.value.numeric_value,
                                 b.value.numeric_value) != 0;
    case ValueType::kNull:
      return false;
  }
  return true;
}

bool SameIndexKey(const Index& index, const Row& left, const Row& right) {
  for (size_t i = 0; i < index.sc_.key_.size(); ++i) {
    const slot_t key = index.sc_.key_[i];
    const Value& a = left[key];
    const Value& b = right[key];
    if (a.type != b.type) {
      return false;
    }
    if (a.type == ValueType::kArray || a.IsInterval() || b.IsInterval()) {
      if (a.EncodeMemcomparableFormat() != b.EncodeMemcomparableFormat()) {
        return false;
      }
      continue;
    }
    if (a.type == ValueType::kDouble) {
      if (a.value.double_value != b.value.double_value &&
          (!std::isnan(a.value.double_value) ||
           !std::isnan(b.value.double_value))) {
        return false;
      }
      continue;
    }
    if (a.type == ValueType::kVarChar &&
        index.sc_.KeyCollation(i) == Collation::kCaseInsensitive) {
      if (FoldCaseForCollation(a.value.varchar_value) !=
          FoldCaseForCollation(b.value.varchar_value)) {
        return false;
      }
      continue;
    }
    if (KeyColumnChanged(a, b)) {
      return false;
    }
  }
  return true;
}

// True when no column feeding this index (key or include) differs between
// the original and the updated row.
bool IndexCoversUnchanged(const Index& idx,
                          const std::vector<slot_t>& changed_key_columns,
                          const std::vector<slot_t>& changed_include_columns) {
  const auto untouched = [](const std::vector<slot_t>& columns,
                            const std::vector<slot_t>& changed) {
    return std::ranges::all_of(columns, [&](slot_t slot) {
      return std::find(changed.begin(), changed.end(), slot) == changed.end();
    });
  };
  return untouched(idx.sc_.key_, changed_key_columns) &&
         untouched(idx.sc_.include_, changed_include_columns);
}
}  // namespace

StatusOr<RowPosition> Table::Update(Transaction& txn, const RowPosition& pos,
                                    const Row& row) {
  return Update(txn, pos, row, Row());
}

StatusOr<RowPosition> Table::Update(Transaction& txn, const RowPosition& pos,
                                    const Row& input_row, Row original_row) {
  if (search_indexes_.empty()) {
    return UpdateWithoutSearch(txn, pos, input_row, std::move(original_row));
  }
  if (original_row.Count() == 0) {
    StatusOr<Row> before = Read(txn, pos);
    if (before.HasValue()) {
      original_row = before.MoveValue();
    }
  }
  Row search_old_row = original_row;
  // An in-place UPDATE that leaves every searched column alone needs no new
  // posting or tombstone. Otherwise register the new text at the row's final
  // position and write transactional tombstones for removed old postings so
  // compaction can reclaim them once older MVCC snapshots finish.
  const bool searched_columns_unchanged =
      search_old_row.Count() != 0 &&
      std::ranges::all_of(search_indexes_, [&](const Index& idx) {
        if (idx.sc_.key_.size() != 1) {
          return false;
        }
        const slot_t column = idx.sc_.key_.front();
        return column < search_old_row.Count() && column < input_row.Count() &&
               !KeyColumnChanged(search_old_row[column], input_row[column]);
      });
  ASSIGN_OR_RETURN(
      RowPosition, new_pos,
      UpdateWithoutSearch(txn, pos, input_row, std::move(original_row)));
  if (searched_columns_unchanged && new_pos == pos) {
    return new_pos;
  }
  for (const Index& idx : search_indexes_) {
    const Status status = IndexInsert(txn, idx, input_row, new_pos);
    if (status != Status::kSuccess) {
      // The row image is already updated; a missing posting could never be
      // repaired later, so the transaction must not commit.
      LogCompensationFailure(txn, "update search postings", status);
      return status;
    }
    if (search_old_row.Count() != 0) {
      auto guard = txn.AcquireIndexWriteGuard(idx.Root());
      const Status tomb_st = MarkSearchPostingsDeleted(
          txn, idx, search_old_row, pos, new_pos == pos ? &input_row : nullptr);
      guard.unlock();
      if (tomb_st != Status::kSuccess) {
        LogCompensationFailure(txn, "mark deleted search postings", tomb_st);
        return tomb_st;
      }
      if (ShouldAutoCompactSearchIndex(idx.Root())) {
        StatusOr<SearchCompactionStats> gc =
            CompactSearchPostings(txn, *this, idx, /*max_tombstones=*/2048);
        if (!gc.HasValue()) {
          LOG(WARN) << "auto search-index compaction skipped: "
                    << gc.GetStatus();
        }
      }
    }
  }
  return new_pos;
}

StatusOr<RowPosition> Table::UpdateWithoutSearch(Transaction& txn,
                                                 const RowPosition& pos,
                                                 const Row& input_row,
                                                 Row original_row) {
  const auto contextualize = [&](Status status, std::string_view phase) {
    if (status == Status::kSuccess) {
      return status;
    }
    return StatusError(status.GetCode(),
                       "table update " + std::string(phase) + " at " +
                           std::to_string(pos.page_id) + "/" +
                           std::to_string(pos.slot) + ": " + ToString(status));
  };
  // An UPDATE normally rewrites the slot in place, but a kNoSpace result
  // relocates the row to another page and deletes the old slot. The rewrite
  // latch is latched conservatively in both cases so no clustering proof can
  // outlive a changed physical row (see Table::RowsRewrittenInPlace).
  RowMutationScope mutation(*this, txn, /*rewrites_in_place=*/true);
  StatusOr<TableLease> acquired = AcquireLease(txn.ID());
  if (!acquired.HasValue()) {
    return contextualize(acquired.GetStatus(), "lease");
  }
  TableLease lease = acquired.MoveValue();
  PageManager* const page_manager = txn.GetPageManager();
  RETURN_IF_FAIL(contextualize(
      page_manager->CheckTableTailPage(txn.ID(), first_pid_, pos.page_id),
      "tail visibility"));
  RETURN_IF_FAIL(EnsurePageHydratedIfStub(txn, pos.page_id));
  RETURN_IF_FAIL(CheckRowConstraints(input_row));
  // Reject unserializable rows before the before-image read and per-index
  // diff below: a failing batch otherwise pays that work for every row.
  RETURN_IF_FAIL(input_row.CheckLogicalSerializable(schema_));
  Row canonical_buf;
  const Row& row =
      *CanonicalizeIntSignForSchema(schema_, &input_row, &canonical_buf);
  // Phase2-3: the previous image feeds index maintenance only. Tables
  // without indexes skip the deserialize roundtrip entirely; RowPage::Update
  // still rejects absent/invisible slots with the same status Table::Read
  // would have produced. Read before RowPage::Update reserves the write
  // intent: an unstaged intent is deliberately invisible even to its owner.
  // The reservation still enforces first-updater-wins against any writer
  // that commits between this snapshot read and the physical update.
  // PRODUCTION FIX: the previous image is needed not only by index
  // maintenance but also by restore_physical_row(); an index-less table used
  // to leave original_row empty and rewrite a 0-column image into the slot,
  // destroying the row on every failed UPDATE.
  // P652/689: the executor's UPDATE apply phase may already hold the
  // before-image (FK/PK verification phases read it per row); pass it
  // through instead of paying a second decode roundtrip.  An empty row
  // (zero columns; a real slot read never yields zero columns) means "no
  // hint" and takes the regular read below.
  std::string original_image;
  std::vector<OutOfLineRef> original_ool_refs;
  {
    // Inspect the raw visible slot bytes once so out-of-line UPDATE can reuse
    // unchanged OutOfLineValueIds and keep `original_image` exact for
    // compensation.
    ASSIGN_OR_RETURN(PageRef, check_page,
                     txn.GetPageManager()->GetPage(pos.page_id, true));
    if (check_page.IsNull()) {
      return contextualize(Status::kNotExists, "before-image read");
    }
    if (check_page->body.row_page.IsColumnarStub()) {
      check_page.PageUnlock();
      StatusOr<Row> visible = Read(txn, pos);
      RETURN_IF_FAIL(contextualize(visible.GetStatus(), "before-image read"));
      original_row = visible.MoveValue();
    } else {
      StatusOr<std::string_view> visible_bytes =
          check_page->Read(txn, pos.slot);
      RETURN_IF_FAIL(
          contextualize(visible_bytes.GetStatus(), "before-image read"));
      const bool has_ool = Row::HasOutOfLineRefs(visible_bytes.Value());
      if (has_ool) {
        original_image.assign(visible_bytes.Value());
        check_page.PageUnlock();
        ASSIGN_OR_RETURN(std::vector<OutOfLineRef>, parsed_refs,
                         Row::ExtractOutOfLineRefs(original_image, schema_));
        original_ool_refs = std::move(parsed_refs);
        // Always decode the actual visible slot image for out-of-line rows
        // instead of trusting a caller-supplied hint, so a stale or mismatched
        // hint can never cause an unchanged-column check to reuse a wrong
        // OutOfLineValueId.
        const TxnOutOfLineResolver resolver = txn.MakeOutOfLineResolver();
        Row actual;
        ASSIGN_OR_RETURN(size_t, consumed,
                         actual.TryDeserializeWithResolver(original_image,
                                                           schema_, &resolver));
        (void)consumed;
        original_row = std::move(actual);
      } else if (original_row.values_.empty() ||
                 original_row.values_.size() != schema_.ColumnCount() ||
                 original_row.CheckSerializable() != Status::kSuccess) {
        original_image.assign(visible_bytes.Value());
        check_page.PageUnlock();
        Row actual;
        ASSIGN_OR_RETURN(
            size_t, consumed,
            actual.TryDeserialize(
                original_image
                    .data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
                schema_));
        (void)consumed;
        original_row = std::move(actual);
      } else {
        original_image.resize(original_row.Size());
        std::ignore = original_row.Serialize(original_image.data());
        if (visible_bytes.Value() != original_image) {
          Row actual;
          ASSIGN_OR_RETURN(
              size_t, consumed,
              actual.TryDeserialize(
                  visible_bytes.Value()
                      .data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
                  schema_));
          (void)consumed;
          original_row = std::move(actual);
          original_image.assign(visible_bytes.Value());
        }
      }
    }
  }
  RowPosition new_pos = pos;
  // Changed-column offsets among the columns indexes consume. Two tiny
  // sorted-unique lists replace two GenerateKey() string builds per index.
  std::vector<slot_t> changed_key_columns;
  std::vector<slot_t> changed_include_columns;
  bool indexes_unchanged = true;
  if (!indexes_.empty()) {
    for (const auto& idx : indexes_) {
      changed_key_columns.insert(changed_key_columns.end(),
                                 idx.sc_.key_.begin(), idx.sc_.key_.end());
      changed_include_columns.insert(changed_include_columns.end(),
                                     idx.sc_.include_.begin(),
                                     idx.sc_.include_.end());
    }
    std::sort(changed_key_columns.begin(), changed_key_columns.end());
    changed_key_columns.erase(
        std::unique(changed_key_columns.begin(), changed_key_columns.end()),
        changed_key_columns.end());
    std::sort(changed_include_columns.begin(), changed_include_columns.end());
    changed_include_columns.erase(std::unique(changed_include_columns.begin(),
                                              changed_include_columns.end()),
                                  changed_include_columns.end());
    const auto changed = [&](const std::vector<slot_t>& watched) {
      std::vector<slot_t> diff;
      for (slot_t slot : watched) {
        if (slot < original_row.values_.size() && slot < row.values_.size()) {
          const Value& before = original_row[slot];
          const Value& after = row[slot];
          // INCLUDE values are read straight from the covering index, so
          // bit-level changes (+0.0/-0.0, NaN payloads) must also trigger
          // maintenance just like key columns do.
          const bool differs = KeyColumnChanged(before, after);
          if (differs) {
            diff.push_back(slot);
          }
        }
      }
      return diff;
    };
    changed_key_columns = changed(changed_key_columns);
    changed_include_columns = changed(changed_include_columns);
    indexes_unchanged = std::ranges::all_of(indexes_, [&](const Index& idx) {
      return IndexCoversUnchanged(idx, changed_key_columns,
                                  changed_include_columns);
    });
  }
  // Pre-acquire the write intent BEFORE latching the target page (the same
  // protocol Table::Delete already follows): RowPage::Update's internal
  // AddWriteSet then short-circuits on the write-set entry, so a genuine
  // same-row conflict parks LATCH-FREE here. Waiting latched used to hold
  // the page content latch for the whole intent wait -- which blocked the
  // conflicting owner's abort undo (it needs that latch) and manufactured
  // the multi-second write-intent escape-hatch stalls the detector cannot
  // see (the latch edge is not in the wait-for graph).
  if (!txn.AddWriteSet(new_pos)) {
    return contextualize(txn.LastWriteSetFailureStatus(), "write intent");
  }
  std::string serialized_row;
  RETURN_IF_FAIL(SerializeRowWithOutOfLinePlacement(
      txn, schema_, row,
      original_ool_refs.empty() ? nullptr : &original_ool_refs, &original_row,
      &serialized_row));
  ASSIGN_OR_RETURN(PageRef, page,
                   txn.GetPageManager()->GetPage(new_pos.page_id));
  if (page.IsNull()) {
    return StatusError(
        StatusCode::kCorrupt,
        "update target page is unreadable: " + std::to_string(new_pos.page_id));
  }
  txn.DebugSetPhase("rowpage-update");
  // Best-effort compensations: a failed index mutation must not leave applied
  // entries behind (old keys deleted / new keys partially inserted).
  const auto reinstate_old_keys = [&](size_t count, const RowPosition& at) {
    for (size_t j = 0; j < count; ++j) {
      const Status status = IndexInsert(txn, indexes_[j], original_row, at);
      LogCompensationFailure(txn, "update-rollback IndexInsert", status);
      if (status != Status::kSuccess) {
        txn.MarkFailed();
      }
    }
  };
  const auto undo_index_inserts = [&](size_t count) {
    for (size_t j = 0; j < count; ++j) {
      const Status status = IndexDelete(txn, indexes_[j], new_pos, row);
      LogCompensationFailure(txn, "update-rollback IndexDelete", status);
      if (status != Status::kSuccess) {
        txn.MarkFailed();
      }
    }
  };
  // Phase2-3: serialize the pre-update image once, on first use, instead of
  // rebuilding it for every compensation attempt.
  const auto restore_physical_row = [&](const RowPosition& target_pos,
                                        bool target_was_inserted) -> Status {
    if (original_image.empty()) {
      original_image.resize(original_row.Size());
      std::ignore = original_row.Serialize(original_image.data());
    }
    StatusOr<PageRef> written =
        txn.GetPageManager()->GetPage(target_pos.page_id);
    if (written.GetStatus() != Status::kSuccess) {
      txn.MarkFailed();
      return written.GetStatus();
    }
    if (written.Value().IsNull() ||
        written.Value()->Type() != PageType::kRowPage) {
      txn.MarkFailed();
      return Status::kCorrupt;
    }
    StatusOr<lsn_t> compensation_end =
        written.Value()->body.row_page.RestorePhysicalUpdate(
            target_pos.page_id, txn, target_pos.slot, original_image);
    if (compensation_end.GetStatus() != Status::kSuccess) {
      txn.MarkFailed();
      return compensation_end.GetStatus();
    }
    written.Value()->SetPageLSN(compensation_end.Value());
    written.Value()->SetRecLSN(txn.PrevLSN());
    Status reg_status = txn.RegisterVersionWrite(
        target_pos,
        target_was_inserted ? std::optional<std::string_view>(std::nullopt)
                            : std::optional<std::string_view>(original_image),
        original_image);
    if (reg_status != Status::kSuccess) {
      txn.MarkFailed();
      return reg_status;
    }
    return Status::kSuccess;
  };

  Status s = page->Update(txn, new_pos.slot, serialized_row);
  txn.DebugSetPhase(nullptr);
  if (s == Status::kSuccess && indexes_unchanged) {
    mutation.RecordVectorDelta(new_pos);
    return new_pos;
  }
  if (s == Status::kSuccess) {
    // Release the in-place page's exclusive latch BEFORE index maintenance:
    // holding a RowPage latch while IndexDelete/IndexInsert acquires
    // AcquireIndexWriteGuard inverts lock order against IndexScan, which holds
    // AcquireIndexReadGuard while pinning RowPages via Table::Read.
    page.PageUnlock();
    Status failure = Status::kSuccess;
    size_t deleted = 0;
    for (; deleted < indexes_.size(); ++deleted) {
      failure = IndexDelete(txn, indexes_[deleted], pos, original_row);
      if (failure != Status::kSuccess) {
        break;
      }
    }
    if (deleted < indexes_.size()) {
      reinstate_old_keys(deleted, pos);
      const Status restore_status =
          restore_physical_row(pos, /*target_was_inserted=*/false);
      return contextualize(
          restore_status == Status::kSuccess ? failure : restore_status,
          "in-place index update");
    }
    size_t inserted = 0;
    for (; inserted < indexes_.size(); ++inserted) {
      failure = IndexInsert(txn, indexes_[inserted], row, new_pos);
      if (failure != Status::kSuccess) {
        break;
      }
    }
    if (inserted < indexes_.size()) {
      // Fully restore the pre-update state: undo the applied inserts,
      // reinstate every original key, and rewrite the original row image.
      undo_index_inserts(inserted);
      reinstate_old_keys(indexes_.size(), pos);
      const Status restore_status =
          restore_physical_row(pos, /*target_was_inserted=*/false);
      return contextualize(
          restore_status == Status::kSuccess ? failure : restore_status,
          "in-place index update");
    }
    mutation.RecordVectorDelta(new_pos);
    return new_pos;
  }
  if (s != Status::kNoSpace) {
    return contextualize(s, "in-place row write");
  }
  // PRODUCTION RESTRUCTURE: reserve the relocation target BEFORE deleting
  // the original row.  The old delete-first ordering compensated failures by
  // rewriting the old image, but RowPage::Update cannot resurrect a deleted
  // (empty) slot, so every failed relocation silently destroyed the row.
  // With reserve-first, a failure leaves the row untouched at pos.
  // Use the same owner-visible append cursor as INSERT. Walking from the
  // source row repeatedly scans the rest of a large table, and cannot heal
  // a conservative catalog hint lying BEFORE that source after a restart.
  // Only a walk beginning at the cached cursor can advance its expected-link
  // proof all the way to the tail before reserving growth.
  page.PageUnlock();
  const page_id_t cached_tail =
      page_manager->GetTableTailFor(txn.ID(), first_pid_, last_pid_);
  ASSIGN_OR_RETURN(PageRef, target, page_manager->GetPage(cached_tail));
  if (target.IsNull() && cached_tail != first_pid_) {
    ASSIGN_OR_RETURN(PageRef, head, page_manager->GetPage(first_pid_));
    target = std::move(head);
  }
  if (target.IsNull()) {
    return contextualize(Status::kCorrupt, "relocation target");
  }
  page = std::move(target);
  constexpr int kMaxUnreadableRetries = 250;
  int unreadable_retries = 0;
  for (;;) {
    StatusOr<slot_t> inserted = page->Insert(txn, serialized_row);
    if (inserted.HasValue()) {
      new_pos = RowPosition(page->PageID(), inserted.Value());
      page.PageUnlock();
      break;
    }
    if (inserted.GetStatus() != Status::kNoSpace) {
      return contextualize(inserted.GetStatus(), "relocation insert");
    }
    const page_id_t predecessor = page->PageID();
    const page_id_t next_page = page->body.row_page.next_page_id_;
    if (next_page != 0) {
      const Status visible =
          page_manager->CheckTableTailPage(txn.ID(), first_pid_, next_page);
      if (visible == Status::kSuccess) {
        page_manager->AdvanceTableTail(first_pid_, predecessor, next_page);
        page.PageUnlock();
        ASSIGN_OR_RETURN(PageRef, next_ref, page_manager->GetPage(next_page));
        if (next_ref.IsNull()) {
          if (++unreadable_retries > kMaxUnreadableRetries) {
            return contextualize(Status::kCorrupt, "relocation chain walk");
          }
          LOG(ERROR) << "table " << schema_.Name() << " chain page "
                     << next_page << " is unreadable; waiting for its undo";
          std::this_thread::sleep_for(std::chrono::milliseconds(2));
          ASSIGN_OR_RETURN(PageRef, walk_retry,
                           page_manager->GetPage(predecessor));
          if (walk_retry.IsNull() && predecessor != first_pid_) {
            ASSIGN_OR_RETURN(PageRef, head, page_manager->GetPage(first_pid_));
            walk_retry = std::move(head);
          }
          if (walk_retry.IsNull() || walk_retry->Type() != PageType::kRowPage) {
            return contextualize(Status::kCorrupt, "relocation chain walk");
          }
          page = std::move(walk_retry);
          continue;
        }
        unreadable_retries = 0;
        page = std::move(next_ref);
        continue;
      }
      page.PageUnlock();
      RETURN_IF_FAIL(
          page_manager->WaitForTableTailPage(txn, first_pid_, next_page));
      ASSIGN_OR_RETURN(PageRef, retry, page_manager->GetPage(predecessor));
      if (retry.IsNull()) {
        ASSIGN_OR_RETURN(PageRef, head, page_manager->GetPage(first_pid_));
        retry = std::move(head);
      }
      if (retry.IsNull()) {
        return contextualize(Status::kCorrupt, "relocation chain walk");
      }
      page = std::move(retry);
      continue;
    }

    page.PageUnlock();
    const Status reserved =
        page_manager->ReserveTableTail(txn, first_pid_, predecessor);
    if (reserved == Status::kConflicts && reserved.GetMessage().empty()) {
      // A successor was published between the full-page observation and the
      // reservation. As in INSERT, re-read the link; a timeout/cycle error
      // has a message and remains a statement failure.
      ASSIGN_OR_RETURN(PageRef, retry, page_manager->GetPage(predecessor));
      if (retry.IsNull()) {
        ASSIGN_OR_RETURN(PageRef, head, page_manager->GetPage(first_pid_));
        retry = std::move(head);
      }
      if (retry.IsNull()) {
        return contextualize(Status::kCorrupt, "relocation chain walk");
      }
      page = std::move(retry);
      continue;
    }
    RETURN_IF_FAIL(contextualize(reserved, "tail reservation"));
    StatusOr<PageRef> retry_result = page_manager->GetPage(predecessor);
    if (!retry_result.HasValue()) {
      page_manager->CancelTableTailReservation(txn.ID(), first_pid_);
      return retry_result.GetStatus();
    }
    if (retry_result.Value().IsNull()) {
      page_manager->CancelTableTailReservation(txn.ID(), first_pid_);
      ASSIGN_OR_RETURN(PageRef, head, page_manager->GetPage(first_pid_));
      if (head.IsNull()) {
        return contextualize(Status::kCorrupt, "relocation chain walk");
      }
      page = std::move(head);
      continue;
    }
    page = retry_result.MoveValue();
    if (page->body.row_page.next_page_id_ != 0) {
      page_manager->CancelTableTailReservation(txn.ID(), first_pid_);
      continue;
    }
    // Release the landing page latch before AllocateNewPage
    // (docs/lock_order.md: blocks_mu_ precedes PageRef latches).
    page.PageUnlock();
    StatusOr<PageRef> new_page_result =
        page_manager->AllocateNewPage(txn, PageType::kRowPage);
    if (!new_page_result.HasValue()) {
      page_manager->CancelTableTailReservation(txn.ID(), first_pid_);
      return new_page_result.GetStatus();
    }
    PageRef new_page = new_page_result.MoveValue();
    StatusOr<slot_t> new_slot = new_page->Insert(txn, serialized_row);
    if (!new_slot.HasValue()) {
      Page* dead_page = &*new_page;
      new_page.PageReleaseLatch();
      const Status destroy_status = page_manager->DestroyPage(txn, dead_page);
      LogCompensationFailure(txn, "update-grow DestroyPage", destroy_status);
      page_manager->CancelTableTailReservation(txn.ID(), first_pid_);
      return contextualize(new_slot.GetStatus(), "new tail insert");
    }
    new_pos = RowPosition(new_page->PageID(), new_slot.Value());
    Status link_status = contextualize(
        LinkReservedTableTail(txn, predecessor, new_page), "tail publication");
    if (link_status != Status::kSuccess) {
      // The reservation is still ours when the link was refused; dropping it
      // here keeps other appenders from parking on a tail that will never be
      // published by this failed transaction (mirroring Table::Insert).
      page_manager->CancelTableTailReservation(txn.ID(), first_pid_);
      return link_status;
    }
    break;
  }
  // The copy at new_pos exists; now remove index entries and the original
  // physical row. Failures while removing old index entries or the source
  // row compensate by dropping the copy and keeping the original intact. A
  // failure in the final new-index insertion happens after the source was
  // deleted: that path restores the old image at new_pos and repoints the
  // old keys there (the row moves rather than the original surviving).
  const auto drop_reserved_copy = [&] {
    auto copy_result = txn.GetPageManager()->GetPage(new_pos.page_id);
    if (!copy_result.HasValue()) {
      LogCompensationFailure(txn, "update-rollback reserved-copy lookup",
                             copy_result.GetStatus());
      return;
    }
    PageRef copy_page = copy_result.MoveValue();
    LogCompensationFailure(txn, "update-rollback reserved-copy Delete",
                           copy_page.IsNull()
                               ? StatusError(StatusCode::kCorrupt,
                                             "reserved copy page is unreadable")
                               : copy_page->Delete(txn, new_pos.slot));
  };
  Status failure = Status::kSuccess;
  size_t deleted = 0;
  for (; deleted < indexes_.size(); ++deleted) {
    failure = IndexDelete(txn, indexes_[deleted], pos, original_row);
    if (failure != Status::kSuccess) {
      break;
    }
  }
  if (deleted < indexes_.size()) {
    // Drop the reserved copy; the original row survives at pos, but the
    // first `deleted` index entries were already removed and must be
    // reinstated or the row would go missing from those index scans.
    drop_reserved_copy();
    reinstate_old_keys(deleted, pos);
    return contextualize(failure, "relocation index update");
  }
  auto source_result = txn.GetPageManager()->GetPage(pos.page_id);
  Status delete_status = source_result.GetStatus();
  if (source_result.HasValue()) {
    PageRef source_page = source_result.MoveValue();
    delete_status = source_page.IsNull() ? Status::kNotExists
                                         : source_page->Delete(txn, pos.slot);
  }
  if (delete_status != Status::kSuccess) {
    // The original row survives at pos; drop the reserved copy and roll the
    // index deletes back.
    drop_reserved_copy();
    reinstate_old_keys(indexes_.size(), pos);
    return contextualize(delete_status, "relocation source delete");
  }
  size_t inserted = 0;
  for (; inserted < indexes_.size(); ++inserted) {
    failure = IndexInsert(txn, indexes_[inserted], row, new_pos);
    if (failure != Status::kSuccess) {
      break;
    }
  }
  if (inserted < indexes_.size()) {
    // The row lives at new_pos now; undo the partial inserts, restore the
    // original row image at new_pos, and repoint the original keys at the
    // relocated position.
    undo_index_inserts(inserted);
    const Status restore_status =
        restore_physical_row(new_pos, /*target_was_inserted=*/true);
    reinstate_old_keys(indexes_.size(), new_pos);
    // The original row was physically relocated from pos to new_pos: record
    // vector deltas for both slots and insert search postings for original_row
    // at new_pos so a subsequent COMMIT does not leave it invisible.
    mutation.RecordVectorDelta(pos);
    if (new_pos != pos) {
      mutation.RecordVectorDelta(new_pos);
      for (const Index& idx : search_indexes_) {
        const Status search_st = IndexInsert(txn, idx, original_row, new_pos);
        if (search_st != Status::kSuccess) {
          LogCompensationFailure(txn, "update-rollback search postings",
                                 search_st);
        }
      }
    }
    return contextualize(
        restore_status == Status::kSuccess ? failure : restore_status,
        "relocation index update");
  }
  mutation.RecordVectorDelta(pos);
  if (new_pos != pos) {
    mutation.RecordVectorDelta(new_pos);
  }
  return new_pos;
}
Status Table::Delete(Transaction& txn, RowPosition pos) {
  Row original_row;
  {
    // A DELETE vacates the slot for a later reuse, so the row an older snapshot
    // still resolves and the row a later INSERT may put in the hole differ; the
    // rewrite latch covers both (see Table::RowsRewrittenInPlace).
    RowMutationScope mutation(*this, txn, /*rewrites_in_place=*/true);
    ASSIGN_OR_RETURN(TableLease, lease, AcquireLease(txn.ID()));
    RETURN_IF_FAIL(EnsurePageHydratedIfStub(txn, pos.page_id));
    // Capture the raw visible slot bytes before reserving the write intent so
    // out-of-line rows preserve their compact reference image in MVCC base
    // versions (and >64 KiB values never run through the 16-bit inline codec).
    std::string delete_image;
    {
      ASSIGN_OR_RETURN(PageRef, read_page,
                       txn.GetPageManager()->GetPage(pos.page_id, true));
      if (read_page.IsNull()) {
        return Status::kNotExists;
      }
      ASSIGN_OR_RETURN(std::string_view, raw_img,
                       read_page->Read(txn, pos.slot));
      delete_image.assign(raw_img);
      read_page.PageUnlock();
      if (!indexes_.empty() || !search_indexes_.empty()) {
        if (Row::HasOutOfLineRefs(delete_image)) {
          const TxnOutOfLineResolver resolver = txn.MakeOutOfLineResolver();
          ASSIGN_OR_RETURN(size_t, consumed,
                           original_row.TryDeserializeWithResolver(
                               delete_image, schema_, &resolver));
          (void)consumed;
        } else {
          ASSIGN_OR_RETURN(
              size_t, consumed,
              original_row.TryDeserialize(
                  delete_image
                      .data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
                  schema_));
          (void)consumed;
        }
      }
    }
    if (!txn.AddWriteSet(pos, delete_image)) {
      return txn.LastWriteSetFailureStatus();
    }
    Status failure = Status::kSuccess;
    size_t deleted = 0;
    for (; deleted < indexes_.size(); ++deleted) {
      failure = IndexDelete(txn, indexes_[deleted], pos, original_row);
      if (failure != Status::kSuccess) {
        break;
      }
    }
    if (deleted < indexes_.size()) {
      // The row survives, so every applied index deletion must be undone:
      // "row present x some index entries gone" is not a legal state.
      for (size_t j = 0; j < deleted; ++j) {
        LogCompensationFailure(
            txn, "delete-rollback IndexInsert",
            IndexInsert(txn, indexes_[j], original_row, pos));
      }
      return failure;
    }
    // Every index entry is gone at this point; a page that cannot be fetched
    // must restore them before failing, or the surviving row is unreachable
    // from its indexes ("row present x index entries gone").
    const auto reinstate_indexes = [&]() {
      for (size_t i = indexes_.size(); 0 < i; --i) {
        LogCompensationFailure(
            txn, "delete-rollback IndexInsert",
            IndexInsert(txn, indexes_[i - 1], original_row, pos));
      }
    };
    StatusOr<PageRef> source_page_or =
        txn.GetPageManager()->GetPage(pos.page_id);
    if (!source_page_or.HasValue()) {
      reinstate_indexes();
      return source_page_or.GetStatus();
    }
    PageRef source_page = source_page_or.MoveValue();
    if (source_page.IsNull()) {
      reinstate_indexes();
      return Status::kNotExists;
    }
    txn.DebugSetPhase("rowpage-delete");
    Status delete_status = source_page->Delete(txn, pos.slot);
    txn.DebugSetPhase(nullptr);
    if (delete_status == Status::kNotExists) {
      // The snapshot read above proved the row is logically visible, yet its
      // physical image is gone from the slot: RowPage::Read fell back to the
      // MVCC version chain because the slot is vacant. Complete the delete
      // logically AND append a kDeleteRow WAL record (whose replay is
      // idempotent on a vacant slot via ApplyCommittedSlot({}, lsn)) so a crash
      // before checkpoint cannot resurrect the row from an earlier kInsertRow.
      std::string image(original_row.Size(), '\0');
      original_row.Serialize(image.data());
      Status reg_status = txn.RegisterVersionWrite(pos, image, std::nullopt);
      if (reg_status != Status::kSuccess) {
        source_page.PageUnlock();
        reinstate_indexes();
        txn.MarkFailed();
        return reg_status;
      }
      StatusOr<lsn_t> append = txn.DeleteLog(pos.page_id, pos.slot, image);
      if (!append.HasValue()) {
        (void)txn.CancelStagedVersion(pos);
        source_page.PageUnlock();
        reinstate_indexes();
        txn.MarkFailed();
        return append.GetStatus();
      }
      source_page->SetPageLSN(std::max(source_page->PageLSN(), append.Value()));
      source_page.PageUnlock();
      mutation.RecordVectorDelta(pos);
      delete_status = Status::kSuccess;
    } else if (delete_status != Status::kSuccess) {
      if (!indexes_.empty()) {
        // The physical delete failed after all keys were removed: release the
        // page latch before reinstating indexes (docs/lock_order.md:
        // IndexInsert acquires AcquireIndexWriteGuard / blocks_mu_ / PageRef).
        source_page.PageUnlock();
        reinstate_indexes();
      }
      return delete_status;
    } else {
      source_page.PageUnlock();
      mutation.RecordVectorDelta(pos);
    }
  }
  for (const Index& idx : search_indexes_) {
    auto guard = txn.AcquireIndexWriteGuard(idx.Root());
    const Status tomb_st =
        MarkSearchPostingsDeleted(txn, idx, original_row, pos);
    guard.unlock();
    if (tomb_st != Status::kSuccess) {
      LogCompensationFailure(txn, "delete search tombstones", tomb_st);
      return tomb_st;
    }
    if (ShouldAutoCompactSearchIndex(idx.Root())) {
      StatusOr<SearchCompactionStats> gc =
          CompactSearchPostings(txn, *this, idx, /*max_tombstones=*/2048);
      if (!gc.HasValue()) {
        LOG(WARN) << "auto search-index compaction skipped: " << gc.GetStatus();
      }
    }
  }
  return Status::kSuccess;
}

StatusOr<Row> Table::Read(Transaction& txn, RowPosition pos) const {
  ASSIGN_OR_RETURN(TableLease, lease, AcquireLease(txn.ID()));
  RETURN_IF_FAIL(txn.GetPageManager()->CheckTableTailPage(txn.ID(), first_pid_,
                                                          pos.page_id));
  // Keep the PageRef alive while decoding: read_row points into the page
  // buffer, which is only guaranteed stable while the PageRef latch is held.
  // (The resulting Row owns its strings; Value::Deserialize copies varchar
  // data out of the buffer.)
  ASSIGN_OR_RETURN(PageRef, page,
                   txn.GetPageManager()->GetPage(pos.page_id, true));
  if (page.IsNull()) {
    return Status::kNotExists;
  }
  // P356/426: a columnar stub carries the CURRENT TLCS image with no version
  // chains, so it may only answer transactions that are entitled to a
  // physical read (same predicate as FullScanIterator's fast path).  A
  // pinned snapshot must not see rows jump forward: hydrate the page back to
  // row layout and run the normal MVCC resolver.
  while (page->body.row_page.IsColumnarStub()) {
    const page_id_t pid = pos.page_id;
    page.PageUnlock();
    if (txn.IsReadOnly() && !txn.HasPageVersionChains(pid)) {
      return ReadFromStub(txn, pos);
    }
    RETURN_IF_FAIL(EnsurePageHydratedIfStub(txn, pid));
    ASSIGN_OR_RETURN(PageRef, again, txn.GetPageManager()->GetPage(pid, true));
    page = std::move(again);
    if (page.IsNull()) {
      return Status::kNotExists;
    }
  }
  ASSIGN_OR_RETURN(std::string_view, read_row, page->Read(txn, pos.slot));
  Row result;
  if (Row::HasOutOfLineRefs(read_row)) {
    // Copy the small physical row image and release the page content latch
    // BEFORE reading chunks from OutOfLineStore (lock-order invariant).
    const std::string owned_image(read_row);
    const TxnOutOfLineResolver resolver = txn.MakeOutOfLineResolver();
    page.PageUnlock();
    ASSIGN_OR_RETURN(
        size_t, consumed,
        result.TryDeserializeWithResolver(owned_image, schema_, &resolver));
    (void)consumed;
    return result;
  }
  // Length-prefixed row image from a checksummed page: consumed by offsets,
  // never as a C string. Use the Status-returning decoder so a corrupt image
  // becomes kCorrupt instead of throwing across this StatusOr boundary.
  ASSIGN_OR_RETURN(
      size_t, consumed,
      result.TryDeserialize(
          read_row.data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
          schema_));
  (void)consumed;
  return result;
}

StatusOr<Row> Table::ReadLatest(Transaction& txn, RowPosition pos) const {
  ASSIGN_OR_RETURN(TableLease, lease, AcquireLease(txn.ID()));
  RETURN_IF_FAIL(txn.GetPageManager()->CheckTableTailPage(txn.ID(), first_pid_,
                                                          pos.page_id));
  ASSIGN_OR_RETURN(PageRef, page,
                   txn.GetPageManager()->GetPage(pos.page_id, true));
  if (page.IsNull()) {
    return Status::kNotExists;
  }
  // P356/426: same stub entitlement as Table::Read -- with any version chain
  // on the page the head version may live in the chain, not the TLCS image,
  // so hydrate first.
  while (page->body.row_page.IsColumnarStub()) {
    const page_id_t pid = pos.page_id;
    page.PageUnlock();
    if (txn.IsReadOnly() && !txn.HasPageVersionChains(pid)) {
      return ReadFromStub(txn, pos);
    }
    RETURN_IF_FAIL(EnsurePageHydratedIfStub(txn, pid));
    ASSIGN_OR_RETURN(PageRef, again, txn.GetPageManager()->GetPage(pid, true));
    page = std::move(again);
    if (page.IsNull()) {
      return Status::kNotExists;
    }
  }
  std::optional<std::string_view> physical;
  if (page->body.row_page.IsSlotOccupied(pos.slot)) {
    physical = page->body.row_page.GetRow(pos.slot);
  }
  ASSIGN_OR_RETURN(std::optional<std::string>, latest_version,
                   txn.ReadLatestVersion(pos, physical));
  std::string_view read_row;
  if (latest_version.has_value()) {
    read_row = *latest_version;
  } else if (physical.has_value()) {
    read_row = *physical;
  } else {
    return Status::kNotExists;
  }
  Row result;
  if (Row::HasOutOfLineRefs(read_row)) {
    const std::string owned_image(read_row);
    const TxnOutOfLineResolver resolver = txn.MakeOutOfLineResolver();
    page.PageUnlock();
    ASSIGN_OR_RETURN(
        size_t, consumed,
        result.TryDeserializeWithResolver(owned_image, schema_, &resolver));
    (void)consumed;
    return result;
  }
  // MVCC version payloads come from WAL/spill replay and may be corrupt;
  // report kCorrupt through StatusOr instead of letting the throwing decoder
  // escape this boundary.
  ASSIGN_OR_RETURN(
      size_t, consumed,
      result.TryDeserialize(
          read_row.data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
          schema_));
  (void)consumed;
  return result;
}

StatusOr<std::optional<RowPosition>> Table::FindLatestUniqueConflict(
    Transaction& txn, const Index& idx, const Row& probe_row) const {
  if (!idx.IsUnique()) {
    return std::optional<RowPosition>{};
  }
  ASSIGN_OR_RETURN(TableLease, lease, AcquireLease(txn.ID()));
  Row canonical_buf;
  const Row& row =
      *CanonicalizeIntSignForSchema(schema_, &probe_row, &canonical_buf);
  const bool key_has_null = std::ranges::any_of(
      idx.sc_.key_,
      [&row](const slot_t key_column) { return row[key_column].IsNull(); });
  if (key_has_null) {
    return std::optional<RowPosition>{};
  }
  const std::string key = idx.GenerateKey(row);
  if (key.size() > kMaxIndexKeyBytes) {
    return StatusError(StatusCode::kTooBigData,
                       "index key exceeds maximum size");
  }
  for (;;) {
    if (txn.HasStatementTimeout()) {
      RETURN_IF_FAIL(txn.CheckStatementTimeout());
    }
    std::vector<RowPosition> candidates;
    {
      auto index_read_guard = txn.AcquireIndexReadGuard(idx.Root());
      BPlusTree bpt(idx.pid_);
      StatusOr<std::string> existing_value = bpt.Read(txn, key);
      if (!existing_value.HasValue()) {
        if (existing_value.GetStatus() == Status::kNotExists) {
          return std::optional<RowPosition>{};
        }
        return existing_value.GetStatus();
      }
      std::string_view existing_data = existing_value.Value();
      if (idx.StoresSingleValue()) {
        ASSIGN_OR_RETURN(IndexValueType, existing,
                         Decode<IndexValueType>(existing_data));
        candidates.push_back(existing.pos);
      } else {
        ASSIGN_OR_RETURN(std::vector<IndexValueType>, rps,
                         Decode<std::vector<IndexValueType>>(existing_data));
        candidates.reserve(rps.size());
        for (const IndexValueType& value : rps) {
          candidates.push_back(value.pos);
        }
      }
    }
    RowPosition wait_pos;
    for (const RowPosition& cand : candidates) {
      if (txn.HasForeignWriteIntent(cand)) {
        wait_pos = cand;
        break;
      }
      StatusOr<Row> conflicting = ReadLatest(txn, cand);
      if (!conflicting.HasValue()) {
        if (conflicting.GetStatus() != Status::kNotExists) {
          return conflicting.GetStatus();
        }
      } else if (SameIndexKey(idx, conflicting.Value(), row)) {
        return std::optional<RowPosition>(cand);
      }
    }
    if (wait_pos.IsValid()) {
      const Status waited = txn.WaitForRowWriteIntent(wait_pos);
      if (waited != Status::kSuccess) {
        return waited;
      }
      continue;
    }
    return std::optional<RowPosition>{};
  }
}

// A NULL anywhere in the key columns; SQL unique semantics say NULL !=
// NULL, so such keys never collide (they still occupy the 1-byte NULL
// marker in the memcomparable key image so scans can reach them).
namespace {
bool KeyHasNull(const Index& idx, const Row& row) {
  return std::ranges::any_of(idx.sc_.key_, [&row](const slot_t key_column) {
    return row[key_column].IsNull();
  });
}
}  // namespace

namespace {
// Ceiling for the gate-free escalation below: once the in-gate drain budget
// expired, the RMW re-runs without the write gate so reservation owners can
// finish; this bounds how long one statement parks there before surfacing a
// retryable conflict.
constexpr std::chrono::milliseconds kIndexEscalationDrainBudget{2500};
constexpr int kMaxIndexEscalations = 4;
}  // namespace

Status Table::IndexInsert(Transaction& txn, const Index& idx,
                          const Row& new_row, const RowPosition& pos) const {
  const bool drain_retry_disabled =
      (TransactionManager::ReservationBisectMode() == 5);
  for (int escalation = 0;; ++escalation) {
    // Pre-drain foreign index-undo reservations BEFORE taking this index's
    // write gate: the drain is latch/gate-free here, while inside the guarded
    // body a slow reservation owner turns into a gate x reservation cycle
    // (the owner's next index op needs the same gate). Best-effort: a
    // reservation that appears after this point is handled by the short
    // in-tree drain budget. The A/B that removed this pass (and scoped the
    // in-tree checks to the refusing page) collapsed TPC-C throughput ~100x:
    // the gate-free drains are part of the admission equilibrium, and
    // releasing RMWs past unrelated reservations wedged waiters of waiters
    // into write-intent escape-hatch timeouts.
    if (!drain_retry_disabled && txn.HasForeignIndexReservations()) {
      const Status drained =
          txn.WaitAllIndexReservationsDrain(std::chrono::milliseconds(250));
      if (!drained.ok() &&
          (drained.GetCode() != StatusCode::kConflicts || txn.IsWounded())) {
        return drained;
      }
    }
    RowPosition wait_pos;
    auto index_write_guard = txn.AcquireIndexWriteGuard(idx.Root());
    Status status = IndexInsertGuarded(txn, idx, new_row, pos, &wait_pos);
    index_write_guard.unlock();
    if (status == Status::kDuplicates && wait_pos.IsValid()) {
      const Status waited = txn.WaitForRowWriteIntent(wait_pos);
      if (waited == Status::kSuccess) {
        --escalation;
        continue;
      }
      return waited == Status::kDuplicates ? Status::kDuplicates : waited;
    }
    const bool drain_exhausted = txn.ConsumeIndexReservationDrainExhausted();
    if (status == Status::kSuccess || drain_retry_disabled ||
        !drain_exhausted || escalation >= kMaxIndexEscalations) {
      return status;
    }
    // The guarded body's short in-gate drain budget expired: a foreign
    // index-undo reservation outlived it WHILE this thread held the write
    // gate, and the returned kNoSpace is a contention artifact, not a full
    // page. Returning it would fail the statement with a status the client
    // cannot distinguish from real exhaustion. Instead run the RMW again
    // with the gate released -- the release lets the owners progress, so
    // the drain here actually drains instead of manufacturing the very
    // cycle the short budget exists to escape. Wound-aware: our own abort
    // releases every reservation we hold and is frequently the event the
    // others are waiting for.
    const Status drained =
        txn.WaitAllIndexReservationsDrain(kIndexEscalationDrainBudget);
    if (drained != Status::kSuccess) {
      return StatusError(StatusCode::kConflicts,
                         "index-undo reservation drain timed out; retry");
    }
  }
}

Status Table::IndexInsertGuarded(Transaction& txn, const Index& idx,
                                 const Row& new_row, const RowPosition& pos,
                                 RowPosition* wait_pos) const {
  if (idx.IsSearch()) {
    return AddSearchPostings(txn, idx, new_row, pos);
  }
  BPlusTree bpt(idx.pid_);
  const std::string key = idx.GenerateKey(new_row);
  if (key.size() > kMaxIndexKeyBytes) {
    return StatusError(StatusCode::kTooBigData,
                       "index key exceeds maximum size");
  }
  // Most indexes have no INCLUDE columns; avoid the per-insert vector
  // allocation in that common case.
  Row include;
  if (!idx.sc_.include_.empty()) {
    std::vector<Value> include_values;
    include_values.reserve(idx.sc_.include_.size());
    for (const auto& in : idx.sc_.include_) {
      if (in >= new_row.values_.size()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "index INCLUDE column out of range");
      }
      include_values.push_back(new_row[in]);
    }
    include = Row(std::move(include_values));
  }
  // NULL-bearing keys use the multi-value list encoding even for a UNIQUE
  // index: SQL says NULL != NULL, so two rows with a NULL key must both be
  // insertable, while the single-value encoding would collide on the shared
  // NULL key image and reject the second row with kDuplicates.
  const bool key_has_null = KeyHasNull(idx, new_row);
  if (idx.StoresSingleValue() && !key_has_null) {
    // LSM index value is encoded pair<RowPosition, vector<Value>>.
    IndexValueType val;
    val.pos = pos;
    val.include = include;
    ASSIGN_OR_RETURN(std::string, encoded, TryEncode(val));
    const Status ins = bpt.Insert(txn, key, encoded);
    if (ins == Status::kDuplicates) {
      StatusOr<std::string> existing_value = bpt.Read(txn, key);
      if (!existing_value.HasValue()) {
        if (existing_value.GetStatus() != Status::kNotExists) {
          return existing_value.GetStatus();
        }
        RETURN_IF_FAIL(bpt.Insert(txn, key, encoded));
      } else {
        std::string_view existing_data = existing_value.Value();
        ASSIGN_OR_RETURN(IndexValueType, existing,
                         Decode<IndexValueType>(existing_data));
        if (existing.pos == pos) {
          if (existing.include != include) {
            RETURN_IF_FAIL(bpt.Update(txn, key, encoded));
          }
        } else {
          if (txn.HasForeignWriteIntent(existing.pos)) {
            if (wait_pos != nullptr) {
              *wait_pos = existing.pos;
            }
            return Status::kDuplicates;
          }
          StatusOr<Row> conflicting = ReadLatest(txn, existing.pos);
          if (!conflicting.HasValue()) {
            if (conflicting.GetStatus() != Status::kNotExists) {
              return conflicting.GetStatus();
            }
          } else if (SameIndexKey(idx, conflicting.Value(), new_row)) {
            return Status::kDuplicates;
          }
          RETURN_IF_FAIL(bpt.Update(txn, key, encoded));
        }
      }
    } else {
      RETURN_IF_FAIL(ins);
    }
  } else if (CompositeNonUniqueIndexWritesEnabled() &&
             !idx.RetainsDeletedEntries()) {
    // Composite SQL key `(memcomparable_key || 0xFE || BE64(page_id) ||
    // BE16(slot))` eliminates O(K^2) value-list RMW on duplicate and NULL keys.
    const std::string comp_key = LsmIndex::EncodeSqlCompositeKey(key, pos);
    if (comp_key.size() > kMaxIndexKeyBytes) {
      return StatusError(StatusCode::kTooBigData,
                         "index key exceeds maximum size");
    }
    std::string encoded_include;
    if (!idx.sc_.include_.empty()) {
      ASSIGN_OR_RETURN(std::string, encoded, TryEncode(include));
      encoded_include = std::move(encoded);
    }
    const Status ins = bpt.Insert(txn, comp_key, encoded_include);
    if (ins == Status::kDuplicates) {
      StatusOr<std::string> existing_value = bpt.Read(txn, comp_key);
      if (!existing_value.HasValue()) {
        if (existing_value.GetStatus() != Status::kNotExists) {
          return existing_value.GetStatus();
        }
        RETURN_IF_FAIL(bpt.Insert(txn, comp_key, encoded_include));
      } else if (existing_value.Value() != encoded_include) {
        RETURN_IF_FAIL(bpt.Update(txn, comp_key, encoded_include));
      }
    } else {
      RETURN_IF_FAIL(ins);
    }
  } else {
    // LSM index value is encoded vector<pair<RowPosition, vector<Value>>>.
    StatusOr<std::string> existing_value = bpt.Read(txn, key);
    if (existing_value.HasValue()) {
      std::string_view existing_data = existing_value.Value();
      ASSIGN_OR_RETURN(std::vector<IndexValueType>, rps,
                       Decode<std::vector<IndexValueType>>(existing_data));
      if (idx.IsUnique() && !key_has_null) {
        for (IndexValueType& value : rps) {
          if (value.pos == pos) {
            // An UPDATE whose key did not change needs no second entry. The
            // heap supplies the versioned row; update the latest unversioned
            // INCLUDE columns in place if they changed.
            if (value.include != include) {
              value.include = include;
              ASSIGN_OR_RETURN(std::string, encoded, TryEncode(rps));
              RETURN_IF_FAIL(bpt.Update(txn, key, encoded));
            }
            return Status::kSuccess;
          }
          if (txn.HasForeignWriteIntent(value.pos)) {
            if (wait_pos != nullptr) {
              *wait_pos = value.pos;
            }
            return Status::kDuplicates;
          }
          // A retained entry only blocks this insert if the row it points
          // at STILL owns this key at the latest committed head: an UPDATE
          // that moved the row to a different key leaves the old entry behind
          // for old snapshots, and the key here is free.
          StatusOr<Row> conflicting = ReadLatest(txn, value.pos);
          if (!conflicting.HasValue()) {
            if (conflicting.GetStatus() != Status::kNotExists) {
              return conflicting.GetStatus();
            }
          } else if (SameIndexKey(idx, conflicting.Value(), new_row)) {
            return Status::kDuplicates;
          }
        }
      }
      rps.push_back({pos, include});
      ASSIGN_OR_RETURN(std::string, encoded, TryEncode(rps));
      RETURN_IF_FAIL(bpt.Update(txn, key, encoded));
    } else if (existing_value.GetStatus() == Status::kNotExists) {
      std::vector<IndexValueType> rps{{pos, include}};
      ASSIGN_OR_RETURN(std::string, encoded, TryEncode(rps));
      RETURN_IF_FAIL(bpt.Insert(txn, key, encoded));
    } else {
      // A failed read (kIOError/kCorrupt/...) is not "key absent": treating
      // it as such would insert a duplicate/orphan entry and report success.
      return existing_value.GetStatus();
    }
  }
  return Status::kSuccess;
}

Status Table::IndexDelete(Transaction& txn, const Index& idx,
                          const RowPosition& pos) const {
  ASSIGN_OR_RETURN(Row, original_row, Read(txn, pos));
  return IndexDelete(txn, idx, pos, original_row);
}

Status Table::IndexDelete(Transaction& txn, const Index& idx,
                          const RowPosition& pos, const Row& original_row) {
  // IndexDelete carries no unique-check: unlike IndexInsert there is no
  // read-modify-write pair that needs the gate for correctness -- the gate
  // here only serializes structure-boundary ops against index readers.
  // The escalation loop mirrors IndexInsert's: an in-gate drain-budget
  // expiry re-runs the tree op gate-free instead of surfacing a bare
  // kNoSpace for what is a contention artifact.
  const bool drain_retry_disabled =
      (TransactionManager::ReservationBisectMode() == 5);
  for (int escalation = 0;; ++escalation) {
    if (!drain_retry_disabled && txn.HasForeignIndexReservations()) {
      const Status drained =
          txn.WaitAllIndexReservationsDrain(std::chrono::milliseconds(250));
      if (!drained.ok() &&
          (drained.GetCode() != StatusCode::kConflicts || txn.IsWounded())) {
        return drained;
      }
    }
    auto index_write_guard = txn.AcquireIndexWriteGuard(idx.Root());
    Status status = IndexDeleteGuarded(txn, idx, pos, original_row);
    index_write_guard.unlock();
    const bool drain_exhausted = txn.ConsumeIndexReservationDrainExhausted();
    if (status == Status::kSuccess || drain_retry_disabled ||
        !drain_exhausted || escalation >= kMaxIndexEscalations) {
      return status;
    }
    const Status drained =
        txn.WaitAllIndexReservationsDrain(kIndexEscalationDrainBudget);
    if (drained != Status::kSuccess) {
      return StatusError(StatusCode::kConflicts,
                         "index-undo reservation drain timed out; retry");
    }
  }
}

Status Table::IndexDeleteGuarded(Transaction& txn, const Index& idx,
                                 const RowPosition& pos,
                                 const Row& original_row) {
  BPlusTree bpt(idx.pid_);
  const std::string key = idx.GenerateKey(original_row);
  if (idx.RetainsDeletedEntries()) {
    // Keep the key -> RowPosition edge.  RowPage MVCC decides whether the
    // pointed version is visible, which makes the same index usable by both
    // a pre-delete reader and a post-delete reader without a table scan.
    return Status::kSuccess;
  }
  txn.MarkIndexKeysChanged(idx.Root(), key);
  // Rows whose key bears a NULL were inserted through the multi-value list
  // encoding (see IndexInsert); deleting them must read that list, not the
  // single-value image, or the stale entry keeps blocking scans.
  if (idx.StoresSingleValue() && !KeyHasNull(idx, original_row)) {
    RETURN_IF_FAIL(bpt.Delete(txn, key));
  } else {
    if (CompositeNonUniqueIndexWritesEnabled()) {
      const std::string comp_key = LsmIndex::EncodeSqlCompositeKey(key, pos);
      const Status comp_del = bpt.Delete(txn, comp_key);
      if (comp_del == Status::kSuccess) {
        return Status::kSuccess;
      }
      if (comp_del != Status::kNotExists) {
        return comp_del;
      }
      // Fall through to legacy blob deletion for rows written before
      // composite mode or rebuilt by Database::CompactTableImpl.
    }
    StatusOr<std::string> existing_data = bpt.Read(txn, key);
    if (!existing_data.HasValue()) {
      if (existing_data.GetStatus() == Status::kNotExists) {
        return Status::kSuccess;
      }
      return existing_data.GetStatus();
    }
    ASSIGN_OR_RETURN(
        std::vector<IndexValueType>, values,
        Decode<std::vector<IndexValueType>>(existing_data.Value()));
    std::erase_if(values,
                  [&](const IndexValueType& v) { return v.pos == pos; });
    if (values.empty()) {
      RETURN_IF_FAIL(bpt.Delete(txn, key));
    } else {
      ASSIGN_OR_RETURN(std::string, encoded, TryEncode(values));
      RETURN_IF_FAIL(bpt.Update(txn, key, encoded));
    }
  }
  return Status::kSuccess;
}

Iterator Table::BeginFullScan(Transaction& txn,
                              const TableScanOptions& options) const {
  // FullScanIterator's ctors are private with Table as friend, so make_unique
  // is unavailable; the unique_ptr is built from new inside this member and
  // Iterator's explicit adopting ctor never throws.
  auto owned = std::unique_ptr<FullScanIterator>(new FullScanIterator(
      this, &txn, options.projection, options.key_filter, options.key_column,
      options.peek_compares, options.lock_rows, options.wait_for_write_intent,
      options.runtime_filter, options.runtime_filter_type,
      options.typed_batches_only));
  return Iterator(owned.release());
}

// |pages| is borrowed by const reference, never moved out: FullScanIterator
// copies the page list it needs, so callers can reuse their ScanMorsel.
Iterator Table::BeginMorselScan(
    Transaction& txn, const ScanMorsel& pages,
    std::optional<std::vector<slot_t>> projection,
    const std::unordered_set<int64_t>* key_filter,
    std::optional<slot_t> key_column,
    const std::vector<IntegerPeekCompare>* peek_compares,
    const RuntimeFilterGroup* runtime_filter,
    ValueType runtime_filter_type) const {
  auto owned = std::unique_ptr<FullScanIterator>(new FullScanIterator(
      this, &txn, pages, std::move(projection), key_filter, key_column,
      peek_compares, runtime_filter, runtime_filter_type));
  return Iterator(owned.release());
}

std::shared_ptr<const LSTableStore> Table::GetLSTableStore() const {
  if (incarnation_state_ == nullptr) {
    return nullptr;
  }
  return std::static_pointer_cast<const LSTableStore>(
      incarnation_state_->GetLSTableStoreRaw());
}

void Table::SetLSTableStore(  // NOLINT(readability-make-member-function-const):
                              // explicit mutation API
    std::shared_ptr<const LSTableStore> store) {
  RefillLSTableStore(std::move(store));
}

void Table::RefillLSTableStore(
    std::shared_ptr<const LSTableStore> store) const {
  if (incarnation_state_ != nullptr) {
    incarnation_state_->SetLSTableStoreRaw(std::move(store));
  }
}

std::shared_ptr<const LSTableStore> Table::GetProjectedLSTableStore() const {
  return incarnation_state_ == nullptr
             ? nullptr
             : std::static_pointer_cast<const LSTableStore>(
                   incarnation_state_->GetProjectedLSTableStoreRaw());
}

void Table::
    SetProjectedLSTableStore(  // NOLINT(readability-make-member-function-const):
                               // explicit mutation API
        std::shared_ptr<const LSTableStore> store) {
  RefillProjectedLSTableStore(std::move(store));
}

void Table::RefillProjectedLSTableStore(
    std::shared_ptr<const LSTableStore> store) const {
  if (incarnation_state_ != nullptr) {
    incarnation_state_->SetProjectedLSTableStoreRaw(std::move(store));
  }
}

std::shared_ptr<const LSTableColumnCacheEntry> Table::GetCachedLSTableColumn(
    slot_t col, uint64_t generation) const {
  return incarnation_state_ == nullptr
             ? nullptr
             : std::static_pointer_cast<const LSTableColumnCacheEntry>(
                   incarnation_state_->GetCachedColumnRaw(col, generation));
}

void Table::RefillCachedLSTableColumn(
    slot_t col, uint64_t generation, size_t bytes,
    std::shared_ptr<const LSTableColumnCacheEntry> entry,
    std::shared_ptr<const std::atomic<size_t>> dynamic_bytes) const {
  if (incarnation_state_ != nullptr) {
    incarnation_state_->PutCachedColumnRaw(
        col, generation, bytes, std::move(entry), std::move(dynamic_bytes));
  }
}

std::shared_ptr<const LSTableStore> Table::GetCachedLSTableView(
    uint64_t generation, const std::vector<uint32_t>& projection) const {
  return incarnation_state_ == nullptr
             ? nullptr
             : std::static_pointer_cast<const LSTableStore>(
                   incarnation_state_->GetCachedViewRaw(generation,
                                                        projection));
}

void Table::RefillCachedLSTableView(
    uint64_t generation, std::vector<uint32_t> projection,
    std::shared_ptr<const LSTableStore> store) const {
  if (incarnation_state_ != nullptr) {
    incarnation_state_->PutCachedViewRaw(generation, std::move(projection),
                                         std::move(store));
  }
}

std::shared_ptr<const LSTableBlockLayout> Table::GetLSTableBlockLayout(
    uint64_t generation) const {
  return incarnation_state_ == nullptr
             ? nullptr
             : std::static_pointer_cast<const LSTableBlockLayout>(
                   incarnation_state_->GetBlockLayoutRaw(generation));
}

void Table::RefillLSTableBlockLayout(
    uint64_t generation,
    std::shared_ptr<const LSTableBlockLayout> layout) const {
  if (incarnation_state_ != nullptr) {
    incarnation_state_->PutBlockLayoutRaw(generation, std::move(layout));
  }
}

bool Table::LSTableColumnRejected(slot_t col, uint64_t generation) const {
  return incarnation_state_ != nullptr &&
         incarnation_state_->ColumnRejected(col, generation);
}

void Table::NoteLSTableColumnRejected(slot_t col, uint64_t generation) const {
  if (incarnation_state_ != nullptr) {
    incarnation_state_->RejectColumn(col, generation);
  }
}

size_t Table::EvictIdleColumnarHeadroom(size_t target_bytes) const {
  return incarnation_state_ == nullptr
             ? size_t{0}
             : incarnation_state_->EvictIdleColumnsForHeadroom(target_bytes);
}

size_t Table::CachedColumnCountForTest() const {
  return incarnation_state_ == nullptr
             ? size_t{0}
             : incarnation_state_->CachedColumnCountForTest();
}

std::shared_ptr<const TlcsFile> Table::GetBackingTlcsStore() const {
  if (incarnation_state_ == nullptr) {
    return nullptr;
  }
  return std::static_pointer_cast<const TlcsFile>(
      incarnation_state_->GetBackingTlcsStoreRaw());
}

std::shared_ptr<const TablePageDirectory> Table::GetCleanPageDirectory() const {
  if (incarnation_state_ == nullptr) {
    return nullptr;
  }
  return std::static_pointer_cast<const TablePageDirectory>(
      incarnation_state_->GetCleanPageDirectoryRaw());
}

void Table::
    SetCleanPageDirectory(  // NOLINT(readability-make-member-function-const):
                            // explicit mutation API
        std::shared_ptr<const TablePageDirectory> dir) {
  RefillCleanPageDirectory(std::move(dir));
}

void Table::RefillCleanPageDirectory(
    std::shared_ptr<const TablePageDirectory> dir) const {
  if (incarnation_state_ != nullptr) {
    incarnation_state_->SetCleanPageDirectoryRaw(std::move(dir));
  }
}

void Table::
    SetBackingTLCSStore(  // NOLINT(readability-make-member-function-const):
                          // explicit mutation API
        std::shared_ptr<const TlcsFile> store) {
  RefillBackingTLCSStore(std::move(store));
}

void Table::RefillBackingTLCSStore(
    std::shared_ptr<const TlcsFile> store) const {
  if (incarnation_state_ != nullptr) {
    std::shared_ptr<const LSTableStore> res =
        store != nullptr ? store->ResidentStore() : nullptr;
    incarnation_state_->SetBackingTLCSStoreRaw(std::move(store));
    incarnation_state_->SetProjectedLSTableStoreRaw(nullptr);
    if (res != nullptr) {
      incarnation_state_->SetLSTableStoreRaw(std::move(res));
    } else {
      incarnation_state_->SetLSTableStoreRaw(nullptr);
    }
  }
}

uint64_t Table::BackingColumnarRowCount() const {
  if (const auto tlcs = GetBackingTlcsStore(); tlcs != nullptr) {
    return tlcs->TotalRows();
  }
  if (const auto lstable = GetLSTableStore(); lstable != nullptr) {
    return lstable->total_rows;
  }
  return 0;
}

Status Table::EnsurePageHydratedIfStub(Transaction& txn, page_id_t pid) const {
  if (pid == 0) {
    return Status::kSuccess;
  }
  ASSIGN_OR_RETURN(PageRef, page, txn.GetPageManager()->GetPage(pid, true));
  if (page.IsNull() || page->Type() != PageType::kRowPage ||
      !page->body.row_page.IsColumnarStub()) {
    return Status::kSuccess;
  }
  page.PageUnlock();
  std::shared_ptr<const TlcsFile> tlcs = GetBackingTlcsStore();
  if (tlcs == nullptr) {
    return StatusError(StatusCode::kNotExists,
                       "columnar stub page missing backing tlcs store");
  }
  std::vector<std::string> encoded_rows;
  RETURN_IF_FAIL(
      tlcs->DecodeBlockEncodedRowsByPid(pid, schema_, &encoded_rows));
  return txn.GetPageManager()->HydrateColumnarStubPage(pid,
                                                       std::move(encoded_rows));
}

StatusOr<Row> Table::ReadFromStub(Transaction& txn, RowPosition pos) const {
  // A stub holds only the CURRENT compacted image with no version chain.
  // Enforce the physical-read entitlement here instead of relying on each
  // caller to remember it: a writer or a snapshot pinned behind a chain must
  // hydrate the page and use the ordinary MVCC path.
  if (!txn.IsReadOnly() || txn.HasPageVersionChains(pos.page_id)) {
    return StatusError(StatusCode::kConflicts,
                       "columnar stub read requires a read-only transaction "
                       "with no version chains on the page");
  }
  std::shared_ptr<const TlcsFile> tlcs = GetBackingTlcsStore();
  if (tlcs == nullptr) {
    return Status::kNotExists;
  }
  Row row;
  RETURN_IF_FAIL(tlcs->ReadRowByPid(pos.page_id, pos.slot, schema_, &row));
  return row;
}

Status Table::ReadEncodedFromStub(RowPosition pos, std::string* out) const {
  std::shared_ptr<const TlcsFile> tlcs = GetBackingTlcsStore();
  if (tlcs == nullptr) {
    return StatusError(StatusCode::kNotExists,
                       "columnar stub page missing backing tlcs store");
  }
  return tlcs->ReadEncodedRowByPid(pos.page_id, pos.slot, schema_, out);
}

std::shared_ptr<const LSTableStore> Table::RebuildLSTableStore(
    Transaction& txn) const {
  return BuildLSTableStore(txn, *this);
}

StatusOr<std::shared_ptr<const TableChainOrdinals>> Table::ChainOrdinals(
    Transaction& txn) const {
  PageManager* const pm = txn.GetPageManager();
  const uint64_t epoch = pm->RowChainEpoch();
  if (incarnation_state_ != nullptr) {
    auto cached = std::static_pointer_cast<const TableChainOrdinals>(
        incarnation_state_->GetChainOrdinalsRaw());
    if (cached != nullptr && cached->epoch == epoch &&
        cached->first_pid == first_pid_) {
      return cached;
    }
  }
  auto built = std::make_shared<TableChainOrdinals>();
  built->epoch = epoch;
  built->first_pid = first_pid_;
  for (page_id_t pid = first_pid_; pid != 0;) {
    const size_t ordinal = built->ordinal.size();
    if (!built->ordinal.emplace(pid, ordinal).second) {
      return StatusError(
          StatusCode::kCorrupt,
          "table page chain cycle at page " + std::to_string(pid));
    }
    ASSIGN_OR_RETURN(PageRef, page, pm->GetPage(pid, true));
    if (page.IsNull() || page->Type() != PageType::kRowPage) {
      return StatusError(
          StatusCode::kCorrupt,
          "table page chain reached a non-row page " + std::to_string(pid));
    }
    const page_id_t next = page->body.row_page.next_page_id_;
    page.PageUnlock();
    pid = next;
  }
  // Publish only if no chain changed during the walk.
  if (incarnation_state_ != nullptr && pm->RowChainEpoch() == epoch) {
    incarnation_state_->SetChainOrdinalsRaw(built);
  }
  return std::shared_ptr<const TableChainOrdinals>(std::move(built));
}

std::vector<Table::ScanMorsel> Table::BuildScanMorsels(
    Transaction& txn, size_t pages_per_morsel, Status* status_out) const {
  // Every failure marks the transaction failed AND reports why: an empty
  // morsel list is otherwise indistinguishable from an empty table, and a
  // caller that only looked at the list silently answered COUNT(*) = 0.
  const auto fail = [&](Status st) {
    if (status_out != nullptr) {
      *status_out = std::move(st);
    } else {
      txn.MarkFailed();
    }
    return std::vector<ScanMorsel>{};
  };
  if (status_out != nullptr) {
    *status_out = Status::kSuccess;
  }
  StatusOr<TableLease> lease = AcquireLease(txn.ID());
  if (!lease.HasValue()) {
    return fail(lease.GetStatus());
  }
  pages_per_morsel = std::max<size_t>(1, pages_per_morsel);
  if (txn.IsReadOnly() && !txn.IsFailed() && !RowsRewrittenInPlace()) {
    std::shared_ptr<const LSTableStore> store =
        GetOrBuildLSTableStore(txn, *this, /*allow_lazy_build=*/false);
    auto slice_pids_to_morsels = [&](const std::vector<page_id_t>& pids) {
      std::vector<ScanMorsel> morsels;
      morsels.reserve((pids.size() + pages_per_morsel - 1) / pages_per_morsel);
      for (const page_id_t pid : pids) {
        if (morsels.empty() || morsels.back().size() == pages_per_morsel) {
          morsels.emplace_back();
          morsels.back().reserve(pages_per_morsel);
        }
        morsels.back().push_back(pid);
      }
      return morsels;
    };
    if (store != nullptr && !store->page_ids.empty()) {
      bool clean = true;
      if (txn.HasAnyPageVersionChains()) {
        for (const page_id_t pid : store->page_ids) {
          if (txn.HasPageVersionChains(pid)) {
            clean = false;
            break;
          }
        }
      }
      if (clean && store->layout_generation == LayoutGeneration()) {
        return slice_pids_to_morsels(store->page_ids);
      }
    }
    if (std::shared_ptr<const TlcsFile> tlcs = GetBackingTlcsStore();
        tlcs != nullptr && !txn.HasAnyPageVersionChains() &&
        tlcs->LayoutGeneration() == LayoutGeneration() &&
        tlcs->FirstPageId() == FirstPageId()) {
      std::vector<page_id_t> pids;
      if (tlcs->CollectPageIds(&pids) == Status::kSuccess && !pids.empty()) {
        return slice_pids_to_morsels(pids);
      }
    }
    if (txn.HasAnyPageVersionChains()) {
      txn.SweepCommittedVersionChains();
    }
    if (std::shared_ptr<const TablePageDirectory> dir = GetCleanPageDirectory();
        dir != nullptr && !txn.HasAnyPageVersionChains() &&
        dir->layout_generation != 0 &&
        dir->layout_generation == LayoutGeneration() &&
        dir->first_pid == FirstPageId() && !dir->page_ids.empty()) {
      return slice_pids_to_morsels(dir->page_ids);
    }
  }
  const uint64_t gen_before = LayoutGeneration();
  const bool can_cache_dir = txn.IsReadOnly() && !txn.IsFailed() &&
                             !RowsRewrittenInPlace() &&
                             !txn.HasAnyPageVersionChains() && gen_before != 0;
  bool saw_invisible_tail = false;
  std::vector<ScanMorsel> morsels;
  page_id_t page_id = first_pid_;
  std::unordered_set<page_id_t> visited;
  while (page_id != 0) {
    if (!visited.insert(page_id).second) {
      return fail(StatusError(
          StatusCode::kCorrupt,
          "table page chain cycle at page " + std::to_string(page_id)));
    }
    StatusOr<PageRef> page = txn.GetPageManager()->GetPage(page_id, true);
    if (!page.HasValue()) {
      return fail(page.GetStatus());
    }
    if (page.Value().IsNull() || page.Value()->Type() != PageType::kRowPage) {
      return fail(StatusError(StatusCode::kCorrupt,
                              "table page chain reached a non-row page " +
                                  std::to_string(page_id)));
    }
    const page_id_t predecessor = page_id;
    const page_id_t next_page = page.Value()->body.row_page.next_page_id_;
    if (next_page == 0) {
      if (morsels.empty() || morsels.back().size() == pages_per_morsel) {
        morsels.emplace_back();
        morsels.back().reserve(pages_per_morsel);
      }
      morsels.back().push_back(predecessor);
      page.Value().PageUnlock();
      break;
    }
    const Status visible = txn.GetPageManager()->CheckTableTailPage(
        txn.ID(), first_pid_, next_page);
    if (visible != Status::kSuccess &&
        txn.GetPageManager()->TailPageInvisibleToSnapshot(txn, first_pid_,
                                                          next_page)) {
      // The rest of the chain is another transaction's uncommitted growth.
      saw_invisible_tail = true;
      if (morsels.empty() || morsels.back().size() == pages_per_morsel) {
        morsels.emplace_back();
        morsels.back().reserve(pages_per_morsel);
      }
      morsels.back().push_back(predecessor);
      page.Value().PageUnlock();
      break;
    }
    if (visible != Status::kSuccess) {
      page.Value().PageUnlock();
      const Status waited = txn.GetPageManager()->WaitForTableTailPage(
          txn, first_pid_, next_page);
      if (waited != Status::kSuccess) {
        return fail(waited);
      }
      visited.erase(predecessor);
      page_id = predecessor;
      continue;
    }
    if (morsels.empty() || morsels.back().size() == pages_per_morsel) {
      morsels.emplace_back();
      morsels.back().reserve(pages_per_morsel);
    }
    morsels.back().push_back(predecessor);
    page_id = next_page;
  }
  if (can_cache_dir && !saw_invisible_tail && !morsels.empty() &&
      !txn.HasAnyPageVersionChains() && LayoutGeneration() == gen_before) {
    auto dir = std::make_shared<TablePageDirectory>();
    dir->layout_generation = gen_before;
    dir->first_pid = first_pid_;
    size_t total_pids = 0;
    for (const auto& m : morsels) {
      total_pids += m.size();
    }
    dir->page_ids.reserve(total_pids);
    for (const auto& m : morsels) {
      dir->page_ids.insert(dir->page_ids.end(), m.begin(), m.end());
    }
    RefillCleanPageDirectory(std::move(dir));
  }
  return morsels;
}

std::shared_ptr<const Table::IntegerKeyCounts> Table::TryReadIntegerKeyCounts(
    Transaction& txn, const std::vector<ScanMorsel>& morsels, slot_t column,
    int64_t minimum, size_t span) const {
  return ReadIntegerKeyCounts(txn, morsels, column, minimum, span, false);
}

std::shared_ptr<const Table::IntegerKeyCounts>
Table::FindCachedIntegerKeyCounts(Transaction& txn, slot_t column,
                                  int64_t minimum, size_t span) const {
  return ReadIntegerKeyCounts(txn, {}, column, minimum, span, true);
}

std::shared_ptr<const Table::IntegerKeyCounts> Table::ReadIntegerKeyCounts(
    Transaction& txn, const std::vector<ScanMorsel>& morsels, slot_t column,
    int64_t minimum, size_t span, bool cached_pages_only) const {
  // This is an exact physical projection, never an optimizer estimate. Just
  // like FullScanIterator's physical path, every page must have no MVCC
  // chains while its content latch is held. A stable layout generation
  // rejects a mutation crossing the pass; page LSNs also cover runtime undo.
  constexpr size_t kCacheBytes = size_t{1024} * 1024;
  if (!txn.IsReadOnly() || txn.IsFailed() || !incarnation_state_ || span == 0 ||
      span > 65536 ||
      static_cast<platform::Int128>(minimum) + span - 1 >
          std::numeric_limits<int64_t>::max() ||
      column >= schema_.ColumnCount() ||
      schema_.GetColumn(column).Type() != ValueType::kInt64 ||
      schema_.GetColumn(column).IsUnsigned()) {
    return nullptr;
  }
  auto lease = AcquireLease(txn.ID());
  if (!lease.HasValue()) {
    return nullptr;
  }
  size_t pages = 0;
  for (const auto& morsel : morsels) {
    if (morsel.size() >
        (kCacheBytes / sizeof(std::pair<page_id_t, lsn_t>)) - pages) {
      return nullptr;
    }
    pages += morsel.size();
  }
  if ((pages * sizeof(std::pair<page_id_t, lsn_t>)) +
          (span * sizeof(uint64_t)) >
      kCacheBytes) {
    return nullptr;
  }
  struct Cache {
    std::weak_ptr<TableIncarnation> owner;
    uint64_t generation{};
    page_id_t head{};
    slot_t column{};
    int64_t minimum{};
    size_t span{};
    std::vector<std::pair<page_id_t, lsn_t>> stamps;
    std::shared_ptr<const IntegerKeyCounts> counts;
  };
  // One entry per caller thread. Replacing a table/domain drops the old
  // entry; no SQL text, dimension payload, or query result is retained.
  thread_local Cache cache;
  const uint64_t generation = LayoutGeneration();
  const bool matching =
      cache.counts && cache.owner.lock() == incarnation_state_ &&
      cache.generation == generation && cache.head == first_pid_ &&
      cache.column == column && cache.minimum == minimum && cache.span == span;
  if (cached_pages_only) {
    if (!matching) {
      return nullptr;
    }
    page_id_t expected = first_pid_;
    for (const auto& [pid, lsn] : cache.stamps) {
      if (pid != expected) {
        return nullptr;
      }
      auto page = txn.GetPageManager()->GetPage(pid, true);
      if (!page.HasValue() || page.Value().IsNull() ||
          page.Value()->Type() != PageType::kRowPage ||
          txn.HasPageVersionChains(pid)) {
        return nullptr;
      }
      if (page.Value()->PageLSN() != lsn) {
        cache.counts.reset();
        return nullptr;
      }
      expected = page.Value()->body.row_page.next_page_id_;
    }
    if (expected != 0 || generation != LayoutGeneration() || txn.IsFailed()) {
      return nullptr;
    }
    return cache.counts;
  }
  const bool hit = matching && cache.stamps.size() == pages;
  auto counts = hit ? nullptr : std::make_shared<IntegerKeyCounts>();
  if (counts) {
    counts->counts.assign(span, 0);
  }
  std::vector<std::pair<page_id_t, lsn_t>> stamps;
  if (!hit) {
    stamps.reserve(pages);
  }
  size_t index = 0;
  page_id_t expected_page = first_pid_;
  Row row;
  const std::vector<slot_t> projection{column};
  for (const auto& morsel : morsels) {
    for (page_id_t pid : morsel) {
      auto ref = txn.GetPageManager()->GetPage(pid, true);
      if (!ref.HasValue() || ref.Value().IsNull() ||
          ref.Value()->Type() != PageType::kRowPage ||
          txn.HasPageVersionChains(pid)) {
        return nullptr;
      }
      const Page& page = *ref.Value();
      if (pid != expected_page) {
        return nullptr;
      }
      if (page.body.row_page.IsColumnarStub()) {
        // A TLCS stub page carries no physical row images: the logical rows
        // live in the backing columnar store, so projecting them here would
        // silently count zero rows. Fall back to the snapshot scan.
        return nullptr;
      }
      expected_page = page.body.row_page.next_page_id_;
      if (hit) {
        if (cache.stamps[index++] != std::pair{pid, page.PageLSN()}) {
          cache.counts.reset();
          return nullptr;
        }
        continue;
      }
      stamps.emplace_back(pid, page.PageLSN());
      const RowPage& rows = page.body.row_page;
      for (slot_t slot = 0; slot < rows.RowMax(); ++slot) {
        const std::string_view image = rows.GetRow(slot);
        if (image.empty()) {
          continue;
        }
        const auto decoded = row.TryDeserializeProjected(
            image.data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
            schema_, projection);
        if (!decoded.HasValue() || decoded.Value() > image.size() ||
            row.Count() != 1) {
          return nullptr;
        }
        ++counts->rows;
        if (row[0].IsNull()) {
          continue;
        }
        const uint64_t offset = static_cast<uint64_t>(row[0].value.int_value) -
                                static_cast<uint64_t>(minimum);
        if (offset < span) {
          ++counts->counts[offset];
        }
      }
    }
  }
  if (expected_page != 0 || generation == 0 ||
      generation != LayoutGeneration() || txn.IsFailed()) {
    return nullptr;
  }
  if (hit) {
    return cache.counts;
  }
  cache = {.owner = incarnation_state_,
           .generation = generation,
           .head = first_pid_,
           .column = column,
           .minimum = minimum,
           .span = span,
           .stamps = std::move(stamps),
           .counts = counts};
  return counts;
}

Iterator Table::BeginIndexScan(Transaction& txn, const Index& index,
                               const Value& begin, const Value& end,
                               bool ascending) const {
  return BeginIndexScan(
      txn, index,
      begin.IsNull() ? std::vector<Value>{} : std::vector<Value>{begin},
      end.IsNull() ? std::vector<Value>{} : std::vector<Value>{end}, ascending);
}

Iterator Table::BeginIndexScan(Transaction& txn, const Index& index,
                               const std::vector<Value>& begin_key,
                               const std::vector<Value>& end_key,
                               bool ascending) const {
  // IndexScanIterator's vector-key ctor is public and Iterator's adopting
  // ctor never throws.
  auto owned = std::make_unique<IndexScanIterator>(*this, index, txn, begin_key,
                                                   end_key, ascending);
  return Iterator(owned.release());
}

std::unordered_map<slot_t, size_t> Table::AvailableKeyIndex() const {
  std::unordered_map<slot_t, size_t> ret;
  for (size_t i = 0; i < indexes_.size(); ++i) {
    // Skip key-less indexes instead of reading key_[0] out of bounds.
    if (indexes_[i].sc_.key_.empty()) {
      continue;
    }
    ret.emplace(indexes_[i].sc_.key_[0], i);
  }
  return ret;
}

Encoder& operator<<(Encoder& e, const VectorIndexEntry& v) {
  e << v.sc << v.dim << v.params.m << v.params.ef_construction
    << v.params.ef_search << v.params.seed << v.generation;
  return e;
}

Decoder& operator>>(Decoder& d, VectorIndexEntry& v) {
  v.graph.reset();
  d >> v.sc >> v.dim >> v.params.m >> v.params.ef_construction >>
      v.params.ef_search >> v.params.seed >> v.generation;
  return d;
}

std::ostream& operator<<(std::ostream& o, const VectorIndexEntry& v) {
  o << "VectorIndexEntry(sc=" << v.sc << ", dim=" << v.dim
    << ", m=" << v.params.m << ", ef_construction=" << v.params.ef_construction
    << ", ef_search=" << v.params.ef_search << ")";
  return o;
}

bool Table::operator==(const Table& rhs) const {
  return schema_ == rhs.schema_ && first_pid_ == rhs.first_pid_ &&
         last_pid_ == rhs.last_pid_ && incarnation_ == rhs.incarnation_ &&
         indexes_ == rhs.indexes_ && search_indexes_ == rhs.search_indexes_ &&
         vector_indexes_ == rhs.vector_indexes_;
}

Encoder& operator<<(Encoder& e, const Table& t) {
  e << t.schema_ << t.first_pid_ << t.last_pid_ << t.indexes_ << t.incarnation_
    << t.search_indexes_;
  if (!t.vector_indexes_.empty()) {
    e << t.vector_indexes_;
  }
  return e;
}

std::ostream& operator<<(std::ostream& o, const Table& t) {
  // T2113: the Encoder form persists incarnation_ alongside the other four
  // fields, and the clustered-order proof (plan/full_scan_plan.hpp
  // ClusteredOrderColumn) keys off its layout generation plus the in-place
  // rewrite latch.  The old four-field dump showed two tables as equal
  // strings when their proof state differed -- print the persisted seed and
  // the live proof inputs.
  o << "Table(schema=" << t.schema_ << ", first_pid=" << t.first_pid_
    << ", last_pid=" << t.last_pid_ << ", incarnation=" << t.incarnation_;
  if (t.incarnation_state_ != nullptr) {
    o << ", layout_generation=" << t.incarnation_state_->LayoutGeneration()
      << ", rows_rewritten_in_place="
      << (t.incarnation_state_->RowsRewrittenInPlace() ? "true" : "false");
  }
  o << ", indexes=[";
  for (size_t i = 0; i < t.indexes_.size(); i++) {
    if (i != 0) {
      o << ", ";
    }
    o << t.indexes_[i];
  }
  o << "]";
  if (!t.search_indexes_.empty()) {
    o << ", search_indexes=[";
    for (size_t i = 0; i < t.search_indexes_.size(); i++) {
      if (i != 0) {
        o << ", ";
      }
      o << t.search_indexes_[i];
    }
    o << "]";
  }
  if (!t.vector_indexes_.empty()) {
    o << ", vector_indexes=[";
    for (size_t i = 0; i < t.vector_indexes_.size(); i++) {
      if (i != 0) {
        o << ", ";
      }
      o << t.vector_indexes_[i];
    }
    o << "]";
  }
  o << ")";
  return o;
}

Decoder& operator>>(Decoder& d, Table& t) {
  d >> t.schema_ >> t.first_pid_ >> t.last_pid_ >> t.indexes_;
  t.incarnation_ = 0;
  t.search_indexes_.clear();
  t.vector_indexes_.clear();
  // Optional trailing fields, oldest first. AtEnd() must not be asked again
  // once it reported the end: peek() past EOF sets failbit.
  if (!d.AtEnd()) {
    d >> t.incarnation_;
    if (!d.AtEnd()) {
      d >> t.search_indexes_;
      if (!d.AtEnd()) {
        d >> t.vector_indexes_;
      }
    }
  }
  return d;
}

Decoder& DecodeLegacyTable(Decoder& d, Table& t) {
  DecodeLegacySchema(d, t.schema_);
  d >> t.first_pid_ >> t.last_pid_ >> t.indexes_;
  t.incarnation_ = 0;
  t.search_indexes_.clear();
  t.vector_indexes_.clear();
  if (!d.AtEnd()) {
    d >> t.incarnation_;
    if (!d.AtEnd()) {
      d >> t.search_indexes_;
      if (!d.AtEnd()) {
        d >> t.vector_indexes_;
      }
    }
  }
  return d;
}

}  // namespace tinylamb
