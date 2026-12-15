/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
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
#include <tuple>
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
#include "common/scope_exit.hpp"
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
// Reject oversized LSM index keys at write time (< 64 MiB block cap).
constexpr size_t kMaxIndexKeyBytes = 16ULL * 1024ULL * 1024ULL;
std::atomic<bool> g_composite_non_unique_index_writes{true};
constexpr uint32_t kHnswSidecarMagic = 0x43534E48U;  // "HNSC"
constexpr uint32_t kHnswSidecarVersion = 1U;
constexpr size_t kHnswSidecarHeaderBytes = 40, kHnswSidecarShardCount = 64;

Status InvArg(std::string m) {
  return StatusError(StatusCode::kInvalidArgument, std::move(m));
}
Status Corrupt(std::string m) {
  return StatusError(StatusCode::kCorrupt, std::move(m));
}
Status IoErr(std::string m) {
  return StatusError(StatusCode::kIOError, std::move(m));
}
Status Conflict(std::string m) {
  return StatusError(StatusCode::kConflicts, std::move(m));
}
Status CheckKeySize(std::string_view key) {
  return key.size() > kMaxIndexKeyBytes
             ? StatusError(StatusCode::kTooBigData,
                           "index key exceeds maximum size")
             : Status::kSuccess;
}
Status FailTxn(Transaction& txn, Status st) {
  txn.MarkFailed();
  return st;
}
template <typename T, typename Getter>
std::shared_ptr<const T> IncGetPtr(const std::shared_ptr<TableIncarnation>& inc,
                                   Getter getter) {
  return inc == nullptr ? nullptr
                        : std::static_pointer_cast<const T>(((*inc).*getter)());
}

}  // namespace

Status Table::ValidateSingleColIndex(const IndexSchema& idx, ValueType req_type,
                                     bool require_vector,
                                     std::string_view label,
                                     std::string_view type_err) const {
  if (idx.key_.size() != 1 || !idx.include_.empty()) {
    return InvArg("a " + std::string(label) +
                  " index covers exactly one column");
  }
  if (idx.key_[0] >= schema_.ColumnCount()) {
    return InvArg(std::string(label) + " index column out of range");
  }
  const Column& col = schema_.GetColumn(idx.key_[0]);
  if (require_vector ? !col.IsVector() : col.Type() != req_type) {
    return InvArg(std::string(type_err));
  }
  return CheckIndexNameAvailable(idx.name_);
}

namespace {

template <typename T>
Status TakeInto(StatusOr<T>&& src, T* dst) {
  if (!src.HasValue()) {
    return src.GetStatus();
  }
  *dst = src.MoveValue();
  return Status::kSuccess;
}

template <typename K, typename V>
struct alignas(64) MapShard {
  std::mutex mu;
  std::unordered_map<K, V> entries;
};

template <typename K, typename V>
MapShard<K, V>& ShardFor(uint64_t h) {
  static std::array<MapShard<K, V>, kHnswSidecarShardCount> shards;
  return shards[static_cast<size_t>(h) & (kHnswSidecarShardCount - 1)];
}

struct PersistedHnswAnchor {
  std::weak_ptr<TableIncarnation> inc;
  std::string db_prefix;
  uint64_t expected_wal_lsn{0};
  uint64_t initial_gen{0};
};

struct HnswSingleflightEntry {
  std::condition_variable cv;
  bool in_flight{true};
  uint64_t built_generation{0};
  std::shared_ptr<const HnswIndex> graph;
  Status status{Status::kSuccess};
};

using HnswAnchorShard = MapShard<const TableIncarnation*, PersistedHnswAnchor>;
using HnswSingleflightShard =
    MapShard<std::string, std::shared_ptr<HnswSingleflightEntry>>;

HnswAnchorShard& AnchorShardFor(const TableIncarnation* inc) {
  return ShardFor<const TableIncarnation*, PersistedHnswAnchor>(
      SplitMix64(reinterpret_cast<uintptr_t>(inc)));
}

HnswSingleflightShard& SingleflightShardFor(const TableIncarnation* inc,
                                            std::string_view lower_name) {
  return ShardFor<std::string, std::shared_ptr<HnswSingleflightEntry>>(
      HashCombine64(SplitMix64(reinterpret_cast<uintptr_t>(inc)),
                    Fnv1a64(lower_name)));
}

std::string HexEncodeLowerName(std::string_view name) {
  constexpr std::string_view kHex = "0123456789abcdef";
  std::string out;
  out.reserve(name.size() * 2);
  for (unsigned char c : AsciiToLower(name)) {
    out.push_back(kHex[c >> 4]);
    out.push_back(kHex[c & 0x0F]);
  }
  return out;
}

Status DeserializeRowImageWithLatch(Transaction& txn, const Schema& schema,
                                    std::string_view read_row,
                                    PageRef* latch_to_release, Row* out) {
  if (Row::HasOutOfLineRefs(read_row)) {
    // Copy image and drop page latch BEFORE OutOfLineStore reads (lock order).
    const std::string owned_image(read_row);
    const TxnOutOfLineResolver resolver = txn.MakeOutOfLineResolver();
    if (latch_to_release != nullptr) {
      latch_to_release->PageUnlock();
    }
    return out->TryDeserializeWithResolver(owned_image, schema, &resolver)
        .GetStatus();
  }
  return out
      ->TryDeserialize(
          read_row.data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
          schema)
      .GetStatus();
}

template <typename T>
T SwapLe(T v) {
  if constexpr (sizeof(T) == 2) {
    return std::bit_cast<T>(htole16(std::bit_cast<uint16_t>(v)));
  } else if constexpr (sizeof(T) == 4) {
    return std::bit_cast<T>(htole32(std::bit_cast<uint32_t>(v)));
  } else if constexpr (sizeof(T) == 8) {
    return std::bit_cast<T>(htole64(std::bit_cast<uint64_t>(v)));
  }
  return v;
}

template <typename... Ts>
void AppendSidecarLeFields(std::string* dst, Ts... vals) {
  (..., [&] {
    const auto le = SwapLe(vals);
    dst->append(reinterpret_cast<const char*>(&le), sizeof(le));
  }());
}

bool ConsumeRawBytes(std::string_view* src, void* dst, size_t n) noexcept {
  if (src->size() < n) {
    return false;
  }
  std::memcpy(dst, src->data(), n);
  src->remove_prefix(n);
  return true;
}

template <typename... Ts>
bool ConsumeSidecarLeFields(std::string_view* src, Ts*... out) {
  return (... && [&] {
    Ts raw{};
    if (!ConsumeRawBytes(src, &raw, sizeof(Ts))) {
      return false;
    }
    *out = SwapLe(raw);
    return true;
  }());
}

bool WriteAllFd(int fd, const void* data, size_t len) {
  const auto* p = static_cast<const uint8_t*>(data);
  for (size_t done = 0; done < len;) {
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
  constexpr size_t kChargeBatchBytes = size_t{64} * 1024;
  auto sync_budget = [&](size_t next_elems, size_t next_str_bytes,
                         bool force) -> Status {
    const size_t approx_cap =
        (next_elems * sizeof(std::pair<RowPosition, std::string>)) +
        next_str_bytes;
    if ((!force && approx_cap < accounted_bytes + kChargeBatchBytes) ||
        approx_cap <= accounted_bytes) {
      return Status::kSuccess;
    }
    const size_t delta = approx_cap - accounted_bytes;
    if (!charge->TryAddWithReclaim(delta)) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "vector index build staging buffer exceeded storage "
                         "memory budget");
    }
    accounted_bytes += delta;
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

bool KeyHasNull(const Index& idx, const Row& row) {
  return std::ranges::any_of(idx.sc_.key_,
                             [&](slot_t c) { return row[c].IsNull(); });
}

Status ExtractIncludeValues(const Index& idx, const Row& row,
                            std::vector<Value>* out) {
  out->reserve(idx.sc_.include_.size());
  for (const slot_t col : idx.sc_.include_) {
    if (col >= row.values_.size()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "index INCLUDE column out of range");
    }
    out->push_back(row[col]);
  }
  return Status::kSuccess;
}

bool IndexVectorHasName(const auto& vec, std::string_view lower_name) {
  return std::ranges::any_of(vec, [&](const auto& existing) {
    return AsciiToLower(existing.sc_.name_) == lower_name;
  });
}

void LogCompensationFailure(Transaction& txn, std::string_view operation,
                            const Status& status) {
  if (status != Status::kSuccess) {
    LOG(WARN) << "Table compensation " << operation << " failed: " << status;
    txn.MarkFailed();
  }
}

StatusOr<PageRef> GetPageOrHeadChecked(PageManager* pm, page_id_t pid,
                                       page_id_t first_pid) {
  ASSIGN_OR_RETURN(PageRef, ref, pm->GetPage(pid));
  if (ref.IsNull() && pid != first_pid) {
    RETURN_IF_FAIL(TakeInto(pm->GetPage(first_pid), &ref));
  }
  if (ref.IsNull()) {
    return Corrupt("table head page is unreadable: " +
                   std::to_string(first_pid));
  }
  return ref;
}

StatusOr<PageRef> GetRowPageShared(PageManager* pm, page_id_t pid) {
  ASSIGN_OR_RETURN(PageRef, page, pm->GetPage(pid, true));
  if (page.IsNull() || page->Type() != PageType::kRowPage) {
    return Corrupt("table page chain reached a non-row page " +
                   std::to_string(pid));
  }
  return page;
}

Status DestroyUnlinkedPage(Transaction& txn, PageRef& page, std::string_view op,
                           bool unlock_after) {
  Page* dead = &*page;
  page.PageReleaseLatch();
  const Status st = txn.GetPageManager()->DestroyPage(txn, dead);
  if (unlock_after) {
    page.PageUnlock();
  }
  LogCompensationFailure(txn, op, st);
  return st;
}

bool KeyColumnChanged(const Value& a, const Value& b) {
  if (a.type != b.type) {
    return true;
  }
  switch (a.type) {
    case ValueType::kInt64:
      return a.IsUnsigned() != b.IsUnsigned() ||
             a.value.int_value != b.value.int_value;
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
    bool eq = false;
    if (a.type == ValueType::kArray || a.IsInterval() || b.IsInterval()) {
      eq = a.EncodeMemcomparableFormat() == b.EncodeMemcomparableFormat();
    } else if (a.type == ValueType::kDouble) {
      eq = a.value.double_value == b.value.double_value ||
           (std::isnan(a.value.double_value) &&
            std::isnan(b.value.double_value));
    } else if (a.type == ValueType::kVarChar &&
               index.sc_.KeyCollation(i) == Collation::kCaseInsensitive) {
      eq = FoldCaseForCollation(a.value.varchar_value) ==
           FoldCaseForCollation(b.value.varchar_value);
    } else {
      eq = !KeyColumnChanged(a, b);
    }
    if (!eq) {
      return false;
    }
  }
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
  std::erase_if(shard.entries,
                [](const auto& kv) { return kv.second.inc.expired(); });
  shard.entries[inc.get()] = {.inc = inc,
                              .db_prefix = std::move(db_prefix),
                              .expected_wal_lsn = expected_wal_lsn,
                              .initial_gen = initial_gen};
}

void Table::ClearPersistedHnswAnchor(const TableIncarnation* inc) {
  if (inc != nullptr) {
    HnswAnchorShard& shard = AnchorShardFor(inc);
    std::scoped_lock lock(shard.mu);
    shard.entries.erase(inc);
  }
}

std::string Table::HnswSidecarPath(std::string_view db_prefix,
                                   page_id_t first_pid,
                                   std::string_view index_name) {
  return std::string(db_prefix) + ".hnsw." + std::to_string(first_pid) + "." +
         HexEncodeLowerName(index_name);
}

Status Table::WriteHnswSidecar(const std::string& path, const HnswIndex& graph,
                               uint16_t dim, const HnswParams& params,
                               uint64_t wal_lsn) {
  std::string payload;
  RETURN_IF_FAIL(graph.Serialize(&payload));
  std::string header;
  header.reserve(kHnswSidecarHeaderBytes);
  AppendSidecarLeFields(&header, kHnswSidecarMagic, kHnswSidecarVersion,
                        wal_lsn, dim, params.m, params.ef_construction,
                        params.ef_search, params.seed,
                        static_cast<uint64_t>(payload.size()),
                        Crc32C(payload.data(), payload.size()));
  const std::string tmp_path = path + ".tmp";
  const int fd = platform::OpenFile(
      tmp_path,
      platform::OpenFlags{.mode = platform::OpenMode::kReadWrite,
                          .create = true,
                          .truncate = true},
      0644);
  if (fd < 0) {
    return IoErr("failed to open temp HNSW sidecar: " + tmp_path);
  }
  const bool wrote = WriteAllFd(fd, header.data(), header.size()) &&
                     WriteAllFd(fd, payload.data(), payload.size()) &&
                     platform::DataSync(fd) == 0;
  const int close_rc = platform::CloseFile(fd);
  std::error_code ec, rm_ec;
  if (!wrote || close_rc != 0) {
    std::filesystem::remove(tmp_path, rm_ec);
    return IoErr("failed to write HNSW sidecar: " + path);
  }
  std::filesystem::rename(tmp_path, path, ec);
  if (ec) {
    std::filesystem::remove(tmp_path, rm_ec);
    return IoErr("failed to rename HNSW sidecar: " + ec.message());
  }
  if (const auto parent = std::filesystem::path(path).parent_path();
      !parent.empty()) {
    (void)platform::SyncDirectory(parent);
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<HnswIndex>> Table::TryReadHnswSidecar(
    const std::string& path, uint16_t expected_dim,
    const HnswParams& expected_params, uint64_t expected_wal_lsn) {
  platform::MemoryMap mmap_file;
  if (mmap_file.Open(path) != 0) {
    return errno == ENOENT ? Status::kNotExists
                           : IoErr("failed to open HNSW sidecar: " + path);
  }
  std::string_view view(reinterpret_cast<const char*>(mmap_file.Data()),
                        mmap_file.Size());
  uint32_t magic = 0, version = 0, expected_crc = 0;
  uint64_t file_lsn = 0, payload_size = 0;
  uint16_t dim = 0;
  HnswParams params{};
  if (mmap_file.Size() < kHnswSidecarHeaderBytes ||
      !ConsumeSidecarLeFields(&view, &magic, &version, &file_lsn, &dim,
                              &params.m, &params.ef_construction,
                              &params.ef_search, &params.seed, &payload_size,
                              &expected_crc)) {
    return Corrupt("truncated HNSW sidecar header");
  }
  if (magic != kHnswSidecarMagic || version != kHnswSidecarVersion) {
    return Corrupt("invalid HNSW sidecar magic");
  }
  if (file_lsn != expected_wal_lsn) {
    return Conflict("stale HNSW sidecar WAL LSN mismatch");
  }
  if (dim != expected_dim || params != expected_params) {
    return Conflict("HNSW sidecar metadata mismatch");
  }
  if (payload_size != view.size()) {
    return Corrupt("HNSW sidecar payload length");
  }
  if (Crc32C(view.data(), view.size()) != expected_crc) {
    return Corrupt("HNSW sidecar checksum mismatch");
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
  std::error_code ec, rm_ec;
  for (std::filesystem::directory_iterator it(parent, ec), end;
       !ec && it != end; it.increment(ec)) {
    if (it->path().filename().string().starts_with(target_prefix)) {
      std::filesystem::remove(it->path(), rm_ec);
    }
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
  if (incarnation_state_ == nullptr || positions == nullptr || count == 0 ||
      (!incarnation_state_->HasVectorIndex() && vector_indexes_.empty())) {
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

struct TableInternal {
  static StatusOr<uint64_t> BeginBuildEpoch(const Table& t, Transaction& txn,
                                            std::optional<TableLease>* lease,
                                            bool enable_vector_delta = false) {
    ASSIGN_OR_RETURN(TableLease, l, t.AcquireLease(txn.ID()));
    *lease = std::move(l);
    if (enable_vector_delta && t.incarnation_state_ != nullptr) {
      t.incarnation_state_->EnableVectorDeltaTracking();
      std::atomic_thread_fence(std::memory_order_seq_cst);
    }
    const uint64_t generation = t.LayoutGeneration();
    if (txn.HasCommitsAfterSnapshot()) {
      return StatusError(
          StatusCode::kConflicts,
          "table snapshot is stale due to concurrent commits while starting "
          "CREATE INDEX; retry");
    }
    return generation;
  }

  static StatusOr<page_id_t> AllocateIndexRoot(Transaction& txn) {
    ASSIGN_OR_RETURN(
        PageRef, root_page,
        txn.GetPageManager()->AllocateNewPage(txn, PageType::kRowPage));
    return root_page->PageID();
  }

  static void DestroyIndexRoot(Transaction& txn, page_id_t root_pid,
                               std::string_view op) {
    LogCompensationFailure(txn, op, LsmIndex(root_pid).Destroy(txn));
  }

  static Status VerifyBuildGeneration(const Table& t, uint64_t expected_gen,
                                      std::string_view action) {
    return t.LayoutGeneration() == expected_gen
               ? Status::kSuccess
               : Conflict("table was modified while " + std::string(action) +
                          "; retry");
  }

  static StatusOr<std::shared_ptr<const HnswIndex>> LoadOrBuildVectorGraph(
      const Table& t, Transaction& txn, const VectorIndexEntry& entry,
      slot_t col_slot, uint64_t* built_generation, bool* rebuilt_now) {
    auto try_cached = [&](std::shared_ptr<const HnswIndex>* out) {
      if (t.incarnation_state_ == nullptr) {
        return false;
      }
      uint64_t cached_gen = 0;
      *out = std::static_pointer_cast<const HnswIndex>(
          t.incarnation_state_->GetVectorIndexGraphRaw(entry.sc.name_,
                                                       &cached_gen));
      if (*out && cached_gen != 0) {
        *built_generation = cached_gen;
      }
      return *out != nullptr;
    };
    *built_generation = entry.generation;
    std::shared_ptr<const HnswIndex> graph = entry.graph;
    if (graph || try_cached(&graph)) {
      return graph;
    }
    auto build_local =
        [&](uint64_t* gen_out) -> StatusOr<std::shared_ptr<const HnswIndex>> {
      if (t.incarnation_state_ != nullptr) {
        t.incarnation_state_->EnableVectorDeltaTracking();
        std::atomic_thread_fence(std::memory_order_seq_cst);
      }
      const uint64_t rebuild_gen = t.LayoutGeneration();
      std::vector<std::pair<RowPosition, std::string>> rows;
      ProcessMemoryCharge rows_charge(MemoryPoolKind::kStorage);
      RETURN_IF_FAIL(
          ScanVectorRowsBudgeted(t, txn, col_slot, &rows, &rows_charge));
      ASSIGN_OR_RETURN(std::shared_ptr<HnswIndex>, built,
                       HnswIndex::Build(entry.dim, rows, entry.params));
      std::vector<std::pair<RowPosition, std::string>>().swap(rows);
      rows_charge.ReleaseAll();
      *gen_out = rebuild_gen;
      return std::shared_ptr<const HnswIndex>(std::move(built));
    };
    if (t.incarnation_state_ == nullptr || !txn.WriteSetEmpty() ||
        txn.HasCommitsAfterSnapshot()) {
      RETURN_IF_FAIL(TakeInto(build_local(built_generation), &graph));
      *rebuilt_now = true;
      return graph;
    }

    const std::string lower_name = AsciiToLower(entry.sc.name_);
    HnswSingleflightShard& shard =
        SingleflightShardFor(t.incarnation_state_.get(), lower_name);
    const std::string flight_key = std::to_string(reinterpret_cast<uintptr_t>(
                                       t.incarnation_state_.get())) +
                                   ":" + lower_name;

    while (!graph) {
      std::shared_ptr<HnswSingleflightEntry> active_flight;
      {
        std::unique_lock lock(shard.mu);
        if (try_cached(&graph)) {
          return graph;
        }
        if (auto it = shard.entries.find(flight_key);
            it != shard.entries.end() && it->second != nullptr &&
            it->second->in_flight) {
          active_flight = it->second;
          const uint64_t wait_gen = t.LayoutGeneration();
          active_flight->cv.wait(lock,
                                 [&] { return !active_flight->in_flight; });
          if (try_cached(&graph)) {
            return graph;
          }
          if (active_flight->graph != nullptr &&
              active_flight->built_generation == wait_gen &&
              !txn.HasCommitsAfterSnapshot()) {
            *built_generation = active_flight->built_generation;
            return active_flight->graph;
          }
          if (!active_flight->status.ok() &&
              active_flight->status.GetCode() != StatusCode::kConflicts) {
            return active_flight->status;
          }
          continue;
        }
        active_flight = std::make_shared<HnswSingleflightEntry>();
        shard.entries[flight_key] = active_flight;
      }
      const ScopeExit flight_guard([&] {
        std::scoped_lock lock(shard.mu);
        active_flight->in_flight = false;
        if (auto it = shard.entries.find(flight_key);
            it != shard.entries.end() && it->second == active_flight) {
          shard.entries.erase(it);
        }
        active_flight->cv.notify_all();
      });

      const auto snapshot_clean_at = [&](uint64_t gen) {
        return t.LayoutGeneration() == gen && !txn.HasCommitsAfterSnapshot() &&
               !txn.HasAnyPageVersionChains();
      };
      PersistedHnswAnchor anchor;
      if (TryFindPersistedHnswAnchor(t.incarnation_state_.get(), &anchor) &&
          snapshot_clean_at(anchor.initial_gen)) {
        const std::string sidecar_path = Table::HnswSidecarPath(
            anchor.db_prefix, t.first_pid_, entry.sc.name_);
        StatusOr<std::shared_ptr<HnswIndex>> loaded = Table::TryReadHnswSidecar(
            sidecar_path, entry.dim, entry.params, anchor.expected_wal_lsn);
        if (loaded.HasValue()) {
          t.incarnation_state_->EnableVectorDeltaTracking();
          std::atomic_thread_fence(std::memory_order_seq_cst);
          if (snapshot_clean_at(anchor.initial_gen)) {
            graph = loaded.Value();
            *built_generation = anchor.initial_gen;
            t.incarnation_state_->SetVectorIndexGraphRaw(entry.sc.name_, graph,
                                                         anchor.initial_gen);
            active_flight->graph = graph;
            active_flight->built_generation = anchor.initial_gen;
            return graph;
          }
        } else if (loaded.GetStatus().GetCode() ==
                   StatusCode::kMemoryLimitExceeded) {
          active_flight->status = loaded.GetStatus();
          return loaded.GetStatus();
        } else if (loaded.GetStatus() != Status::kNotExists &&
                   loaded.GetStatus().GetCode() != StatusCode::kConflicts) {
          LOG(WARN) << "VectorSearch: ignoring persisted HNSW sidecar "
                    << sidecar_path << ": " << loaded.GetStatus().GetMessage();
        }
      }

      uint64_t rebuild_gen = 0;
      StatusOr<std::shared_ptr<const HnswIndex>> built_or =
          build_local(&rebuild_gen);
      if (!built_or.HasValue()) {
        active_flight->status = built_or.GetStatus();
        return built_or.GetStatus();
      }
      graph = built_or.MoveValue();
      *built_generation = rebuild_gen;
      if (t.LayoutGeneration() == rebuild_gen &&
          !txn.HasCommitsAfterSnapshot()) {
        if (txn.HasAnyPageVersionChains()) {
          txn.SweepCommittedVersionChains();
        }
        if (snapshot_clean_at(rebuild_gen)) {
          t.incarnation_state_->SetVectorIndexGraphRaw(entry.sc.name_, graph,
                                                       rebuild_gen);
        }
      }
      active_flight->graph = graph;
      active_flight->built_generation = rebuild_gen;
      *rebuilt_now = true;
      return graph;
    }
    return graph;
  }

  static Status TryPreallocateTail(const Table& t, Transaction& txn,
                                   page_id_t prealloc_pred) {
    PageManager* const pm = txn.GetPageManager();
    if (const Status claim =
            pm->TryReserveTableTail(txn.ID(), t.first_pid_, prealloc_pred);
        claim != Status::kSuccess) {
      if (claim != Status::kConflicts) {
        LOG(WARN) << "best-effort tail preallocation reservation failed: "
                  << claim;
      }
      return Status::kSuccess;
    }
    bool cancel = true;
    const ScopeExit cancel_guard([&] {
      if (cancel) {
        pm->CancelTableTailReservation(txn.ID(), t.first_pid_);
      }
    });
    StatusOr<PageRef> succ_or = pm->AllocateNewPage(txn, PageType::kRowPage);
    if (!succ_or.HasValue()) {
      if (txn.IsFailed()) {
        LOG(ERROR) << "failed to allocate new tail page: "
                   << succ_or.GetStatus();
        return succ_or.GetStatus();
      }
      LOG(WARN) << "best-effort tail preallocation skipped: "
                << succ_or.GetStatus();
      return Status::kSuccess;
    }
    PageRef succ = succ_or.MoveValue();
    Status link_st =
        t.LinkReservedTableTail(txn, prealloc_pred, succ, /*best_effort=*/true);
    if (link_st != Status::kSuccess) {
      if (txn.IsFailed()) {
        return link_st;
      }
      LOG(WARN) << "best-effort tail preallocation link skipped: " << link_st;
      return Status::kSuccess;
    }
    cancel = false;
    return Status::kSuccess;
  }

  static StatusOr<RowPosition> InsertIntoTail(const Table& t, Transaction& txn,
                                              std::string_view serialized_row,
                                              bool allow_prealloc) {
    PageManager* const pm = txn.GetPageManager();
    const page_id_t cached_tail =
        pm->GetTableTailFor(txn.ID(), t.first_pid_, t.last_pid_);
    ASSIGN_OR_RETURN(PageRef, ref, pm->GetPage(cached_tail));
    if (ref.IsNull() && cached_tail != t.first_pid_) {
      LOG(ERROR) << "table " << t.schema_.Name() << " tail page " << cached_tail
                 << " is unreadable; falling back to the chain head";
      ASSIGN_OR_RETURN(PageRef, head, pm->GetPage(t.first_pid_));
      ref = std::move(head);
    }
    if (ref.IsNull()) {
      return StatusError(
          StatusCode::kCorrupt,
          "table head page is unreadable: " + std::to_string(t.first_pid_));
    }

    RowPosition rp;
    bool check_prealloc = false;
    bool first_attempt = true;
    constexpr int kMaxUnreadableRetries = 250;
    int unreadable_retries = 0;
    for (;;) {
      if (first_attempt && allow_prealloc) {
        txn.DebugSetPhase("rowpage-insert");
      }
      StatusOr<slot_t> pos = ref->Insert(txn, serialized_row);
      if (first_attempt && allow_prealloc) {
        txn.DebugSetPhase(nullptr);
        first_attempt = false;
      }
      if (pos.HasValue()) {
        rp = RowPosition(ref->PageID(), pos.Value());
        check_prealloc = allow_prealloc;
        break;
      }
      if (pos.GetStatus() != Status::kNoSpace) {
        ref.PageUnlock();
        return pos.GetStatus();
      }
      const page_id_t predecessor = ref->PageID();
      const page_id_t next = ref->body.row_page.next_page_id_;
      if (next != 0) {
        if (pm->CheckTableTailPage(txn.ID(), t.first_pid_, next) ==
            Status::kSuccess) {
          pm->AdvanceTableTail(t.first_pid_, predecessor, next);
          ref.PageUnlock();
          ASSIGN_OR_RETURN(PageRef, next_page, pm->GetPage(next));
          if (!next_page.IsNull()) {
            unreadable_retries = 0;
            ref = std::move(next_page);
            continue;
          }
          if (++unreadable_retries > kMaxUnreadableRetries) {
            return StatusError(
                StatusCode::kCorrupt,
                "table chain page is unreadable: " + std::to_string(next));
          }
          LOG(ERROR) << "table " << t.schema_.Name() << " chain page " << next
                     << " is unreadable; waiting for its undo";
          std::this_thread::sleep_for(std::chrono::milliseconds(2));
          RETURN_IF_FAIL(TakeInto(pm->GetPage(predecessor), &ref));
          if (ref.IsNull() && predecessor != t.first_pid_) {
            RETURN_IF_FAIL(TakeInto(pm->GetPage(t.first_pid_), &ref));
          }
          if (ref.IsNull() || ref->Type() != PageType::kRowPage) {
            return StatusError(StatusCode::kCorrupt,
                               "table predecessor page is unreadable: " +
                                   std::to_string(predecessor));
          }
          continue;
        }
        ref.PageUnlock();
        RETURN_IF_FAIL(pm->WaitForTableTailPage(txn, t.first_pid_, next));
        RETURN_IF_FAIL(TakeInto(
            GetPageOrHeadChecked(pm, predecessor, t.first_pid_), &ref));
        continue;
      }

      ref.PageUnlock();
      const Status reserved =
          pm->ReserveTableTail(txn, t.first_pid_, predecessor);
      if (reserved == Status::kConflicts && reserved.GetMessage().empty()) {
        RETURN_IF_FAIL(TakeInto(
            GetPageOrHeadChecked(pm, predecessor, t.first_pid_), &ref));
        continue;
      }
      RETURN_IF_FAIL(reserved);
      bool reservation_active = true;
      const ScopeExit cancel_guard([&] {
        if (reservation_active) {
          pm->CancelTableTailReservation(txn.ID(), t.first_pid_);
        }
      });
      ASSIGN_OR_RETURN(PageRef, retry_ref, pm->GetPage(predecessor));
      if (retry_ref.IsNull()) {
        pm->CancelTableTailReservation(txn.ID(), t.first_pid_);
        reservation_active = false;
        RETURN_IF_FAIL(TakeInto(
            GetPageOrHeadChecked(pm, t.first_pid_, t.first_pid_), &ref));
        continue;
      }
      ref = std::move(retry_ref);
      if (ref->body.row_page.next_page_id_ != 0) {
        continue;
      }
      // blocks_mu_ precedes PageRef latches (docs/lock_order.md).
      ref.PageUnlock();
      ASSIGN_OR_RETURN(PageRef, new_page,
                       pm->AllocateNewPage(txn, PageType::kRowPage));
      StatusOr<slot_t> new_pos = new_page->Insert(txn, serialized_row);
      if (!new_pos.HasValue()) {
        const Status destroy_st = DestroyUnlinkedPage(
            txn, new_page, "insert-grow DestroyPage", false);
        (void)destroy_st;
        return new_pos.GetStatus();
      }
      rp = RowPosition(new_page->PageID(), new_pos.Value());
      RETURN_IF_FAIL(t.LinkReservedTableTail(txn, predecessor, new_page));
      reservation_active = false;
      break;
    }

    const bool should_prealloc =
        check_prealloc && ref->body.row_page.ShouldPreallocateNextBlock() &&
        ref->body.row_page.next_page_id_ == 0;
    const page_id_t prealloc_pred = should_prealloc ? ref->PageID() : 0;
    ref.PageUnlock();
    if (should_prealloc) {
      RETURN_IF_FAIL(TryPreallocateTail(t, txn, prealloc_pred));
    }
    return rp;
  }

  static void DropHeapRow(Transaction& txn, RowPosition pos,
                          std::string_view op) {
    auto page_or = txn.GetPageManager()->GetPage(pos.page_id);
    if (!page_or.HasValue()) {
      LogCompensationFailure(txn, op, page_or.GetStatus());
      return;
    }
    PageRef page = page_or.MoveValue();
    LogCompensationFailure(
        txn, op,
        page.IsNull()
            ? StatusError(StatusCode::kCorrupt, "target page is unreadable")
            : page->Delete(txn, pos.slot));
  }

  static void RevertIndexRange(const Table& t, Transaction& txn, size_t count,
                               const RowPosition& at, const Row& row,
                               bool undo_inserts, std::string_view label,
                               bool reverse = false) {
    for (size_t j = 0; j < count; ++j) {
      const Index& idx = t.indexes_[reverse ? count - 1 - j : j];
      LogCompensationFailure(txn, label,
                             undo_inserts
                                 ? Table::IndexDelete(txn, idx, at, row)
                                 : t.IndexInsert(txn, idx, row, at));
    }
  }

  static Status ApplyIndexRange(const Table& t, Transaction& txn,
                                const RowPosition& pos, const Row& row,
                                bool is_insert, size_t* done_out) {
    for (*done_out = 0; *done_out < t.indexes_.size(); ++(*done_out)) {
      const Index& idx = t.indexes_[*done_out];
      RETURN_IF_FAIL(is_insert ? t.IndexInsert(txn, idx, row, pos)
                               : Table::IndexDelete(txn, idx, pos, row));
    }
    return Status::kSuccess;
  }

  static Status RestorePhysicalRow(Transaction& txn,
                                   const RowPosition& target_pos,
                                   bool target_was_inserted,
                                   const Row& original_row,
                                   std::string* original_image) {
    if (original_image->empty()) {
      original_image->resize(original_row.Size());
      std::ignore = original_row.Serialize(original_image->data());
    }
    StatusOr<PageRef> written =
        txn.GetPageManager()->GetPage(target_pos.page_id);
    if (!written.HasValue()) {
      return FailTxn(txn, written.GetStatus());
    }
    if (written.Value().IsNull() ||
        written.Value()->Type() != PageType::kRowPage) {
      return FailTxn(txn, Status::kCorrupt);
    }
    StatusOr<lsn_t> comp_end =
        written.Value()->body.row_page.RestorePhysicalUpdate(
            target_pos.page_id, txn, target_pos.slot, *original_image);
    if (!comp_end.HasValue()) {
      return FailTxn(txn, comp_end.GetStatus());
    }
    written.Value()->SetPageLSN(comp_end.Value());
    written.Value()->SetRecLSN(txn.PrevLSN());
    const std::optional<std::string_view> before =
        target_was_inserted ? std::nullopt
                            : std::optional<std::string_view>(*original_image);
    const Status reg_st =
        txn.RegisterVersionWrite(target_pos, before, *original_image);
    return reg_st == Status::kSuccess ? reg_st : FailTxn(txn, reg_st);
  }

  static Status MaintainDeletedSearchIndex(const Table& t, Transaction& txn,
                                           const Index& idx, const Row& old_row,
                                           RowPosition pos,
                                           const Row* replacement,
                                           std::string_view op_name) {
    auto guard = txn.AcquireIndexWriteGuard(idx.Root());
    Status tomb_st =
        MarkSearchPostingsDeleted(txn, idx, old_row, pos, replacement);
    guard.unlock();
    if (tomb_st != Status::kSuccess) {
      LogCompensationFailure(txn, op_name, tomb_st);
      return tomb_st;
    }
    if (ShouldAutoCompactSearchIndex(idx.Root())) {
      auto gc = CompactSearchPostings(txn, t, idx, /*max_tombstones=*/2048);
      if (!gc.HasValue()) {
        LOG(WARN) << "auto search-index compaction skipped: " << gc.GetStatus();
      }
    }
    return Status::kSuccess;
  }

  static StatusOr<bool> CheckLiveKeyConflict(const Table& t, Transaction& txn,
                                             const Index& idx, RowPosition cand,
                                             const Row& row,
                                             RowPosition* wait_pos) {
    if (txn.HasForeignWriteIntent(cand)) {
      if (wait_pos != nullptr) {
        *wait_pos = cand;
      }
      return true;
    }
    StatusOr<Row> conflicting = t.ReadLatest(txn, cand);
    if (!conflicting.HasValue()) {
      return conflicting.GetStatus() == Status::kNotExists
                 ? StatusOr<bool>(false)
                 : conflicting.GetStatus();
    }
    return SameIndexKey(idx, conflicting.Value(), row);
  }

  static StatusOr<Row> ReadRow(const Table& t, Transaction& txn,
                               RowPosition pos, bool latest) {
    std::optional<TableLease> lease;
    std::optional<PageRef> page;
    std::optional<Row> stub_row;
    RETURN_IF_FAIL(
        t.AcquireReadableRowPage(txn, pos, &lease, &page, &stub_row));
    if (stub_row.has_value()) {
      return std::move(*stub_row);
    }
    if (!page.has_value()) {
      return Status::kNotExists;
    }
    PageRef& page_ref = *page;
    std::string_view read_row;
    std::optional<std::string> latest_version;
    if (!latest) {
      RETURN_IF_FAIL(TakeInto(page_ref->Read(txn, pos.slot), &read_row));
    } else {
      std::optional<std::string_view> physical;
      if (page_ref->body.row_page.IsSlotOccupied(pos.slot)) {
        physical = page_ref->body.row_page.GetRow(pos.slot);
      }
      RETURN_IF_FAIL(
          TakeInto(txn.ReadLatestVersion(pos, physical), &latest_version));
      if (latest_version.has_value()) {
        read_row = *latest_version;
      } else if (physical.has_value()) {
        read_row = *physical;
      } else {
        return Status::kNotExists;
      }
    }
    Row result;
    RETURN_IF_FAIL(DeserializeRowImageWithLatch(txn, t.schema_, read_row,
                                                &page_ref, &result));
    return result;
  }

  static Decoder& DecodeTail(Decoder& d, Table& t) {
    d >> t.first_pid_ >> t.last_pid_ >> t.indexes_;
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
};

Status Table::CreateIndex(Transaction& txn, const IndexSchema& idx) {
  const auto out_of_range = [width = schema_.ColumnCount()](slot_t column) {
    return column >= width;
  };
  if (std::ranges::any_of(idx.key_, out_of_range)) {
    return InvArg("index key column out of range");
  }
  if (std::ranges::any_of(idx.include_, out_of_range)) {
    return InvArg("index INCLUDE column out of range");
  }
  std::optional<TableLease> lease;
  ASSIGN_OR_RETURN(uint64_t, generation,
                   TableInternal::BeginBuildEpoch(*this, txn, &lease));
  ASSIGN_OR_RETURN(page_id_t, root_pid, TableInternal::AllocateIndexRoot(txn));
  // Keep off indexes_ until scan and generation check succeed.
  Index new_index(idx.name_, idx.key_, root_pid, idx.include_, idx.mode_);
  new_index.sc_.PopulateKeyCollations(schema_);
  bool built = false;
  const ScopeExit undo_guard([&] {
    if (!built) {
      TableInternal::DestroyIndexRoot(txn, root_pid, "CreateIndex");
    }
  });

  std::map<std::string, std::vector<IndexValueType>> grouped_multi;
  ProcessMemoryCharge grouped_charge(MemoryPoolKind::kStorage);
  bool streaming_multi = false;
  auto flush_grouped_multi = [&]() -> Status {
    if (grouped_multi.empty()) {
      return Status::kSuccess;
    }
    auto index_write_guard = txn.AcquireIndexWriteGuard(root_pid);
    BPlusTree bpt(root_pid);
    for (const auto& [key, rps] : grouped_multi) {
      ASSIGN_OR_RETURN(std::string, encoded, TryEncode(rps));
      RETURN_IF_FAIL(bpt.Insert(txn, key, encoded));
    }
    grouped_multi.clear();
    grouped_charge.ReleaseAll();
    return Status::kSuccess;
  };
  constexpr size_t kMaxGroupedMultiBytes = size_t{64} << 20;

  Iterator it = BeginFullScan(txn);
  for (; it.IsValid(); ++it) {
    const Row& row = *it;
    const bool use_composite = CompositeNonUniqueIndexWritesEnabled() &&
                               !new_index.RetainsDeletedEntries();
    if ((!new_index.IsUnique() || KeyHasNull(new_index, row)) &&
        !streaming_multi && !use_composite) {
      std::vector<Value> include_values;
      RETURN_IF_FAIL(ExtractIncludeValues(new_index, row, &include_values));
      std::string key = new_index.GenerateKey(row);
      RETURN_IF_FAIL(CheckKeySize(key));
      const size_t est_bytes = key.size() + sizeof(IndexValueType) +
                               (include_values.size() * sizeof(Value)) + 64;
      if (grouped_charge.Bytes() + est_bytes <= kMaxGroupedMultiBytes &&
          grouped_charge.TryAdd(est_bytes)) {
        grouped_multi[std::move(key)].push_back(
            IndexValueType{it.Position(), Row(std::move(include_values))});
        continue;
      }
      RETURN_IF_FAIL(flush_grouped_multi());
      streaming_multi = true;
    }
    RETURN_IF_FAIL(IndexInsert(txn, new_index, row, it.Position()));
  }
  RETURN_IF_FAIL(flush_grouped_multi());
  RETURN_IF_FAIL(it.GetStatus());
  RETURN_IF_FAIL(TableInternal::VerifyBuildGeneration(
      *this, generation, "CREATE INDEX was scanning"));
  indexes_.push_back(std::move(new_index));
  built = true;
  txn.AddLayoutGenerationCheck(incarnation_state_, generation);
  return Status::kSuccess;
}

Status Table::CreateSearchIndex(Transaction& txn, const IndexSchema& idx) {
  if (idx.mode_ != IndexMode::kSearchBigram) {
    return InvArg("a search index covers exactly one column");
  }
  RETURN_IF_FAIL(
      ValidateSingleColIndex(idx, ValueType::kVarChar, false, "search",
                             "a search index requires a STRING column"));
  std::optional<TableLease> lease;
  ASSIGN_OR_RETURN(uint64_t, generation,
                   TableInternal::BeginBuildEpoch(*this, txn, &lease));
  ASSIGN_OR_RETURN(page_id_t, root_pid, TableInternal::AllocateIndexRoot(txn));
  Index new_index(idx.name_, idx.key_, root_pid, {}, IndexMode::kSearchBigram);
  bool built = false;
  const ScopeExit undo_guard([&] {
    if (!built) {
      TableInternal::DestroyIndexRoot(txn, root_pid, "CreateSearchIndex");
    }
  });
  Iterator it = BeginFullScan(txn);
  while (it.IsValid()) {
    auto index_write_guard = txn.AcquireIndexWriteGuard(root_pid);
    RETURN_IF_FAIL(AddSearchPostings(txn, new_index, *it, it.Position()));
    ++it;
  }
  RETURN_IF_FAIL(it.GetStatus());
  RETURN_IF_FAIL(TableInternal::VerifyBuildGeneration(
      *this, generation, "CREATE SEARCH INDEX was scanning"));
  search_indexes_.push_back(std::move(new_index));
  built = true;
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
  RETURN_IF_FAIL(
      ValidateSingleColIndex(idx, ValueType::kBytes, true, "vector",
                             "a vector index requires a VECTOR column"));
  std::optional<TableLease> lease;
  ASSIGN_OR_RETURN(
      uint64_t, generation,
      TableInternal::BeginBuildEpoch(*this, txn, &lease,
                                     /*enable_vector_delta=*/true));
  const uint16_t dim = schema_.GetColumn(idx.key_[0]).VectorDimension();
  std::vector<std::pair<RowPosition, std::string>> rows;
  ProcessMemoryCharge rows_charge(MemoryPoolKind::kStorage);
  RETURN_IF_FAIL(
      ScanVectorRowsBudgeted(*this, txn, idx.key_[0], &rows, &rows_charge));
  RETURN_IF_FAIL(TableInternal::VerifyBuildGeneration(
      *this, generation, "CREATE VECTOR INDEX was scanning"));
  ASSIGN_OR_RETURN(std::shared_ptr<HnswIndex>, graph,
                   HnswIndex::Build(dim, rows, params));
  std::vector<std::pair<RowPosition, std::string>>().swap(rows);
  rows_charge.ReleaseAll();
  RETURN_IF_FAIL(TableInternal::VerifyBuildGeneration(
      *this, generation, "CREATE VECTOR INDEX was building"));
  vector_indexes_.push_back({.sc = idx,
                             .dim = dim,
                             .params = params,
                             .generation = generation,
                             .graph = std::move(graph)});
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
  bool rebuilt_now = false;
  ASSIGN_OR_RETURN(
      std::shared_ptr<const HnswIndex>, graph,
      TableInternal::LoadOrBuildVectorGraph(*this, txn, *entry, col_slot,
                                            &built_generation, &rebuilt_now));

  auto is_invisible_read_status = [&](const Status& st,
                                      RowPosition pos) -> bool {
    return st == Status::kNotExists ||
           (st == Status::kConflicts && txn.GetPageManager() != nullptr &&
            txn.GetPageManager()->TailPageInvisibleToSnapshot(txn, first_pid_,
                                                              pos.page_id));
  };

  struct RankedCandidate {
    RowPosition pos;
    Row row;
    double distance{0.0};
  };
  const auto better = [](const RankedCandidate& a, const RankedCandidate& b) {
    return std::tie(a.distance, a.pos.page_id, a.pos.slot) <
           std::tie(b.distance, b.pos.page_id, b.pos.slot);
  };
  std::vector<RankedCandidate> top_k;
  std::unordered_set<RowPosition> seen_positions, rejected_positions;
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

  std::unordered_map<RowPosition, std::pair<Row, double>> candidate_cache;
  Status read_error = Status::kSuccess;
  auto eval_row = [&](RowPosition pos, Row row, bool count_dist,
                      bool push_direct) -> bool {
    if (col_slot >= row.values_.size() || row[col_slot].IsNull() ||
        !row[col_slot].IsVector() || (predicate && !predicate(row))) {
      rejected_positions.insert(pos);
      return false;
    }
    if (count_dist && stats != nullptr) {
      ++stats->distance_computations;
    }
    StatusOr<double> dist_or =
        VectorCosineDistance(row[col_slot].value.varchar_value, query_payload);
    if (!dist_or.HasValue() || std::isnan(dist_or.Value())) {
      if (!dist_or.HasValue()) {
        read_error = dist_or.GetStatus();
      }
      rejected_positions.insert(pos);
      return false;
    }
    if (push_direct) {
      push_candidate(pos, std::move(row), dist_or.Value());
    } else {
      candidate_cache.emplace(pos,
                              std::make_pair(std::move(row), dist_or.Value()));
    }
    return true;
  };
  auto read_visible_row = [&](RowPosition pos, Row* row_out) -> bool {
    StatusOr<Row> row_or = Read(txn, pos);
    if (!row_or.HasValue()) {
      if (!is_invisible_read_status(row_or.GetStatus(), pos)) {
        read_error = row_or.GetStatus();
      }
      rejected_positions.insert(pos);
      return false;
    }
    *row_out = row_or.MoveValue();
    return true;
  };
  const auto is_visible = [&](RowPosition pos) -> bool {
    if (read_error != Status::kSuccess || rejected_positions.contains(pos)) {
      return false;
    }
    if (candidate_cache.contains(pos)) {
      return true;
    }
    Row row;
    return read_visible_row(pos, &row) &&
           eval_row(pos, std::move(row), false, false);
  };

  std::vector<HnswHit> hits;
  RETURN_IF_FAIL(graph->Search(query_payload, std::min(k, graph->NodeCount()),
                               std::min(ef_search, graph->NodeCount()),
                               is_visible, &hits, stats));
  RETURN_IF_FAIL(read_error);

  top_k.reserve(std::min(k, hits.size()));
  seen_positions.reserve(hits.size());
  for (const HnswHit& hit : hits) {
    if (auto it = candidate_cache.find(hit.pos); it != candidate_cache.end()) {
      push_candidate(hit.pos, std::move(it->second.first), it->second.second);
    }
  }

  auto try_push_delta = [&](RowPosition pos, const Row* opt_row) -> Status {
    if (seen_positions.contains(pos) || rejected_positions.contains(pos)) {
      return Status::kSuccess;
    }
    if (stats != nullptr) {
      ++stats->delta_rows_scanned;
    }
    if (auto cached_it = candidate_cache.find(pos);
        cached_it != candidate_cache.end()) {
      push_candidate(pos, std::move(cached_it->second.first),
                     cached_it->second.second);
      return Status::kSuccess;
    }
    Row row;
    if (opt_row != nullptr) {
      row = *opt_row;
    } else if (!read_visible_row(pos, &row)) {
      return read_error;
    }
    eval_row(pos, std::move(row), true, true);
    return read_error;
  };

  if (!rebuilt_now &&
      (LayoutGeneration() != built_generation || !txn.WriteSetEmpty())) {
    const txn_id_t viewer_txn_id = txn.WriteSetEmpty() ? 0 : txn.ID();
    std::vector<std::pair<page_id_t, slot_t>> delta_positions;
    if (incarnation_state_ != nullptr &&
        incarnation_state_->CollectVectorDeltas(
            built_generation, &delta_positions, viewer_txn_id)) {
      for (const auto& [page_id, slot] : delta_positions) {
        RETURN_IF_FAIL(try_push_delta(RowPosition(page_id, slot), nullptr));
      }
    } else {
      if (stats != nullptr) {
        stats->used_full_scan_fallback = true;
      }
      const bool check_rewritten = RowsRewrittenInPlace();
      Iterator it = BeginFullScan(txn);
      for (; it.IsValid(); ++it) {
        const RowPosition pos = it.Position();
        if (check_rewritten || !graph->ContainsPosition(pos)) {
          RETURN_IF_FAIL(try_push_delta(pos, &*it));
        }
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
      !schema_.GetColumn(col_idx).IsVector() || incarnation_state_ == nullptr) {
    return false;
  }
  const std::string prefix = incarnation_state_->SplitVectorPrefix();
  const uint64_t built_gen = incarnation_state_->SplitVectorBuiltGen();
  const auto is_stale = [&]() {
    return incarnation_state_->LayoutGeneration() != built_gen ||
           incarnation_state_->RowsRewrittenInPlace();
  };
  const uint16_t expected_dim = schema_.GetColumn(col_idx).VectorDimension();
  if (prefix.empty() || built_gen == std::numeric_limits<uint64_t>::max() ||
      is_stale() || !txn.WriteSetEmpty() || query.size() != expected_dim) {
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
  auto reader = std::static_pointer_cast<const SplitVectorFileReader>(
      incarnation_state_->GetSplitVectorReaderRaw(
          static_cast<uint32_t>(col_idx)));
  const std::string path = prefix + std::to_string(col_idx);
  if (!reader) {
    StatusOr<SplitVectorFileReader> opened = SplitVectorFileReader::Open(path);
    if (!opened.HasValue()) {
      if (opened.GetStatus() != Status::kNotExists) {
        disable_fast_path("failed to open split vector file " + path + " (" +
                          std::string(opened.GetStatus().GetMessage()) + ")");
      }
      return false;
    }
    reader = std::make_shared<SplitVectorFileReader>(opened.MoveValue());
    if (reader->Dimension() == expected_dim) {
      incarnation_state_->SetSplitVectorReaderRaw(
          static_cast<uint32_t>(col_idx), reader);
    }
  }
  if (reader->Dimension() != expected_dim) {
    disable_fast_path("split vector file " + path + " dimension mismatch (" +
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
  const auto bail_stale = [&]() {
    matched_rows->clear();
    return false;
  };
  if (is_stale()) {
    return bail_stale();
  }
  matched_rows->reserve(matched_keys.size());
  for (const auto& [page_id, slot] : matched_keys) {
    StatusOr<Row> row_or =
        Read(txn, RowPosition(static_cast<page_id_t>(page_id),
                              static_cast<slot_t>(slot)));
    if (!row_or.HasValue()) {
      if (row_or.GetStatus() == Status::kNotExists) {
        if (is_stale()) {
          return bail_stale();
        }
        continue;
      }
      matched_rows->clear();
      return row_or.GetStatus();
    }
    matched_rows->push_back(row_or.MoveValue());
  }
  if (is_stale()) {
    return bail_stale();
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
  const Row* cur = row;
  auto ensure_scratch = [&]() -> Row* {
    if (cur == row) {
      *scratch = *row;
      cur = scratch;
    }
    return scratch;
  };
  for (slot_t i = 0; i < schema.ColumnCount() && i < row->values_.size(); ++i) {
    const Column& col = schema.GetColumn(i);
    const Value& v = (*row)[i];
    if (v.IsNull()) {
      continue;
    }
    if (col.Type() == ValueType::kInt64 && v.IsUnsigned() != col.IsUnsigned()) {
      Row* dst = ensure_scratch();
      if (col.IsUnsigned()) {
        dst->values_[i].SetUnsigned();
      } else {
        dst->values_[i].SetCollation(0);
      }
    } else if (col.Type() == ValueType::kNumeric &&
               v.type != ValueType::kNumeric) {
      Row* dst = ensure_scratch();
      Value coerced = dst->values_[i];
      if (col.ValidateAndCoerceValue(&coerced) == Status::kSuccess) {
        dst->values_[i] = std::move(coerced);
      }
    }
  }
  return cur;
}

bool IsOutOfLineCandidateColumn(const Column& col, const Value& val) noexcept {
  if (val.IsNull() || val.type != col.Type()) {
    return false;
  }
  return (col.Type() == ValueType::kBytes ||
          (col.Type() == ValueType::kVarChar && !col.IsInterval() &&
           !val.IsInterval())) &&
         !val.value.varchar_value.empty();
}

std::vector<OutOfLineRef> MakePlaceholderRefs(const Row& row,
                                              std::vector<slot_t>* chosen) {
  std::ranges::sort(*chosen);
  std::vector<OutOfLineRef> refs;
  refs.reserve(chosen->size());
  for (const slot_t col : *chosen) {
    refs.push_back(
        {.column = col, .logical_length = row[col].value.varchar_value.size()});
  }
  return refs;
}

// Decides which BYTES/VARCHAR columns go out-of-line according to
// docs/out_of_line_storage.md.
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

  size_t cur_size = row.SizeWithOutOfLine(MakePlaceholderRefs(row, &chosen));
  if (cur_size > kEmptyBlockRowBudget && !spillable.empty()) {
    // Largest byte savings first; tie-break by ascending column slot.
    std::ranges::sort(spillable, [](const auto& a, const auto& b) {
      return a.first != b.first ? a.first > b.first : a.second < b.second;
    });
    for (const auto& [len, col] : spillable) {
      if (cur_size <= kEmptyBlockRowBudget) {
        break;
      }
      chosen.push_back(col);
      cur_size = row.SizeWithOutOfLine(MakePlaceholderRefs(row, &chosen));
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
      refs.push_back(
          {.column = col, .id = id, .logical_length = payload.size()});
    }
  }
  out_image->assign(row.SizeWithOutOfLine(refs), '\0');
  row.SerializeWithOutOfLine(refs, out_image->data());
  return Status::kSuccess;
}

}  // namespace

Status Table::CheckRowConstraints(const Row& row) const {
  if (row.values_.size() != schema_.ColumnCount()) {
    return InvArg("row column count does not match table schema");
  }
  for (slot_t i = 0; i < schema_.ColumnCount(); ++i) {
    const Column& col = schema_.GetColumn(i);
    const Value& v = row[i];
    if (v.IsNull()) {
      if (col.IsNotNull()) {
        return InvArg("NULL value in non-nullable column " +
                      std::string(col.Name().name));
      }
      continue;
    }
    if (col.IsVector()) {
      if (!v.IsVector()) {
        return InvArg("VECTOR column requires a VECTOR value");
      }
      uint16_t dim = 0;
      RETURN_IF_FAIL(PeekVectorDimension(v.value.varchar_value, &dim));
      if (dim != col.VectorDimension()) {
        return InvArg("vector dimension mismatch for column " +
                      col.Name().name + ": expected " +
                      std::to_string(col.VectorDimension()) + ", got " +
                      std::to_string(dim));
      }
    } else if (col.Type() == ValueType::kBytes &&
               (v.type != ValueType::kBytes || v.IsVector())) {
      return InvArg(v.IsVector() ? "BYTES column cannot accept a VECTOR value"
                                 : "BYTES column requires a BYTES value");
    } else if (col.Type() == ValueType::kVarChar) {
      if (v.type == ValueType::kBytes) {
        return InvArg("STRING column cannot accept a BYTES value");
      }
      if (v.type == ValueType::kVarChar &&
          !IsValidUtf8Text(v.value.varchar_value)) {
        return InvArg("invalid UTF-8 string for column " + col.Name().name);
      }
    }
    if (col.IsInterval() != v.IsInterval()) {
      return InvArg("INTERVAL assignment requires an explicit matching type");
    }
    if (!col.IntegerValueFits(v)) {
      return InvArg("assignment out of range for column " + col.Name().name);
    }
  }
  return Status::kSuccess;
}

Status Table::LinkReservedTableTail(Transaction& txn, page_id_t predecessor_pid,
                                    PageRef& successor,
                                    bool best_effort) const {
  PageManager* const pm = txn.GetPageManager();
  const page_id_t successor_pid = successor->PageID();
  Status reserved = pm->LinkReservedTableTail(txn.ID(), first_pid_,
                                              predecessor_pid, successor_pid);
  if (reserved != Status::kSuccess) {
    if (best_effort) {
      const Status dst = DestroyUnlinkedPage(txn, successor,
                                             "tail-prealloc DestroyPage", true);
      return dst == Status::kSuccess ? reserved : dst;
    }
    successor.PageUnlock();
    return FailTxn(txn, reserved);
  }
  Status previous = successor->SetPrevPage(txn, predecessor_pid);
  successor.PageUnlock();
  if (previous != Status::kSuccess) {
    return FailTxn(txn, previous);
  }
  StatusOr<PageRef> pred_or = pm->GetPage(predecessor_pid);
  if (!pred_or.HasValue()) {
    return FailTxn(txn, pred_or.GetStatus());
  }
  PageRef predecessor = pred_or.MoveValue();
  if (predecessor.IsNull()) {
    return FailTxn(txn, Corrupt("table tail predecessor page is unreadable: " +
                                std::to_string(predecessor_pid)));
  }
  Status next = predecessor->SetNextPage(txn, successor_pid);
  predecessor.PageUnlock();
  return next == Status::kSuccess ? Status::kSuccess : FailTxn(txn, next);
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
  RowMutationScope mutation(*this, txn, /*rewrites_in_place=*/false);
  ASSIGN_OR_RETURN(TableLease, lease, AcquireLease(txn.ID()));
  RETURN_IF_FAIL(CheckRowConstraints(input_row));
  RETURN_IF_FAIL(input_row.CheckLogicalSerializable(schema_));
  Row canonical_buf;
  const Row& row =
      *CanonicalizeIntSignForSchema(schema_, &input_row, &canonical_buf);
  std::string serialized_row;
  RETURN_IF_FAIL(SerializeRowWithOutOfLinePlacement(txn, schema_, row, nullptr,
                                                    nullptr, &serialized_row));
  ASSIGN_OR_RETURN(
      RowPosition, rp,
      TableInternal::InsertIntoTail(*this, txn, serialized_row, true));

  auto rollback_row = [&](size_t indexed_count) {
    for (size_t j = 0; j < indexed_count; ++j) {
      LogCompensationFailure(txn, "insert-rollback IndexDelete",
                             IndexDelete(txn, indexes_[j], rp));
    }
    TableInternal::DropHeapRow(txn, rp, "insert-rollback heap Delete");
  };
  for (size_t i = 0; i < indexes_.size(); ++i) {
    if (const Status status = IndexInsert(txn, indexes_[i], row, rp);
        status != Status::kSuccess) {
      rollback_row(i);
      return status;
    }
  }
  for (const Index& idx : search_indexes_) {
    if (const Status status = IndexInsert(txn, idx, row, rp);
        status != Status::kSuccess) {
      rollback_row(indexes_.size());
      return status;
    }
  }
  mutation.RecordVectorDelta(rp);
  return rp;
}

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
    if (auto before = Read(txn, pos); before.HasValue()) {
      original_row = before.MoveValue();
    }
  }
  Row search_old_row = original_row;
  const bool searched_unchanged =
      search_old_row.Count() != 0 &&
      std::ranges::all_of(search_indexes_, [&](const Index& idx) {
        if (idx.sc_.key_.size() != 1) {
          return false;
        }
        const slot_t col = idx.sc_.key_.front();
        return col < search_old_row.Count() && col < input_row.Count() &&
               !KeyColumnChanged(search_old_row[col], input_row[col]);
      });
  ASSIGN_OR_RETURN(
      RowPosition, new_pos,
      UpdateWithoutSearch(txn, pos, input_row, std::move(original_row)));
  if (searched_unchanged && new_pos == pos) {
    return new_pos;
  }
  for (const Index& idx : search_indexes_) {
    const Status status = IndexInsert(txn, idx, input_row, new_pos);
    if (status != Status::kSuccess) {
      LogCompensationFailure(txn, "update search postings", status);
      return status;
    }
    if (search_old_row.Count() != 0) {
      RETURN_IF_FAIL(TableInternal::MaintainDeletedSearchIndex(
          *this, txn, idx, search_old_row, pos,
          new_pos == pos ? &input_row : nullptr,
          "mark deleted search postings"));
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
  RowMutationScope mutation(*this, txn, /*rewrites_in_place=*/true);
  StatusOr<TableLease> acquired = AcquireLease(txn.ID());
  if (!acquired.HasValue()) {
    return contextualize(acquired.GetStatus(), "lease");
  }
  TableLease lease = acquired.MoveValue();
  PageManager* const pm = txn.GetPageManager();
  RETURN_IF_FAIL(
      contextualize(pm->CheckTableTailPage(txn.ID(), first_pid_, pos.page_id),
                    "tail visibility"));
  RETURN_IF_FAIL(EnsurePageHydratedIfStub(txn, pos.page_id));
  RETURN_IF_FAIL(CheckRowConstraints(input_row));
  RETURN_IF_FAIL(input_row.CheckLogicalSerializable(schema_));
  Row canonical_buf;
  const Row& row =
      *CanonicalizeIntSignForSchema(schema_, &input_row, &canonical_buf);

  std::string original_image;
  std::vector<OutOfLineRef> original_ool_refs;
  {
    ASSIGN_OR_RETURN(PageRef, check_page, pm->GetPage(pos.page_id, true));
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
      if (Row::HasOutOfLineRefs(visible_bytes.Value()) ||
          original_row.values_.empty() ||
          original_row.values_.size() != schema_.ColumnCount() ||
          original_row.CheckSerializable() != Status::kSuccess) {
        original_image.assign(visible_bytes.Value());
        check_page.PageUnlock();
        if (Row::HasOutOfLineRefs(original_image)) {
          RETURN_IF_FAIL(
              TakeInto(Row::ExtractOutOfLineRefs(original_image, schema_),
                       &original_ool_refs));
        }
        RETURN_IF_FAIL(DeserializeRowImageWithLatch(
            txn, schema_, original_image, nullptr, &original_row));
      } else {
        original_image.resize(original_row.Size());
        std::ignore = original_row.Serialize(original_image.data());
        if (visible_bytes.Value() != original_image) {
          RETURN_IF_FAIL(DeserializeRowImageWithLatch(
              txn, schema_, visible_bytes.Value(), nullptr, &original_row));
          original_image.assign(visible_bytes.Value());
        }
      }
    }
  }

  RowPosition new_pos = pos;
  const auto col_unchanged = [&](slot_t col) {
    return col >= original_row.values_.size() || col >= row.values_.size() ||
           !KeyColumnChanged(original_row[col], row[col]);
  };
  const bool indexes_unchanged =
      std::ranges::all_of(indexes_, [&](const Index& idx) {
        return std::ranges::all_of(idx.sc_.key_, col_unchanged) &&
               std::ranges::all_of(idx.sc_.include_, col_unchanged);
      });

  // Acquire write intent BEFORE latching the page to keep wait latch-free.
  if (!txn.AddWriteSet(new_pos)) {
    return contextualize(txn.LastWriteSetFailureStatus(), "write intent");
  }
  std::string serialized_row;
  RETURN_IF_FAIL(SerializeRowWithOutOfLinePlacement(
      txn, schema_, row,
      original_ool_refs.empty() ? nullptr : &original_ool_refs, &original_row,
      &serialized_row));
  ASSIGN_OR_RETURN(PageRef, page, pm->GetPage(new_pos.page_id));
  if (page.IsNull()) {
    return StatusError(
        StatusCode::kCorrupt,
        "update target page is unreadable: " + std::to_string(new_pos.page_id));
  }

  txn.DebugSetPhase("rowpage-update");
  Status s = page->Update(txn, new_pos.slot, serialized_row);
  txn.DebugSetPhase(nullptr);
  if (s == Status::kSuccess && indexes_unchanged) {
    mutation.RecordVectorDelta(new_pos);
    return new_pos;
  }
  if (s == Status::kSuccess) {
    // Release RowPage latch before IndexDelete/IndexInsert (lock order).
    page.PageUnlock();
    size_t deleted = 0, inserted = 0;
    Status failure = TableInternal::ApplyIndexRange(
        *this, txn, pos, original_row, false, &deleted);
    if (failure == Status::kSuccess) {
      failure = TableInternal::ApplyIndexRange(*this, txn, new_pos, row, true,
                                               &inserted);
    }
    if (failure != Status::kSuccess) {
      TableInternal::RevertIndexRange(*this, txn, inserted, new_pos, row, true,
                                      "update-rollback IndexDelete");
      TableInternal::RevertIndexRange(*this, txn, deleted, pos, original_row,
                                      false, "update-rollback IndexInsert");
      const Status rst = TableInternal::RestorePhysicalRow(
          txn, pos, false, original_row, &original_image);
      return contextualize(rst == Status::kSuccess ? failure : rst,
                           "in-place index update");
    }
    mutation.RecordVectorDelta(new_pos);
    return new_pos;
  }
  if (s != Status::kNoSpace) {
    return contextualize(s, "in-place row write");
  }

  // Reserve relocation target BEFORE deleting original row.
  page.PageUnlock();
  auto reloc_or =
      TableInternal::InsertIntoTail(*this, txn, serialized_row, false);
  if (!reloc_or.HasValue()) {
    return contextualize(reloc_or.GetStatus(), "relocation insert");
  }
  new_pos = reloc_or.Value();

  const auto abort_reloc = [&](size_t del_cnt, Status st, std::string_view ph) {
    TableInternal::DropHeapRow(txn, new_pos,
                               "update-rollback reserved-copy Delete");
    TableInternal::RevertIndexRange(*this, txn, del_cnt, pos, original_row,
                                    false, "update-rollback IndexInsert");
    return contextualize(std::move(st), ph);
  };
  size_t deleted = 0;
  if (Status failure = TableInternal::ApplyIndexRange(
          *this, txn, pos, original_row, false, &deleted);
      failure != Status::kSuccess) {
    return abort_reloc(deleted, failure, "relocation index update");
  }
  auto source_or = pm->GetPage(pos.page_id);
  Status delete_status = source_or.GetStatus();
  if (source_or.HasValue()) {
    PageRef source_page = source_or.MoveValue();
    delete_status = source_page.IsNull() ? Status::kNotExists
                                         : source_page->Delete(txn, pos.slot);
  }
  if (delete_status != Status::kSuccess) {
    return abort_reloc(indexes_.size(), delete_status,
                       "relocation source delete");
  }
  size_t inserted = 0;
  const Status failure =
      TableInternal::ApplyIndexRange(*this, txn, new_pos, row, true, &inserted);
  mutation.RecordVectorDelta(pos);
  if (new_pos != pos) {
    mutation.RecordVectorDelta(new_pos);
  }
  if (failure != Status::kSuccess) {
    TableInternal::RevertIndexRange(*this, txn, inserted, new_pos, row, true,
                                    "update-rollback IndexDelete");
    const Status rst = TableInternal::RestorePhysicalRow(
        txn, new_pos, true, original_row, &original_image);
    TableInternal::RevertIndexRange(*this, txn, indexes_.size(), new_pos,
                                    original_row, false,
                                    "update-rollback IndexInsert");
    if (new_pos != pos) {
      for (const Index& idx : search_indexes_) {
        LogCompensationFailure(txn, "update-rollback search postings",
                               IndexInsert(txn, idx, original_row, new_pos));
      }
    }
    return contextualize(rst == Status::kSuccess ? failure : rst,
                         "relocation index update");
  }
  return new_pos;
}

Status Table::Delete(Transaction& txn, RowPosition pos) {
  Row original_row;
  {
    RowMutationScope mutation(*this, txn, /*rewrites_in_place=*/true);
    ASSIGN_OR_RETURN(TableLease, lease, AcquireLease(txn.ID()));
    RETURN_IF_FAIL(EnsurePageHydratedIfStub(txn, pos.page_id));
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
        RETURN_IF_FAIL(DeserializeRowImageWithLatch(txn, schema_, delete_image,
                                                    nullptr, &original_row));
      }
    }
    if (!txn.AddWriteSet(pos, delete_image)) {
      return txn.LastWriteSetFailureStatus();
    }
    size_t deleted = 0;
    if (Status failure = TableInternal::ApplyIndexRange(
            *this, txn, pos, original_row, false, &deleted);
        failure != Status::kSuccess) {
      TableInternal::RevertIndexRange(*this, txn, deleted, pos, original_row,
                                      false, "delete-rollback IndexInsert");
      return failure;
    }
    const auto fail_del = [&](PageRef* pg, const Status& st, bool mark_failed) {
      if (pg != nullptr) {
        pg->PageUnlock();
      }
      TableInternal::RevertIndexRange(*this, txn, indexes_.size(), pos,
                                      original_row, false,
                                      "delete-rollback IndexInsert", true);
      return mark_failed ? FailTxn(txn, st) : st;
    };
    StatusOr<PageRef> source_or = txn.GetPageManager()->GetPage(pos.page_id);
    if (!source_or.HasValue() || source_or.Value().IsNull()) {
      return fail_del(
          nullptr,
          source_or.HasValue() ? Status::kNotExists : source_or.GetStatus(),
          false);
    }
    PageRef source_page = source_or.MoveValue();
    txn.DebugSetPhase("rowpage-delete");
    Status delete_status = source_page->Delete(txn, pos.slot);
    txn.DebugSetPhase(nullptr);
    if (delete_status == Status::kNotExists) {
      std::string image(original_row.Size(), '\0');
      original_row.Serialize(image.data());
      if (Status reg = txn.RegisterVersionWrite(pos, image, std::nullopt);
          reg != Status::kSuccess) {
        return fail_del(&source_page, reg, true);
      }
      StatusOr<lsn_t> append = txn.DeleteLog(pos.page_id, pos.slot, image);
      if (!append.HasValue()) {
        (void)txn.CancelStagedVersion(pos);
        return fail_del(&source_page, append.GetStatus(), true);
      }
      source_page->SetPageLSN(std::max(source_page->PageLSN(), append.Value()));
    } else if (delete_status != Status::kSuccess) {
      return fail_del(&source_page, delete_status, false);
    }
    source_page.PageUnlock();
    mutation.RecordVectorDelta(pos);
  }
  for (const Index& idx : search_indexes_) {
    RETURN_IF_FAIL(TableInternal::MaintainDeletedSearchIndex(
        *this, txn, idx, original_row, pos, nullptr,
        "delete search tombstones"));
  }
  return Status::kSuccess;
}

namespace {

// Ceiling for the gate-free escalation below: once the in-gate drain budget
// expired, the RMW re-runs without the write gate so reservation owners can
// finish; this bounds how long one statement parks there before surfacing a
// retryable conflict.
constexpr std::chrono::milliseconds kIndexEscalationDrainBudget{2500};
constexpr int kMaxIndexEscalations = 4;

template <typename GuardedOp>
Status RunIndexOpWithDrainEscalation(Transaction& txn, const Index& idx,
                                     bool handle_wait_pos, GuardedOp&& op) {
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
    RowPosition wait_pos;
    auto index_write_guard = txn.AcquireIndexWriteGuard(idx.Root());
    Status status = op(&wait_pos);
    index_write_guard.unlock();
    if (handle_wait_pos && status == Status::kDuplicates &&
        wait_pos.IsValid()) {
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
    const Status drained =
        txn.WaitAllIndexReservationsDrain(kIndexEscalationDrainBudget);
    if (drained != Status::kSuccess) {
      return StatusError(StatusCode::kConflicts,
                         "index-undo reservation drain timed out; retry");
    }
  }
}

}  // namespace

Status Table::CheckIndexNameAvailable(std::string_view name) const {
  const std::string lower_name = AsciiToLower(name);
  const bool exists =
      IndexVectorHasName(indexes_, lower_name) ||
      IndexVectorHasName(search_indexes_, lower_name) ||
      std::ranges::any_of(vector_indexes_, [&](const VectorIndexEntry& e) {
        return AsciiToLower(e.sc.name_) == lower_name;
      });
  return exists ? StatusError(StatusCode::kAlreadyExists,
                              "index already exists: " + std::string(name))
                : Status::kSuccess;
}

Status Table::AcquireReadableRowPage(Transaction& txn, RowPosition pos,
                                     std::optional<TableLease>* lease_out,
                                     std::optional<PageRef>* page_out,
                                     std::optional<Row>* stub_row_out) const {
  ASSIGN_OR_RETURN(TableLease, lease, AcquireLease(txn.ID()));
  lease_out->emplace(std::move(lease));
  RETURN_IF_FAIL(txn.GetPageManager()->CheckTableTailPage(txn.ID(), first_pid_,
                                                          pos.page_id));
  ASSIGN_OR_RETURN(PageRef, page,
                   txn.GetPageManager()->GetPage(pos.page_id, true));
  if (page.IsNull()) {
    return Status::kNotExists;
  }
  // P356/426: a columnar stub carries the CURRENT TLCS image with no version
  // chains, so it may only answer transactions entitled to a physical read.
  while (page->body.row_page.IsColumnarStub()) {
    const page_id_t pid = pos.page_id;
    page.PageUnlock();
    if (txn.IsReadOnly() && !txn.HasPageVersionChains(pid)) {
      ASSIGN_OR_RETURN(Row, r, ReadFromStub(txn, pos));
      *stub_row_out = std::move(r);
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(EnsurePageHydratedIfStub(txn, pid));
    ASSIGN_OR_RETURN(PageRef, again, txn.GetPageManager()->GetPage(pid, true));
    page = std::move(again);
    if (page.IsNull()) {
      return Status::kNotExists;
    }
  }
  page_out->emplace(std::move(page));
  return Status::kSuccess;
}

StatusOr<Row> Table::Read(Transaction& txn, RowPosition pos) const {
  return TableInternal::ReadRow(*this, txn, pos, /*latest=*/false);
}

StatusOr<Row> Table::ReadLatest(Transaction& txn, RowPosition pos) const {
  return TableInternal::ReadRow(*this, txn, pos, /*latest=*/true);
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
  if (KeyHasNull(idx, row)) {
    return std::optional<RowPosition>{};
  }
  const std::string key = idx.GenerateKey(row);
  RETURN_IF_FAIL(CheckKeySize(key));
  for (;;) {
    if (txn.HasStatementTimeout()) {
      RETURN_IF_FAIL(txn.CheckStatementTimeout());
    }
    std::vector<RowPosition> candidates;
    {
      auto index_read_guard = txn.AcquireIndexReadGuard(idx.Root());
      StatusOr<std::string> existing_value = BPlusTree(idx.pid_).Read(txn, key);
      if (!existing_value.HasValue()) {
        return existing_value.GetStatus() == Status::kNotExists
                   ? StatusOr<std::optional<RowPosition>>(std::nullopt)
                   : existing_value.GetStatus();
      }
      if (idx.StoresSingleValue()) {
        ASSIGN_OR_RETURN(IndexValueType, existing,
                         Decode<IndexValueType>(existing_value.Value()));
        candidates.push_back(existing.pos);
      } else {
        ASSIGN_OR_RETURN(
            std::vector<IndexValueType>, rps,
            Decode<std::vector<IndexValueType>>(existing_value.Value()));
        candidates.reserve(rps.size());
        for (const IndexValueType& v : rps) {
          candidates.push_back(v.pos);
        }
      }
    }
    RowPosition wait_pos;
    for (const RowPosition& cand : candidates) {
      ASSIGN_OR_RETURN(bool, conflict,
                       TableInternal::CheckLiveKeyConflict(
                           *this, txn, idx, cand, row, &wait_pos));
      if (wait_pos.IsValid()) {
        break;
      }
      if (conflict) {
        return std::optional<RowPosition>(cand);
      }
    }
    if (wait_pos.IsValid()) {
      RETURN_IF_FAIL(txn.WaitForRowWriteIntent(wait_pos));
      continue;
    }
    return std::optional<RowPosition>{};
  }
}

Status Table::IndexInsert(Transaction& txn, const Index& idx,
                          const Row& new_row, const RowPosition& pos) const {
  return RunIndexOpWithDrainEscalation(
      txn, idx, /*handle_wait_pos=*/true, [&](RowPosition* wait_pos) {
        return IndexInsertGuarded(txn, idx, new_row, pos, wait_pos);
      });
}

Status Table::IndexInsertGuarded(Transaction& txn, const Index& idx,
                                 const Row& new_row, const RowPosition& pos,
                                 RowPosition* wait_pos) const {
  if (idx.IsSearch()) {
    return AddSearchPostings(txn, idx, new_row, pos);
  }
  BPlusTree bpt(idx.pid_);
  const std::string key = idx.GenerateKey(new_row);
  RETURN_IF_FAIL(CheckKeySize(key));
  std::vector<Value> include_values;
  RETURN_IF_FAIL(ExtractIncludeValues(idx, new_row, &include_values));
  Row include = include_values.empty() ? Row() : Row(std::move(include_values));

  const auto upsert_bpt = [&](const std::string& k, const std::string& v,
                              auto&& handle_existing) -> Status {
    Status ins = bpt.Insert(txn, k, v);
    if (ins != Status::kDuplicates) {
      return ins;
    }
    StatusOr<std::string> existing = bpt.Read(txn, k);
    if (!existing.HasValue()) {
      return existing.GetStatus() == Status::kNotExists ? bpt.Insert(txn, k, v)
                                                        : existing.GetStatus();
    }
    return handle_existing(existing.Value());
  };

  // NULL-bearing keys use the multi-value list encoding (SQL: NULL != NULL).
  const bool key_has_null = KeyHasNull(idx, new_row);
  if (idx.StoresSingleValue() && !key_has_null) {
    IndexValueType val{pos, include};
    ASSIGN_OR_RETURN(std::string, encoded, TryEncode(val));
    return upsert_bpt(
        key, encoded, [&](std::string_view existing_data) -> Status {
          ASSIGN_OR_RETURN(IndexValueType, existing,
                           Decode<IndexValueType>(existing_data));
          if (existing.pos == pos) {
            return existing.include != include ? bpt.Update(txn, key, encoded)
                                               : Status::kSuccess;
          }
          ASSIGN_OR_RETURN(
              bool, conflict,
              TableInternal::CheckLiveKeyConflict(*this, txn, idx, existing.pos,
                                                  new_row, wait_pos));
          return conflict ? Status::kDuplicates : bpt.Update(txn, key, encoded);
        });
  }
  if (CompositeNonUniqueIndexWritesEnabled() && !idx.RetainsDeletedEntries()) {
    const std::string comp_key = LsmIndex::EncodeSqlCompositeKey(key, pos);
    RETURN_IF_FAIL(CheckKeySize(comp_key));
    std::string encoded_include;
    if (!idx.sc_.include_.empty()) {
      RETURN_IF_FAIL(TakeInto(TryEncode(include), &encoded_include));
    }
    return upsert_bpt(comp_key, encoded_include,
                      [&](std::string_view existing_data) {
                        return existing_data != encoded_include
                                   ? bpt.Update(txn, comp_key, encoded_include)
                                   : Status::kSuccess;
                      });
  }

  StatusOr<std::string> existing_value = bpt.Read(txn, key);
  if (!existing_value.HasValue()) {
    if (existing_value.GetStatus() != Status::kNotExists) {
      return existing_value.GetStatus();
    }
    std::vector<IndexValueType> rps{{.pos = pos, .include = include}};
    ASSIGN_OR_RETURN(std::string, encoded, TryEncode(rps));
    return bpt.Insert(txn, key, encoded);
  }
  ASSIGN_OR_RETURN(std::vector<IndexValueType>, rps,
                   Decode<std::vector<IndexValueType>>(existing_value.Value()));
  if (idx.IsUnique() && !key_has_null) {
    for (IndexValueType& value : rps) {
      if (value.pos == pos) {
        if (value.include != include) {
          value.include = include;
          ASSIGN_OR_RETURN(std::string, encoded, TryEncode(rps));
          RETURN_IF_FAIL(bpt.Update(txn, key, encoded));
        }
        return Status::kSuccess;
      }
      ASSIGN_OR_RETURN(bool, conflict,
                       TableInternal::CheckLiveKeyConflict(
                           *this, txn, idx, value.pos, new_row, wait_pos));
      if (conflict) {
        return Status::kDuplicates;
      }
    }
  }
  rps.push_back({pos, include});
  ASSIGN_OR_RETURN(std::string, encoded, TryEncode(rps));
  return bpt.Update(txn, key, encoded);
}

Status Table::IndexDelete(Transaction& txn, const Index& idx,
                          const RowPosition& pos) const {
  ASSIGN_OR_RETURN(Row, original_row, Read(txn, pos));
  return IndexDelete(txn, idx, pos, original_row);
}

Status Table::IndexDelete(Transaction& txn, const Index& idx,
                          const RowPosition& pos, const Row& original_row) {
  return RunIndexOpWithDrainEscalation(
      txn, idx, /*handle_wait_pos=*/false, [&](RowPosition*) {
        return IndexDeleteGuarded(txn, idx, pos, original_row);
      });
}

Status Table::IndexDeleteGuarded(Transaction& txn, const Index& idx,
                                 const RowPosition& pos,
                                 const Row& original_row) {
  if (idx.RetainsDeletedEntries()) {
    // Keep key -> RowPosition edge; RowPage MVCC governs visibility.
    return Status::kSuccess;
  }
  BPlusTree bpt(idx.pid_);
  const std::string key = idx.GenerateKey(original_row);
  txn.MarkIndexKeysChanged(idx.Root(), key);
  // NULL-bearing keys use the multi-value list encoding (see IndexInsert).
  if (idx.StoresSingleValue() && !KeyHasNull(idx, original_row)) {
    return bpt.Delete(txn, key);
  }
  if (CompositeNonUniqueIndexWritesEnabled()) {
    const Status comp_del =
        bpt.Delete(txn, LsmIndex::EncodeSqlCompositeKey(key, pos));
    if (comp_del != Status::kNotExists) {
      return comp_del;
    }
    // Fall through to legacy blob deletion for pre-composite/compacted rows.
  }
  StatusOr<std::string> existing_data = bpt.Read(txn, key);
  if (!existing_data.HasValue()) {
    return existing_data.GetStatus() == Status::kNotExists
               ? Status::kSuccess
               : existing_data.GetStatus();
  }
  ASSIGN_OR_RETURN(std::vector<IndexValueType>, values,
                   Decode<std::vector<IndexValueType>>(existing_data.Value()));
  std::erase_if(values, [&](const IndexValueType& v) { return v.pos == pos; });
  if (values.empty()) {
    return bpt.Delete(txn, key);
  }
  ASSIGN_OR_RETURN(std::string, encoded, TryEncode(values));
  return bpt.Update(txn, key, encoded);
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
  return IncGetPtr<LSTableStore>(incarnation_state_,
                                 &TableIncarnation::GetLSTableStoreRaw);
}
std::shared_ptr<const LSTableStore> Table::GetProjectedLSTableStore() const {
  return IncGetPtr<LSTableStore>(
      incarnation_state_, &TableIncarnation::GetProjectedLSTableStoreRaw);
}
std::shared_ptr<const TlcsFile> Table::GetBackingTlcsStore() const {
  return IncGetPtr<TlcsFile>(incarnation_state_,
                             &TableIncarnation::GetBackingTlcsStoreRaw);
}
std::shared_ptr<const TablePageDirectory> Table::GetCleanPageDirectory() const {
  return IncGetPtr<TablePageDirectory>(
      incarnation_state_, &TableIncarnation::GetCleanPageDirectoryRaw);
}

// NOLINTNEXTLINE(readability-make-member-function-const)
void Table::SetLSTableStore(std::shared_ptr<const LSTableStore> store) {
  RefillLSTableStore(std::move(store));
}
void Table::RefillLSTableStore(
    std::shared_ptr<const LSTableStore> store) const {
  if (incarnation_state_ != nullptr) {
    incarnation_state_->SetLSTableStoreRaw(std::move(store));
  }
}

// NOLINTNEXTLINE(readability-make-member-function-const)
void Table::SetProjectedLSTableStore(
    std::shared_ptr<const LSTableStore> store) {
  RefillProjectedLSTableStore(std::move(store));
}
void Table::RefillProjectedLSTableStore(
    std::shared_ptr<const LSTableStore> store) const {
  if (incarnation_state_ != nullptr) {
    incarnation_state_->SetProjectedLSTableStoreRaw(std::move(store));
  }
}

// NOLINTNEXTLINE(readability-make-member-function-const)
void Table::SetCleanPageDirectory(
    std::shared_ptr<const TablePageDirectory> dir) {
  RefillCleanPageDirectory(std::move(dir));
}
void Table::RefillCleanPageDirectory(
    std::shared_ptr<const TablePageDirectory> dir) const {
  if (incarnation_state_ != nullptr) {
    incarnation_state_->SetCleanPageDirectoryRaw(std::move(dir));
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

// NOLINTNEXTLINE(readability-make-member-function-const)
void Table::SetBackingTLCSStore(std::shared_ptr<const TlcsFile> store) {
  RefillBackingTLCSStore(std::move(store));
}
void Table::RefillBackingTLCSStore(
    std::shared_ptr<const TlcsFile> store) const {
  if (incarnation_state_ == nullptr) {
    return;
  }
  std::shared_ptr<const LSTableStore> res =
      store != nullptr ? store->ResidentStore() : nullptr;
  incarnation_state_->SetBackingTLCSStoreRaw(std::move(store));
  incarnation_state_->SetProjectedLSTableStoreRaw(nullptr);
  incarnation_state_->SetLSTableStoreRaw(std::move(res));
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
    if (!built->ordinal.emplace(pid, built->ordinal.size()).second) {
      return Corrupt("table page chain cycle at page " + std::to_string(pid));
    }
    ASSIGN_OR_RETURN(PageRef, page, GetRowPageShared(pm, pid));
    pid = page->body.row_page.next_page_id_;
  }
  // Publish only if no chain changed during the walk.
  if (incarnation_state_ != nullptr && pm->RowChainEpoch() == epoch) {
    incarnation_state_->SetChainOrdinalsRaw(built);
  }
  return std::shared_ptr<const TableChainOrdinals>(std::move(built));
}

std::vector<Table::ScanMorsel> Table::BuildScanMorsels(
    Transaction& txn, size_t pages_per_morsel, Status* status_out) const {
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
  std::vector<ScanMorsel> morsels;
  const auto append_pid = [&](page_id_t pid) {
    if (morsels.empty() || morsels.back().size() == pages_per_morsel) {
      morsels.emplace_back();
      morsels.back().reserve(pages_per_morsel);
    }
    morsels.back().push_back(pid);
  };
  const auto slice_pids = [&](const std::vector<page_id_t>& pids) {
    morsels.reserve((pids.size() + pages_per_morsel - 1) / pages_per_morsel);
    for (const page_id_t pid : pids) {
      append_pid(pid);
    }
    return std::move(morsels);
  };
  const bool ro_clean =
      txn.IsReadOnly() && !txn.IsFailed() && !RowsRewrittenInPlace();
  if (ro_clean) {
    std::shared_ptr<const LSTableStore> store =
        GetOrBuildLSTableStore(txn, *this, /*allow_lazy_build=*/false);
    if (store != nullptr && !store->page_ids.empty() &&
        store->layout_generation == LayoutGeneration() &&
        (!txn.HasAnyPageVersionChains() ||
         std::ranges::none_of(store->page_ids, [&](page_id_t pid) {
           return txn.HasPageVersionChains(pid);
         }))) {
      return slice_pids(store->page_ids);
    }
    if (auto tlcs = GetBackingTlcsStore();
        tlcs != nullptr && !txn.HasAnyPageVersionChains() &&
        tlcs->LayoutGeneration() == LayoutGeneration() &&
        tlcs->FirstPageId() == FirstPageId()) {
      std::vector<page_id_t> pids;
      if (tlcs->CollectPageIds(&pids) == Status::kSuccess && !pids.empty()) {
        return slice_pids(pids);
      }
    }
    if (txn.HasAnyPageVersionChains()) {
      txn.SweepCommittedVersionChains();
    }
    if (auto dir = GetCleanPageDirectory();
        dir != nullptr && !txn.HasAnyPageVersionChains() &&
        dir->layout_generation != 0 &&
        dir->layout_generation == LayoutGeneration() &&
        dir->first_pid == FirstPageId() && !dir->page_ids.empty()) {
      return slice_pids(dir->page_ids);
    }
  }

  const uint64_t gen_before = LayoutGeneration();
  const bool can_cache_dir =
      ro_clean && !txn.HasAnyPageVersionChains() && gen_before != 0;
  bool saw_invisible_tail = false;
  std::unordered_set<page_id_t> visited;
  PageManager* const pm = txn.GetPageManager();
  for (page_id_t page_id = first_pid_; page_id != 0;) {
    if (!visited.insert(page_id).second) {
      return fail(
          Corrupt("table page chain cycle at page " + std::to_string(page_id)));
    }
    StatusOr<PageRef> page = GetRowPageShared(pm, page_id);
    if (!page.HasValue()) {
      return fail(page.GetStatus());
    }
    const page_id_t next_page = page.Value()->body.row_page.next_page_id_;
    if (next_page != 0 &&
        pm->CheckTableTailPage(txn.ID(), first_pid_, next_page) !=
            Status::kSuccess) {
      if (pm->TailPageInvisibleToSnapshot(txn, first_pid_, next_page)) {
        saw_invisible_tail = true;
        append_pid(page_id);
        break;
      }
      page.Value().PageUnlock();
      if (const Status waited =
              pm->WaitForTableTailPage(txn, first_pid_, next_page);
          waited != Status::kSuccess) {
        return fail(waited);
      }
      visited.erase(page_id);
      continue;
    }
    append_pid(page_id);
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
  static thread_local Cache cache;
  const uint64_t generation = LayoutGeneration();
  const bool matching =
      cache.counts && cache.owner.lock() == incarnation_state_ &&
      cache.generation == generation && cache.head == first_pid_ &&
      cache.column == column && cache.minimum == minimum && cache.span == span;
  auto validate_page = [&](page_id_t pid, page_id_t* expected, bool reject_stub,
                           lsn_t* lsn_out,
                           std::optional<PageRef>* page_out) -> bool {
    if (pid != *expected) {
      return false;
    }
    auto ref = txn.GetPageManager()->GetPage(pid, true);
    if (!ref.HasValue() || ref.Value().IsNull() ||
        ref.Value()->Type() != PageType::kRowPage ||
        txn.HasPageVersionChains(pid)) {
      return false;
    }
    const Page& page = *ref.Value();
    if (reject_stub && page.body.row_page.IsColumnarStub()) {
      return false;
    }
    *expected = page.body.row_page.next_page_id_;
    *lsn_out = page.PageLSN();
    if (page_out != nullptr) {
      page_out->emplace(ref.MoveValue());
    }
    return true;
  };
  if (cached_pages_only) {
    if (!matching) {
      return nullptr;
    }
    page_id_t expected = first_pid_;
    for (const auto& [pid, lsn] : cache.stamps) {
      lsn_t page_lsn = 0;
      if (!validate_page(pid, &expected, false, &page_lsn, nullptr)) {
        return nullptr;
      }
      if (page_lsn != lsn) {
        cache.counts.reset();
        return nullptr;
      }
    }
    return (expected == 0 && generation == LayoutGeneration() &&
            !txn.IsFailed())
               ? cache.counts
               : nullptr;
  }
  const bool hit = matching && cache.stamps.size() == pages;
  auto counts = hit ? nullptr : std::make_shared<IntegerKeyCounts>();
  std::vector<std::pair<page_id_t, lsn_t>> stamps;
  if (!hit) {
    counts->counts.assign(span, 0);
    stamps.reserve(pages);
  }
  size_t index = 0;
  page_id_t expected_page = first_pid_;
  Row row;
  const std::vector<slot_t> projection{column};
  for (const auto& morsel : morsels) {
    for (page_id_t pid : morsel) {
      lsn_t page_lsn = 0;
      std::optional<PageRef> ref;
      if (!validate_page(pid, &expected_page, true, &page_lsn, &ref)) {
        return nullptr;
      }
      if (hit) {
        if (cache.stamps[index++] != std::pair{pid, page_lsn}) {
          cache.counts.reset();
          return nullptr;
        }
        continue;
      }
      if (!ref.has_value()) {
        return nullptr;
      }
      stamps.emplace_back(pid, page_lsn);
      const RowPage& rows = (*ref)->body.row_page;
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
        if (!row[0].IsNull()) {
          const uint64_t offset =
              static_cast<uint64_t>(row[0].value.int_value) -
              static_cast<uint64_t>(minimum);
          if (offset < span) {
            ++counts->counts[offset];
          }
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
    if (!indexes_[i].sc_.key_.empty()) {
      ret.emplace(indexes_[i].sc_.key_[0], i);
    }
  }
  return ret;
}

Encoder& operator<<(Encoder& e, const VectorIndexEntry& v) {
  return e << v.sc << v.dim << v.params.m << v.params.ef_construction
           << v.params.ef_search << v.params.seed << v.generation;
}

Decoder& operator>>(Decoder& d, VectorIndexEntry& v) {
  v.graph.reset();
  return d >> v.sc >> v.dim >> v.params.m >> v.params.ef_construction >>
         v.params.ef_search >> v.params.seed >> v.generation;
}

std::ostream& operator<<(std::ostream& o, const VectorIndexEntry& v) {
  return o << "VectorIndexEntry(sc=" << v.sc << ", dim=" << v.dim
           << ", m=" << v.params.m
           << ", ef_construction=" << v.params.ef_construction
           << ", ef_search=" << v.params.ef_search << ")";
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
  o << "Table(schema=" << t.schema_ << ", first_pid=" << t.first_pid_
    << ", last_pid=" << t.last_pid_ << ", incarnation=" << t.incarnation_;
  if (t.incarnation_state_ != nullptr) {
    o << ", layout_generation=" << t.incarnation_state_->LayoutGeneration()
      << ", rows_rewritten_in_place="
      << (t.incarnation_state_->RowsRewrittenInPlace() ? "true" : "false");
  }
  const auto print_vec = [&](std::string_view label, const auto& vec) {
    o << label;
    for (size_t i = 0; i < vec.size(); ++i) {
      o << (i != 0 ? ", " : "") << vec[i];
    }
    o << "]";
  };
  print_vec(", indexes=[", t.indexes_);
  if (!t.search_indexes_.empty()) {
    print_vec(", search_indexes=[", t.search_indexes_);
  }
  if (!t.vector_indexes_.empty()) {
    print_vec(", vector_indexes=[", t.vector_indexes_);
  }
  o << ")";
  return o;
}

Decoder& operator>>(Decoder& d, Table& t) {
  d >> t.schema_;
  return TableInternal::DecodeTail(d, t);
}

Decoder& DecodeLegacyTable(Decoder& d, Table& t) {
  DecodeLegacySchema(d, t.schema_);
  return TableInternal::DecodeTail(d, t);
}

}  // namespace tinylamb
