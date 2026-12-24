/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/foreign_key.hpp"

#include <algorithm>
#include <atomic>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/spill/spill_store.hpp"
#include "common/value_type.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/ooc/external_sorter.hpp"
#include "table/table.hpp"
#include "transaction/transaction.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/row_block_codec.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

constexpr size_t kDefaultForeignKeyBudgetBytes = 8ULL << 20;
constexpr size_t kSortedLeafTargetBytes = 16ULL << 10;
constexpr size_t kMaxTopLevelMetas = 2048;
constexpr size_t kRowPosFlushBatch = 1024;
constexpr size_t kUpdateBlockTargetBytes = 16ULL << 10;
constexpr uint64_t kRowPosNullPackSentinel =
    std::numeric_limits<uint64_t>::max();

std::atomic<size_t>& BudgetOverrideForTest() noexcept {
  static std::atomic<size_t> val{0};
  return val;
}

uint64_t PackRowPosition(const RowPosition& rp) noexcept {
  return (static_cast<uint64_t>(rp.page_id) << 32) |
         static_cast<uint64_t>(static_cast<uint32_t>(rp.slot));
}

template <typename T>
void AppendPod(std::string* dst, T v) {
  const size_t pos = dst->size();
  dst->resize(pos + sizeof(T));
  std::memcpy(dst->data() + pos, &v, sizeof(T));
}

template <typename T>
bool ReadPod(std::string_view* src, T* out) noexcept {
  if (src->size() < sizeof(T)) {
    return false;
  }
  std::copy_n(src->begin(), sizeof(T), reinterpret_cast<char*>(out));
  src->remove_prefix(sizeof(T));
  return true;
}

size_t EstimateKeyEntryBytes(size_t key_len) noexcept {
  return (sizeof(uint64_t) * 4) + key_len + 16;
}

ExternalSorter::Options MakeFkSorterOpts(SpillStore* store, size_t budget,
                                         bool force_spill,
                                         size_t key_cols = 1) {
  ExternalSorter::Options opts;
  opts.spill_store = store;
  opts.memory_budget_bytes = std::max<size_t>(size_t{16} << 10, budget);
  opts.force_spill = force_spill || budget < (size_t{64} << 10);
  opts.keys.reserve(key_cols);
  for (size_t c = 0; c < key_cols; ++c) {
    opts.keys.push_back(OocSortKey{.column_index = static_cast<slot_t>(c),
                                   .ascending = true,
                                   .nulls_first = std::nullopt,
                                   .collation = Collation::kNone});
  }
  return opts;
}

template <typename OnKey>
Status ParseCountedKeyBlock(std::string_view sv, const char* kind,
                            OnKey&& on_key) {
  uint32_t n = 0;
  if (!ReadPod(&sv, &n)) {
    return StatusError(StatusCode::kCorrupt,
                       std::string("corrupt FK ") + kind + " header");
  }
  for (uint32_t i = 0; i < n; ++i) {
    uint32_t klen = 0;
    if (!ReadPod(&sv, &klen) || sv.size() < klen) {
      return StatusError(StatusCode::kCorrupt,
                         std::string("corrupt FK ") + kind + " key");
    }
    const std::string_view key = sv.substr(0, klen);
    sv.remove_prefix(klen);
    RETURN_IF_FAIL(on_key(key, &sv));
  }
  return Status::kSuccess;
}

template <typename OnEntry>
Status ParseLeafBlock(std::string_view sv, OnEntry&& on_entry) {
  return ParseCountedKeyBlock(
      sv, "leaf", [&](std::string_view key, std::string_view* rem) -> Status {
        int64_t cnt = 0;
        if (!ReadPod(rem, &cnt)) {
          return StatusError(StatusCode::kCorrupt, "corrupt FK leaf count");
        }
        return on_entry(key, cnt);
      });
}

template <typename OnMeta>
Status ParseDirBlock(std::string_view sv, OnMeta&& on_meta) {
  return ParseCountedKeyBlock(
      sv, "dir", [&](std::string_view fk, std::string_view* rem) -> Status {
        uint64_t loff = 0;
        uint32_t llen = 0;
        if (!ReadPod(rem, &loff) || !ReadPod(rem, &llen)) {
          return StatusError(StatusCode::kCorrupt, "corrupt FK dir pointer");
        }
        return on_meta(fk, loff, llen);
      });
}

void DropSpillWriter(std::unique_ptr<SpillSegmentWriter>& writer,
                     const std::shared_ptr<SpillStore>& store) noexcept {
  if (writer != nullptr) {
    const SpillSegmentId sid = writer->SegmentId();
    writer.reset();
    if (store != nullptr && sid != kInvalidSpillSegmentId) {
      store->DropSegment(sid);
    }
  }
}

Status DrainCountMap(
    std::unordered_map<std::string, int64_t>& map, size_t& remaining_bytes,
    ProcessMemoryCharge& mem_charge,
    const std::function<Status(std::string_view, int64_t)>& emit) {
  size_t batch_released = 0;
  Status status = Status::kSuccess;
  while (!map.empty()) {
    auto node = map.extract(map.begin());
    const size_t entry_bytes = EstimateKeyEntryBytes(node.key().size());
    status = emit(node.key(), node.mapped());
    if (status != Status::kSuccess) {
      break;
    }
    const size_t drop = std::min(entry_bytes, remaining_bytes);
    remaining_bytes -= drop;
    batch_released += drop;
    if (batch_released >= 4096) {
      mem_charge.Release(batch_released);
      batch_released = 0;
    }
  }
  if (batch_released > 0) {
    mem_charge.Release(batch_released);
  }
  std::unordered_map<std::string, int64_t>{}.swap(map);
  if (remaining_bytes > 0) {
    mem_charge.Release(remaining_bytes);
    remaining_bytes = 0;
  }
  return status;
}

const Index* FindParentLookupIndex(const Table& parent, const Transaction& txn,
                                   size_t parent_offset) {
  const Schema& schema = parent.GetSchema();
  if (parent_offset >= schema.ColumnCount()) {
    return nullptr;
  }
  const Column& col = schema.GetColumn(parent_offset);
  const bool simple_type =
      col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate ||
      col.Type() == ValueType::kTimestamp ||
      col.Type() == ValueType::kDatetime || col.Type() == ValueType::kTime ||
      (col.Type() == ValueType::kVarChar && col.GetCollation() == 0);
  if (!simple_type) {
    return nullptr;
  }
  const Index* fallback_idx = nullptr;
  for (size_t i = 0; i < parent.IndexCount(); ++i) {
    const Index& idx = parent.GetIndex(i);
    if (idx.IsSearch() || idx.sc_.key_.size() != 1 ||
        idx.sc_.key_[0] != parent_offset ||
        txn.IndexKeysMayBeStale(idx.Root())) {
      continue;
    }
    if (idx.StoresSingleValue() && !idx.RetainsDeletedEntries()) {
      return &idx;
    }
    if (fallback_idx == nullptr) {
      fallback_idx = &idx;
    }
  }
  return fallback_idx;
}

Status CheckScanTimeoutStep(uint64_t* steps, Transaction& txn) {
  if ((++(*steps) & 255U) == 0 && txn.HasStatementTimeout()) {
    return txn.CheckStatementTimeout();
  }
  return Status::kSuccess;
}

Status ReserveOrFail(ProcessMemoryCharge* charge, size_t bytes) {
  if (bytes > 0 && !charge->TryAddWithReclaim(bytes)) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "query memory limit exceeded in foreign key check");
  }
  return Status::kSuccess;
}

}  // namespace

std::string ForeignKeyString(const Value& value) {
  Value canonical = relational_detail::CanonicalDistinctValue(value);
  if (canonical.type == ValueType::kInterval) {
    const IntervalValue& iv = canonical.AsInterval();
    std::string encoded(1, static_cast<char>(canonical.type));
    encoded.push_back('\x01');
    encoded += std::to_string(iv.months) + "/" + std::to_string(iv.days) + "/" +
               std::to_string(iv.nanos);
    return encoded;
  }
  if (canonical.type == ValueType::kTimestamp ||
      canonical.type == ValueType::kDatetime) {
    const TimestampValue& ts = canonical.value.timestamp_value;
    return std::string(1, static_cast<char>(canonical.type)) +
           std::to_string(ts.seconds) + "/" + std::to_string(ts.nanos);
  }
  if (canonical.type == ValueType::kTime) {
    return std::string(1, static_cast<char>(canonical.type)) +
           std::to_string(canonical.value.int_value);
  }
  if (canonical.type == ValueType::kVarChar) {
    std::string encoded(1, static_cast<char>(canonical.type));
    encoded.push_back('\x00');
    encoded += canonical.AsString();
    return encoded;
  }
  return std::string(1, static_cast<char>(canonical.type)) +
         canonical.AsString();
}

Value EncodeForeignKeyTuple(std::span<const Value> values) {
  if (values.empty()) {
    return Value();
  }
  if (values.size() == 1) {
    return values[0];
  }
  for (const Value& v : values) {
    if (v.IsNull()) {
      return Value();
    }
  }
  std::string buf;
  for (const Value& v : values) {
    const std::string part = ForeignKeyString(v);
    const auto len = static_cast<uint32_t>(part.size());
    buf.push_back(static_cast<char>(len & 0xFFU));
    buf.push_back(static_cast<char>((len >> 8U) & 0xFFU));
    buf.push_back(static_cast<char>((len >> 16U) & 0xFFU));
    buf.push_back(static_cast<char>((len >> 24U) & 0xFFU));
    buf.append(part);
  }
  return Value::Bytes(std::move(buf));
}

bool ParentKeyIsUnique(const Table& target,
                       std::span<const size_t> parent_offsets) {
  if (parent_offsets.empty()) {
    return false;
  }
  const Schema& sc = target.GetSchema();
  if (parent_offsets.size() == 1) {
    if (parent_offsets[0] < sc.ColumnCount() &&
        sc.GetColumn(parent_offsets[0]).GetConstraint().IsUnique()) {
      return true;
    }
  }
  for (size_t i = 0; i < target.IndexCount(); ++i) {
    const Index& idx = target.GetIndex(i);
    if (!idx.IsUnique() || idx.sc_.key_.size() != parent_offsets.size()) {
      continue;
    }
    bool all_match = true;
    for (const slot_t k : idx.sc_.key_) {
      if (std::ranges::find(parent_offsets, static_cast<size_t>(k)) ==
          parent_offsets.end()) {
        all_match = false;
        break;
      }
    }
    if (all_match) {
      return true;
    }
  }
  return false;
}

void ForeignKeyCounts::SetBudgetBytesForTest(size_t bytes) noexcept {
  BudgetOverrideForTest().store(bytes, std::memory_order_release);
}

size_t ForeignKeyCounts::EffectiveBudgetBytes() noexcept {
  const size_t override_bytes =
      BudgetOverrideForTest().load(std::memory_order_acquire);
  if (override_bytes > 0) {
    return override_bytes;
  }
  size_t cap = kDefaultForeignKeyBudgetBytes;
  const size_t pool_max = ProcessMemoryBudget::Global().EffectivePoolMaxBytes(
      MemoryPoolKind::kQuery);
  if (pool_max > 0) {
    cap = std::min(cap, std::max<size_t>(size_t{4} << 10, pool_max / 4));
  }
  return cap;
}

ForeignKeyCounts::ForeignKeyCounts() : budget_bytes_(EffectiveBudgetBytes()) {}

ForeignKeyCounts::~ForeignKeyCounts() { ReleaseSpillSegment(); }

void ForeignKeyCounts::MoveFrom(ForeignKeyCounts&& other) noexcept {
  budget_bytes_ = other.budget_bytes_;
  spilled_ = std::exchange(other.spilled_, false);
  counts_ = std::move(other.counts_);
  in_mem_bytes_ = std::exchange(other.in_mem_bytes_, 0);
  delta_counts_ = std::move(other.delta_counts_);
  delta_bytes_ = std::exchange(other.delta_bytes_, 0);
  mem_charge_ = std::move(other.mem_charge_);
  store_ = std::move(other.store_);
  segment_id_ = std::exchange(other.segment_id_, kInvalidSpillSegmentId);
  two_level_ = std::exchange(other.two_level_, false);
  top_metas_ = std::move(other.top_metas_);
  parent_table_ = std::exchange(other.parent_table_, nullptr);
  parent_txn_ = std::exchange(other.parent_txn_, nullptr);
  parent_index_ = std::exchange(other.parent_index_, nullptr);
  parent_offset_ = std::exchange(other.parent_offset_, 0);
  index_backed_ = std::exchange(other.index_backed_, false);
  index_probe_cache_ = std::move(other.index_probe_cache_);
  index_cache_bytes_ = std::exchange(other.index_cache_bytes_, 0);
  index_probe_count_ = std::exchange(other.index_probe_count_, 0);
  other.ClearSpillBlockCaches();
}

ForeignKeyCounts::ForeignKeyCounts(ForeignKeyCounts&& other) noexcept {
  MoveFrom(std::move(other));
}

ForeignKeyCounts& ForeignKeyCounts::operator=(
    ForeignKeyCounts&& other) noexcept {
  if (this != &other) {
    ReleaseSpillSegment();
    MoveFrom(std::move(other));
  }
  return *this;
}

void ForeignKeyCounts::ClearSpillBlockCaches() const noexcept {
  cached_dir_.Clear();
  dir_read_buf_.clear();
  for (DecodedLeafBlock& slot : cached_leaves_) {
    slot.Clear();
  }
  leaf_cache_clock_ = 0;
}

void ForeignKeyCounts::ReleaseSpillSegment() noexcept {
  ClearSpillBlockCaches();
  if (store_ != nullptr && segment_id_ != kInvalidSpillSegmentId) {
    store_->DropSegment(segment_id_);
  }
  segment_id_ = kInvalidSpillSegmentId;
  top_metas_.clear();
  two_level_ = false;
}

Status ForeignKeyCounts::BuildSortedSegment(
    const std::function<Status(
        const std::function<Status(std::string_view, int64_t)>&)>& producer) {
  if (store_ == nullptr) {
    store_ = std::make_shared<SpillStore>();
  }
  ExternalSorter sorter(
      MakeFkSorterOpts(store_.get(), budget_bytes_,
                       ProcessMemoryBudget::Global().AlwaysSpillEnabled()));

  RETURN_IF_FAIL(
      producer([&](std::string_view key_sv, int64_t count) -> Status {
        return sorter.AddRow(Row({Value(std::string(key_sv)), Value(count)}));
      }));
  RETURN_IF_FAIL(sorter.Finish());

  ASSIGN_OR_RETURN(SpillSegmentId, new_seg, store_->AllocateSegment());
  uint64_t seg_offset = 0;
  auto abort_seg = [&](const Status& st) -> Status {
    store_->DropSegment(new_seg);
    return st;
  };

  std::vector<LeafMeta> leaf_metas;
  std::string block_buf;
  block_buf.reserve(kSortedLeafTargetBytes);
  std::string block_first_key;
  uint32_t block_entries = 0;

  auto flush_block = [&](const std::string& bytes, std::string first_key,
                         std::vector<LeafMeta>* metas,
                         const char* kind) -> Status {
    if (!std::in_range<uint32_t>(bytes.size())) {
      return StatusError(StatusCode::kInvalidArgument,
                         std::string("foreign key spill ") + kind +
                             " exceeds the file format limit");
    }
    RETURN_IF_FAIL(store_->Append(new_seg, bytes.data(), bytes.size()));
    metas->push_back({std::move(first_key), seg_offset,
                      static_cast<uint32_t>(bytes.size())});
    seg_offset += bytes.size();
    return Status::kSuccess;
  };
  auto flush_leaf = [&]() -> Status {
    if (block_entries == 0) {
      return Status::kSuccess;
    }
    std::string framed;
    framed.reserve(sizeof(uint32_t) + block_buf.size());
    AppendPod(&framed, block_entries);
    framed.append(block_buf);
    RETURN_IF_FAIL(
        flush_block(framed, std::move(block_first_key), &leaf_metas, "leaf"));
    block_buf.clear();
    block_first_key.clear();
    block_entries = 0;
    return Status::kSuccess;
  };

  std::string cur_key;
  int64_t cur_count = 0;
  auto emit_merged = [&](const std::string& key, int64_t count) -> Status {
    if (count <= 0) {
      return Status::kSuccess;
    }
    if (block_entries > 0 && sizeof(uint32_t) + block_buf.size() +
                                     sizeof(uint32_t) + key.size() +
                                     sizeof(int64_t) >
                                 kSortedLeafTargetBytes) {
      RETURN_IF_FAIL(flush_leaf());
    }
    if (block_entries == 0) {
      block_first_key = key;
    }
    AppendPod(&block_buf, static_cast<uint32_t>(key.size()));
    block_buf.append(key);
    AppendPod(&block_buf, count);
    ++block_entries;
    return Status::kSuccess;
  };
  Row sorted_row;
  while (true) {
    StatusOr<bool> has_row_or = sorter.NextRow(&sorted_row);
    if (!has_row_or.HasValue()) {
      return abort_seg(has_row_or.GetStatus());
    }
    if (!has_row_or.Value()) {
      break;
    }
    const std::string_view k = sorted_row[0].AsStringView();
    const int64_t cnt = sorted_row[1].AsInt64();
    if (!cur_key.empty() && k == cur_key) {
      cur_count += cnt;
    } else {
      if (!cur_key.empty()) {
        if (Status st = emit_merged(cur_key, cur_count);
            st != Status::kSuccess) {
          return abort_seg(st);
        }
      }
      cur_key.assign(k.data(), k.size());
      cur_count = cnt;
    }
  }
  if (!cur_key.empty()) {
    if (Status st = emit_merged(cur_key, cur_count); st != Status::kSuccess) {
      return abort_seg(st);
    }
  }
  if (Status st = flush_leaf(); st != Status::kSuccess) {
    return abort_seg(st);
  }

  std::vector<LeafMeta> next_top;
  bool next_two_level = leaf_metas.size() > kMaxTopLevelMetas;
  if (!next_two_level) {
    next_top = std::move(leaf_metas);
  } else {
    const size_t per_dir =
        (leaf_metas.size() + kMaxTopLevelMetas - 1) / kMaxTopLevelMetas;
    next_top.reserve(kMaxTopLevelMetas);
    for (size_t i = 0; i < leaf_metas.size(); i += per_dir) {
      const size_t end = std::min(leaf_metas.size(), i + per_dir);
      std::string dir_buf;
      dir_buf.reserve((end - i) * 16);
      AppendPod(&dir_buf, static_cast<uint32_t>(end - i));
      for (size_t j = i; j < end; ++j) {
        const LeafMeta& lm = leaf_metas[j];
        AppendPod(&dir_buf, static_cast<uint32_t>(lm.first_key.size()));
        dir_buf.append(lm.first_key);
        AppendPod(&dir_buf, lm.offset);
        AppendPod(&dir_buf, lm.length);
      }
      if (Status st =
              flush_block(dir_buf, leaf_metas[i].first_key, &next_top, "dir");
          st != Status::kSuccess) {
        return abort_seg(st);
      }
    }
  }

  ReleaseSpillSegment();
  segment_id_ = new_seg;
  top_metas_ = std::move(next_top);
  two_level_ = next_two_level;
  spilled_ = true;
  return Status::kSuccess;
}

Status ForeignKeyCounts::SpillInMemoryToSortedSegment() {
  std::unordered_map<std::string, int64_t> old_counts;
  old_counts.swap(counts_);
  size_t remaining_bytes = in_mem_bytes_;
  in_mem_bytes_ = 0;
  return BuildSortedSegment(
      [&](const std::function<Status(std::string_view, int64_t)>& emit)
          -> Status {
        return DrainCountMap(old_counts, remaining_bytes, mem_charge_, emit);
      });
}

Status ForeignKeyCounts::RebuildWithDeltas() {
  const SpillSegmentId old_seg = segment_id_;
  std::vector<LeafMeta> old_top = std::move(top_metas_);
  const bool old_two_level = two_level_;
  std::unordered_map<std::string, int64_t> old_deltas;
  old_deltas.swap(delta_counts_);
  size_t remaining_delta_bytes = delta_bytes_;
  delta_bytes_ = 0;

  ClearSpillBlockCaches();
  segment_id_ = kInvalidSpillSegmentId;
  top_metas_.clear();
  two_level_ = false;

  auto decode_leaf_block =
      [&](uint64_t off, uint32_t len,
          const std::function<Status(std::string_view, int64_t)>& emit)
      -> Status {
    std::string buf(len, '\0');
    RETURN_IF_FAIL(store_->Read(old_seg, off, buf.data(), len));
    return ParseLeafBlock(buf, emit);
  };

  const Status build_st = BuildSortedSegment(
      [&](const std::function<Status(std::string_view, int64_t)>& emit)
          -> Status {
        if (old_seg != kInvalidSpillSegmentId) {
          for (const LeafMeta& top : old_top) {
            if (!old_two_level) {
              RETURN_IF_FAIL(decode_leaf_block(top.offset, top.length, emit));
            } else {
              std::string dir_raw(top.length, '\0');
              RETURN_IF_FAIL(store_->Read(old_seg, top.offset, dir_raw.data(),
                                          top.length));
              RETURN_IF_FAIL(ParseDirBlock(
                  dir_raw, [&](std::string_view, uint64_t loff, uint32_t llen) {
                    return decode_leaf_block(loff, llen, emit);
                  }));
            }
          }
        }
        return DrainCountMap(old_deltas, remaining_delta_bytes, mem_charge_,
                             emit);
      });
  if (old_seg != kInvalidSpillSegmentId && store_ != nullptr) {
    store_->DropSegment(old_seg);
  }
  return build_st;
}

StatusOr<int64_t> ForeignKeyCounts::LookupSpilledCount(
    std::string_view key) const {
  if (top_metas_.empty() || store_ == nullptr ||
      segment_id_ == kInvalidSpillSegmentId) {
    return int64_t{0};
  }
  auto find_meta = [](const std::vector<LeafMeta>& metas, std::string_view k) {
    auto it = std::upper_bound(metas.begin(), metas.end(), k,
                               [](std::string_view needle, const LeafMeta& m) {
                                 return needle < m.first_key;
                               });
    return it == metas.begin() ? nullptr : &*std::prev(it);
  };
  const LeafMeta* leaf = find_meta(top_metas_, key);
  if (leaf == nullptr) {
    return int64_t{0};
  }
  auto read_block = [&](uint64_t off, uint32_t len, std::string& buf,
                        auto&& parse) -> Status {
    buf.resize(len);
    RETURN_IF_FAIL(store_->Read(segment_id_, off, buf.data(), len));
    return parse(std::string_view(buf.data(), len));
  };
  uint64_t leaf_off = leaf->offset;
  uint32_t leaf_len = leaf->length;
  if (two_level_) {
    if (cached_dir_.offset != leaf->offset ||
        cached_dir_.length != leaf->length) {
      std::vector<LeafMeta> decoded;
      const Status dst = read_block(
          leaf->offset, leaf->length, dir_read_buf_, [&](std::string_view sv) {
            return ParseDirBlock(
                sv, [&](std::string_view fk, uint64_t loff, uint32_t llen) {
                  decoded.push_back({std::string(fk), loff, llen});
                  return Status::kSuccess;
                });
          });
      if (dst != Status::kSuccess) {
        cached_dir_.Clear();
        return dst;
      }
      cached_dir_.offset = leaf->offset;
      cached_dir_.length = leaf->length;
      cached_dir_.entries = std::move(decoded);
    }
    const LeafMeta* dir_leaf = find_meta(cached_dir_.entries, key);
    if (dir_leaf == nullptr) {
      return int64_t{0};
    }
    leaf_off = dir_leaf->offset;
    leaf_len = dir_leaf->length;
  }
  const size_t active_slots =
      budget_bytes_ >= (size_t{64} << 10) ? kLeafBlockCacheSlots : 1;
  DecodedLeafBlock* cached_slot = nullptr;
  size_t victim = 0;
  for (size_t i = 0; i < active_slots; ++i) {
    if (cached_leaves_[i].offset == leaf_off &&
        cached_leaves_[i].length == leaf_len) {
      cached_slot = &cached_leaves_[i];
      break;
    }
    if (cached_leaves_[i].stamp < cached_leaves_[victim].stamp) {
      victim = i;
    }
  }
  if (cached_slot == nullptr) {
    DecodedLeafBlock& slot = cached_leaves_[victim];
    slot.Clear();
    const Status lst =
        read_block(leaf_off, leaf_len, slot.raw_buf, [&](std::string_view sv) {
          return ParseLeafBlock(sv, [&](std::string_view k, int64_t cnt) {
            slot.entries.push_back({k, cnt});
            return Status::kSuccess;
          });
        });
    if (lst != Status::kSuccess) {
      slot.Clear();
      return lst;
    }
    slot.offset = leaf_off;
    slot.length = leaf_len;
    cached_slot = &slot;
  }
  cached_slot->stamp = ++leaf_cache_clock_;
  auto lb =
      std::lower_bound(cached_slot->entries.begin(), cached_slot->entries.end(),
                       key, [](const LeafEntry& e, std::string_view needle) {
                         return e.key < needle;
                       });
  return (lb != cached_slot->entries.end() && lb->key == key) ? lb->count
                                                              : int64_t{0};
}

Status ForeignKeyCounts::MaterializeFromParent() const {
  if (!index_backed_) {
    return Status::kSuccess;
  }
  decltype(index_probe_cache_){}.swap(index_probe_cache_);
  if (index_cache_bytes_ > 0) {
    mem_charge_.Release(index_cache_bytes_);
    index_cache_bytes_ = 0;
  }
  index_backed_ = false;
  if (parent_table_ == nullptr || parent_txn_ == nullptr) {
    return Status::kSuccess;
  }
  ASSIGN_OR_RETURN(
      ForeignKeyCounts, built,
      BuildForeignKeyCounts(*parent_table_, *parent_txn_, parent_offset_));
  const_cast<ForeignKeyCounts*>(this)->MoveFrom(std::move(built));
  return Status::kSuccess;
}

Status ForeignKeyCounts::IncrementKey(const Value& key) {
  if (key.IsNull()) {
    return Status::kSuccess;
  }
  if (index_backed_) {
    RETURN_IF_FAIL(MaterializeFromParent());
  }
  std::string enc = ForeignKeyString(key);
  if (spilled_) {
    return ApplySpilledDelta(std::move(enc), 1);
  }
  if (auto it = counts_.find(enc); it != counts_.end()) {
    ++it->second;
    return Status::kSuccess;
  }
  const size_t entry_bytes = EstimateKeyEntryBytes(enc.size());
  if (!ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
      in_mem_bytes_ + entry_bytes <= budget_bytes_ &&
      mem_charge_.TryAddWithReclaim(entry_bytes)) {
    counts_.emplace(std::move(enc), 1);
    in_mem_bytes_ += entry_bytes;
    return Status::kSuccess;
  }
  counts_.emplace(std::move(enc), 1);
  return SpillInMemoryToSortedSegment();
}

Status ForeignKeyCounts::DecrementKey(const Value& key) {
  if (key.IsNull()) {
    return Status::kSuccess;
  }
  if (index_backed_) {
    RETURN_IF_FAIL(MaterializeFromParent());
  }
  std::string enc = ForeignKeyString(key);
  if (spilled_) {
    return ApplySpilledDelta(std::move(enc), -1);
  }
  if (auto it = counts_.find(enc); it != counts_.end() && --it->second <= 0) {
    const size_t entry_bytes = EstimateKeyEntryBytes(it->first.size());
    counts_.erase(it);
    in_mem_bytes_ =
        in_mem_bytes_ > entry_bytes ? in_mem_bytes_ - entry_bytes : 0;
    mem_charge_.Release(entry_bytes);
  }
  return Status::kSuccess;
}

Status ForeignKeyCounts::ApplySpilledDelta(std::string encoded, int64_t delta) {
  if (auto found = delta_counts_.find(encoded); found != delta_counts_.end()) {
    found->second += delta;
    return Status::kSuccess;
  }
  const size_t entry_bytes = EstimateKeyEntryBytes(encoded.size());
  RETURN_IF_FAIL(ReserveOrFail(&mem_charge_, entry_bytes));
  delta_counts_.emplace(std::move(encoded), delta);
  delta_bytes_ += entry_bytes;
  if (delta_bytes_ > std::max<size_t>(4096, budget_bytes_ / 2)) {
    return RebuildWithDeltas();
  }
  return Status::kSuccess;
}

StatusOr<bool> ForeignKeyCounts::Contains(const Value& key) const {
  if (key.IsNull()) {
    return false;
  }
  const std::string encoded = ForeignKeyString(key);
  if (index_backed_) {
    if (const auto cached = index_probe_cache_.find(encoded);
        cached != index_probe_cache_.end()) {
      return cached->second;
    }
    const Schema& parent_schema = parent_table_->GetSchema();
    const bool probe_eligible =
        parent_table_ != nullptr && parent_txn_ != nullptr &&
        parent_index_ != nullptr &&
        parent_offset_ < parent_schema.ColumnCount() &&
        !parent_txn_->IndexKeysMayBeStale(parent_index_->Root()) &&
        !key.IsCaseInsensitive() && !key.IsInterval() &&
        key.type == parent_schema.GetColumn(parent_offset_).Type() &&
        key.IsUnsigned() ==
            parent_schema.GetColumn(parent_offset_).IsUnsigned();
    if (!probe_eligible) {
      RETURN_IF_FAIL(MaterializeFromParent());
    } else {
      ++index_probe_count_;
      std::vector<Value> probe_vals = {key};
      auto idx_it = parent_table_->BeginIndexScan(*parent_txn_, *parent_index_,
                                                  probe_vals, probe_vals, true);
      bool found = false;
      for (; idx_it.IsValid(); ++idx_it) {
        const Row& current = *idx_it;
        if (parent_offset_ < current.values_.size() &&
            !current[parent_offset_].IsNull() &&
            ForeignKeyString(current[parent_offset_]) == encoded) {
          found = true;
          break;
        }
      }
      RETURN_IF_FAIL(idx_it.GetStatus());
      const size_t entry_bytes = EstimateKeyEntryBytes(encoded.size());
      const size_t cache_cap =
          std::min<size_t>(budget_bytes_ / 2, size_t{256} << 10);
      if (index_probe_cache_.size() < 4096 &&
          index_cache_bytes_ + entry_bytes <= cache_cap &&
          mem_charge_.TryAdd(entry_bytes)) {
        index_probe_cache_.emplace(encoded, found);
        index_cache_bytes_ += entry_bytes;
      }
      return found;
    }
  }
  if (!spilled_) {
    const auto found = counts_.find(encoded);
    return found != counts_.end() && found->second > 0;
  }
  int64_t delta = 0;
  if (const auto dfound = delta_counts_.find(encoded);
      dfound != delta_counts_.end()) {
    delta = dfound->second;
  }
  ASSIGN_OR_RETURN(int64_t, base, LookupSpilledCount(encoded));
  return (base + delta) > 0;
}

void BuildSortedProjection(std::span<const size_t> offsets,
                           std::vector<slot_t>* projection,
                           std::vector<size_t>* proj_indices) {
  projection->clear();
  projection->reserve(offsets.size());
  for (size_t off : offsets) {
    projection->push_back(static_cast<slot_t>(off));
  }
  std::ranges::sort(*projection);
  const auto [first, last] = std::ranges::unique(*projection);
  projection->erase(first, last);
  proj_indices->clear();
  proj_indices->reserve(offsets.size());
  for (size_t off : offsets) {
    const auto it =
        std::ranges::lower_bound(*projection, static_cast<slot_t>(off));
    proj_indices->push_back(
        static_cast<size_t>(std::distance(projection->begin(), it)));
  }
}

StatusOr<ForeignKeyCounts> BuildForeignKeyCounts(
    Table& parent, Transaction& txn, std::span<const size_t> parent_offsets) {
  ForeignKeyCounts counts;
  const size_t budget = counts.budget_bytes_;
  bool use_sorter = ProcessMemoryBudget::Global().AlwaysSpillEnabled();

  std::vector<slot_t> projection;
  std::vector<size_t> proj_indices;
  BuildSortedProjection(parent_offsets, &projection, &proj_indices);
  auto it = parent.BeginFullScan(txn, projection);

  if (!use_sorter) {
    uint64_t scan_steps = 0;
    for (; it.IsValid(); ++it) {
      RETURN_IF_FAIL(CheckScanTimeoutStep(&scan_steps, txn));
      const Row& row = *it;
      if (row.values_.size() < projection.size()) {
        continue;
      }
      const Value kv = ForeignKeyTupleValue(row, proj_indices);
      if (kv.IsNull()) {
        continue;
      }
      std::string encoded = ForeignKeyString(kv);
      if (auto found = counts.counts_.find(encoded);
          found != counts.counts_.end()) {
        ++found->second;
        continue;
      }
      const size_t entry_bytes = EstimateKeyEntryBytes(encoded.size());
      if (counts.in_mem_bytes_ + entry_bytes > budget ||
          !counts.mem_charge_.TryAddWithReclaim(entry_bytes)) {
        use_sorter = true;
        break;
      }
      counts.counts_.emplace(std::move(encoded), 1);
      counts.in_mem_bytes_ += entry_bytes;
    }
    RETURN_IF_FAIL(it.GetStatus());
    if (!use_sorter) {
      return counts;
    }
  }

  std::unordered_map<std::string, int64_t> prefix;
  prefix.swap(counts.counts_);
  size_t remaining_rel = counts.in_mem_bytes_;
  counts.in_mem_bytes_ = 0;
  RETURN_IF_FAIL(counts.BuildSortedSegment(
      [&](const std::function<Status(std::string_view, int64_t)>& emit)
          -> Status {
        RETURN_IF_FAIL(
            DrainCountMap(prefix, remaining_rel, counts.mem_charge_, emit));
        uint64_t steps = 0;
        for (; it.IsValid(); ++it) {
          RETURN_IF_FAIL(CheckScanTimeoutStep(&steps, txn));
          if (const Row& row = *it; row.values_.size() >= projection.size()) {
            const Value kv = ForeignKeyTupleValue(row, proj_indices);
            if (!kv.IsNull()) {
              RETURN_IF_FAIL(emit(ForeignKeyString(kv), 1));
            }
          }
        }
        return it.GetStatus();
      }));
  return counts;
}

StatusOr<ForeignKeyCounts> BuildForeignKeyLookup(
    Table& parent, Transaction& txn, std::span<const size_t> parent_offsets,
    bool allow_index_lookup) {
  if (allow_index_lookup && parent_offsets.size() == 1 &&
      !ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    if (const Index* idx =
            FindParentLookupIndex(parent, txn, parent_offsets[0]);
        idx != nullptr) {
      ForeignKeyCounts lookup;
      lookup.parent_table_ = &parent;
      lookup.parent_txn_ = &txn;
      lookup.parent_index_ = idx;
      lookup.parent_offset_ = parent_offsets[0];
      lookup.index_backed_ = true;
      return lookup;
    }
  }
  return BuildForeignKeyCounts(parent, txn, parent_offsets);
}

StatusOr<bool> IsForeignKeyViolation(const ForeignKeyCounts& counts,
                                     const Value& key) {
  if (key.IsNull()) {
    return false;
  }
  ASSIGN_OR_RETURN(bool, found, counts.Contains(key));
  return !found;
}

// ---- SpillableRowPositionList ----

SpillableRowPositionList::SpillableRowPositionList()
    : budget_bytes_(std::max<size_t>(
          size_t{4} << 10, ForeignKeyCounts::EffectiveBudgetBytes() / 4)) {}

SpillableRowPositionList::~SpillableRowPositionList() {
  DropSpillWriter(writer_, store_);
}

SpillableRowPositionList::SpillableRowPositionList(
    SpillableRowPositionList&& other) noexcept = default;
SpillableRowPositionList& SpillableRowPositionList::operator=(
    SpillableRowPositionList&& other) noexcept = default;

Status SpillableRowPositionList::FlushBatchToSpill(const RowPosition* data,
                                                   size_t n) {
  if (n == 0) {
    return Status::kSuccess;
  }
  if (writer_ == nullptr) {
    store_ = std::make_shared<SpillStore>();
    writer_ =
        std::make_unique<SpillSegmentWriter>(store_.get(), size_t{16} << 10);
  }
  return writer_->Write(data, n * sizeof(RowPosition));
}

Status SpillableRowPositionList::TransitionToSpill() {
  if (spilled_) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(FlushBatchToSpill(in_memory_.data(), in_memory_.size()));
  decltype(in_memory_){}.swap(in_memory_);
  mem_charge_.ReleaseAll();
  spilled_ = true;
  return Status::kSuccess;
}

namespace {
bool CanKeepInMem(bool force_spill, size_t existing_count, size_t used_after,
                  size_t budget, ProcessMemoryCharge& charge, size_t add) {
  return (!force_spill || existing_count == 0) && used_after <= budget &&
         charge.TryAddWithReclaim(add);
}

Row MakeAntiRow(const RowPosition& pos, int64_t tag, std::string_view key) {
  return Row({Value(static_cast<int64_t>(pos.page_id)),
              Value(static_cast<int64_t>(pos.slot)), Value(tag),
              Value(std::string(key))});
}
}  // namespace

Status SpillableRowPositionList::PushBack(const RowPosition& pos) {
  const bool force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  constexpr size_t kAddBytes = sizeof(RowPosition);
  if (!spilled_) {
    if (CanKeepInMem(force_spill, count_, (in_memory_.size() + 1) * kAddBytes,
                     budget_bytes_, mem_charge_, kAddBytes)) {
      in_memory_.push_back(pos);
      ++count_;
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(TransitionToSpill());
  }
  const size_t cap = std::max<size_t>(
      1, std::min<size_t>(kRowPosFlushBatch, budget_bytes_ / kAddBytes));
  if (!mem_charge_.TryAddWithReclaim(kAddBytes) || in_memory_.size() >= cap ||
      force_spill) {
    const Status st = FlushBatchToSpill(in_memory_.data(), in_memory_.size());
    in_memory_.clear();
    mem_charge_.ReleaseAll();
    RETURN_IF_FAIL(st);
    if (!mem_charge_.TryAddWithReclaim(kAddBytes)) {
      RETURN_IF_FAIL(FlushBatchToSpill(&pos, 1));
      ++count_;
      return Status::kSuccess;
    }
  }
  in_memory_.push_back(pos);
  ++count_;
  return Status::kSuccess;
}

Status SpillableRowPositionList::ForEach(
    const std::function<Status(const RowPosition&)>& fn) const {
  if (spilled_ && writer_ != nullptr) {
    RETURN_IF_FAIL(const_cast<SpillSegmentWriter*>(writer_.get())->Flush());
    SpillSegmentReader reader(store_.get(), writer_->SegmentId(),
                              size_t{16} << 10);
    RETURN_IF_FAIL(reader.Open());
    std::vector<RowPosition> chunk(kRowPosFlushBatch);
    while (!reader.Eof()) {
      ASSIGN_OR_RETURN(
          size_t, nbytes,
          reader.ReadUpTo(chunk.data(), chunk.size() * sizeof(RowPosition)));
      if (nbytes == 0) {
        break;
      }
      if (nbytes % sizeof(RowPosition) != 0) {
        return StatusError(StatusCode::kCorrupt,
                           "truncated RowPosition spill record");
      }
      for (size_t i = 0; i < nbytes / sizeof(RowPosition); ++i) {
        RETURN_IF_FAIL(fn(chunk[i]));
      }
    }
  }
  for (const RowPosition& pos : in_memory_) {
    RETURN_IF_FAIL(fn(pos));
  }
  return Status::kSuccess;
}

// ---- SpillablePendingUpdateList ----

SpillablePendingUpdateList::SpillablePendingUpdateList()
    : budget_bytes_(std::max<size_t>(
          size_t{8} << 10, ForeignKeyCounts::EffectiveBudgetBytes() / 2)) {}

SpillablePendingUpdateList::~SpillablePendingUpdateList() {
  DropSpillWriter(writer_, store_);
}

SpillablePendingUpdateList::SpillablePendingUpdateList(
    SpillablePendingUpdateList&& other) noexcept = default;
SpillablePendingUpdateList& SpillablePendingUpdateList::operator=(
    SpillablePendingUpdateList&& other) noexcept = default;

Status SpillablePendingUpdateList::WriteEntryToSpill(const Row& row,
                                                     const RowPosition& pos) {
  if (writer_ == nullptr) {
    store_ = std::make_shared<SpillStore>();
    writer_ = std::make_unique<SpillSegmentWriter>(store_.get(),
                                                   kUpdateBlockTargetBytes);
  }
  scratch_.clear();
  RETURN_IF_FAIL(EncodeSpillRow(row, &scratch_));
  const auto row_bytes_len = static_cast<uint32_t>(scratch_.size());
  RETURN_IF_FAIL(writer_->WritePod(pos));
  RETURN_IF_FAIL(writer_->WritePod(row_bytes_len));
  return writer_->Write(scratch_.data(), scratch_.size());
}

Status SpillablePendingUpdateList::TransitionToSpill() {
  if (spilled_) {
    return Status::kSuccess;
  }
  for (const auto& [row, pos] : in_memory_) {
    RETURN_IF_FAIL(WriteEntryToSpill(row, pos));
  }
  std::vector<std::pair<Row, RowPosition>>().swap(in_memory_);
  in_mem_bytes_ = 0;
  mem_charge_.ReleaseAll();
  spilled_ = true;
  return Status::kSuccess;
}

Status SpillablePendingUpdateList::PushBack(Row row, RowPosition pos) {
  const bool force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  if (!spilled_) {
    const size_t add = EstimateRowMemoryBytes(row) + sizeof(RowPosition);
    if (CanKeepInMem(force_spill, count_, in_mem_bytes_ + add, budget_bytes_,
                     mem_charge_, add)) {
      in_memory_.emplace_back(std::move(row), pos);
      in_mem_bytes_ += add;
      ++count_;
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(TransitionToSpill());
  }
  RETURN_IF_FAIL(WriteEntryToSpill(row, pos));
  ++count_;
  return Status::kSuccess;
}

Status SpillablePendingUpdateList::ForEach(
    const std::function<Status(const Row&, const RowPosition&)>& fn) const {
  if (!spilled_) {
    for (const auto& [row, pos] : in_memory_) {
      RETURN_IF_FAIL(fn(row, pos));
    }
    return Status::kSuccess;
  }
  if (writer_ != nullptr) {
    RETURN_IF_FAIL(const_cast<SpillSegmentWriter*>(writer_.get())->Flush());
    SpillSegmentReader reader(store_.get(), writer_->SegmentId(),
                              kUpdateBlockTargetBytes);
    RETURN_IF_FAIL(reader.Open());
    std::string buf;
    for (size_t i = 0; i < count_; ++i) {
      RowPosition pos{};
      uint32_t row_len = 0;
      RETURN_IF_FAIL(reader.ReadPod(&pos));
      RETURN_IF_FAIL(reader.ReadPod(&row_len));
      buf.resize(row_len);
      if (row_len > 0) {
        RETURN_IF_FAIL(reader.ReadExact(buf.data(), row_len));
      }
      std::string_view sv(buf);
      ASSIGN_OR_RETURN(Row, row, DecodeSpillRow(&sv));
      RETURN_IF_FAIL(fn(row, pos));
    }
  }
  return Status::kSuccess;
}

// ---- Batch / ExternalSorter-backed parent-reference check ----

StatusOr<std::optional<std::string>> FindReferencedParentKey(
    Table& child, Transaction& txn, std::span<const size_t> child_offsets,
    const std::function<
        Status(const std::function<Status(const Value& parent_key)>& emit)>&
        for_each_candidate_key,
    const std::function<
        Status(const std::function<Status(const RowPosition& pos)>& emit)>&
        for_each_ignore_pos) {
  const size_t budget = ForeignKeyCounts::EffectiveBudgetBytes();
  const bool force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();

  std::unordered_map<std::string, std::string> in_mem_candidates;
  size_t cand_bytes = 0;
  std::unordered_set<uint64_t> ignore_packed;
  size_t ignore_bytes = 0;
  ProcessMemoryCharge mem_charge(MemoryPoolKind::kQuery, 0, false);

  auto collect_ignore = [&](bool& spilled_flag) -> Status {
    return for_each_ignore_pos([&](const RowPosition& pos) -> Status {
      if (spilled_flag) {
        return Status::kSuccess;
      }
      const uint64_t packed = PackRowPosition(pos);
      if (ignore_packed.contains(packed)) {
        return Status::kSuccess;
      }
      constexpr size_t kAdd = sizeof(uint64_t) * 2;
      if (ignore_bytes + kAdd > budget / 4 ||
          !mem_charge.TryAddWithReclaim(kAdd)) {
        spilled_flag = true;
        return Status::kSuccess;
      }
      ignore_packed.insert(packed);
      ignore_bytes += kAdd;
      return Status::kSuccess;
    });
  };

  bool spill_mode = force_spill;
  if (!spill_mode) {
    RETURN_IF_FAIL(for_each_candidate_key([&](const Value& val) -> Status {
      if (spill_mode || val.IsNull()) {
        return Status::kSuccess;
      }
      std::string enc = ForeignKeyString(val);
      if (in_mem_candidates.contains(enc)) {
        return Status::kSuccess;
      }
      const std::string disp = val.AsString();
      const size_t add = EstimateKeyEntryBytes(enc.size() + disp.size());
      if (cand_bytes + add > budget / 2 || !mem_charge.TryAddWithReclaim(add)) {
        spill_mode = true;
        return Status::kSuccess;
      }
      cand_bytes += add;
      in_mem_candidates.emplace(std::move(enc), disp);
      return Status::kSuccess;
    }));
    if (!spill_mode && in_mem_candidates.empty()) {
      return std::optional<std::string>(std::nullopt);
    }
    if (!spill_mode) {
      RETURN_IF_FAIL(collect_ignore(spill_mode));
    }
  }
  std::vector<slot_t> projection;
  std::vector<size_t> proj_indices;
  BuildSortedProjection(child_offsets, &projection, &proj_indices);
  auto scan_child = [&](bool filter_ignore, auto&& on_row) -> Status {
    auto it = child.BeginFullScan(txn, projection);
    uint64_t steps = 0;
    for (; it.IsValid(); ++it) {
      RETURN_IF_FAIL(CheckScanTimeoutStep(&steps, txn));
      const RowPosition rp = it.Position();
      if (filter_ignore && !ignore_packed.empty() &&
          ignore_packed.contains(PackRowPosition(rp))) {
        continue;
      }
      if (const Row& row = *it; row.values_.size() >= projection.size()) {
        const Value kv = ForeignKeyTupleValue(row, proj_indices);
        if (!kv.IsNull()) {
          RETURN_IF_FAIL(on_row(kv, rp));
        }
      }
    }
    return it.GetStatus();
  };
  if (!spill_mode) {
    std::optional<std::string> hit;
    RETURN_IF_FAIL(scan_child(true, [&](const Value& val, const RowPosition&) {
      if (!hit.has_value()) {
        if (const auto f = in_mem_candidates.find(ForeignKeyString(val));
            f != in_mem_candidates.end()) {
          hit = f->second;
        }
      }
      return Status::kSuccess;
    }));
    return hit;
  }
  in_mem_candidates.clear();
  ignore_packed.clear();
  ignore_bytes = 0;
  mem_charge.ReleaseAll();
  SpillStore store;
  const size_t per_sorter_budget =
      std::max<size_t>(size_t{16} << 10, budget / 2);
  ExternalSorter candidate_sorter(
      MakeFkSorterOpts(&store, per_sorter_budget, force_spill));
  RETURN_IF_FAIL(for_each_candidate_key([&](const Value& val) -> Status {
    return val.IsNull()
               ? Status::kSuccess
               : candidate_sorter.AddRow(Row({Value(ForeignKeyString(val))}));
  }));
  RETURN_IF_FAIL(candidate_sorter.Finish());
  if (candidate_sorter.TotalRows() == 0) {
    return std::optional<std::string>(std::nullopt);
  }

  bool ignore_spilled = false;
  if (!force_spill) {
    RETURN_IF_FAIL(collect_ignore(ignore_spilled));
  } else {
    RETURN_IF_FAIL(for_each_ignore_pos([&](const RowPosition&) -> Status {
      ignore_spilled = true;
      return Status::kSuccess;
    }));
  }
  ExternalSorter child_key_sorter(
      MakeFkSorterOpts(&store, per_sorter_budget, force_spill));
  if (!ignore_spilled) {
    RETURN_IF_FAIL(scan_child(true, [&](const Value& val, const RowPosition&) {
      return child_key_sorter.AddRow(Row({Value(ForeignKeyString(val))}));
    }));
    ignore_packed.clear();
    mem_charge.ReleaseAll();
  } else {
    ignore_packed.clear();
    mem_charge.ReleaseAll();
    ExternalSorter anti_sorter(
        MakeFkSorterOpts(&store, per_sorter_budget, force_spill, 3));
    RETURN_IF_FAIL(for_each_ignore_pos([&](const RowPosition& pos) {
      return anti_sorter.AddRow(MakeAntiRow(pos, 1, ""));
    }));
    RETURN_IF_FAIL(
        scan_child(false, [&](const Value& val, const RowPosition& rp) {
          return anti_sorter.AddRow(MakeAntiRow(rp, 2, ForeignKeyString(val)));
        }));
    RETURN_IF_FAIL(anti_sorter.Finish());
    uint64_t ignored_pos = kRowPosNullPackSentinel;
    Row anti_row;
    while (true) {
      ASSIGN_OR_RETURN(bool, has_anti, anti_sorter.NextRow(&anti_row));
      if (!has_anti) {
        break;
      }
      const uint64_t packed = PackRowPosition(
          RowPosition{static_cast<page_id_t>(anti_row[0].value.int_value),
                      static_cast<slot_t>(anti_row[1].value.int_value)});
      if (anti_row[2].value.int_value == 1) {
        ignored_pos = packed;
      } else if (packed != ignored_pos) {
        RETURN_IF_FAIL(child_key_sorter.AddRow(Row({anti_row[3]})));
      }
    }
  }
  RETURN_IF_FAIL(child_key_sorter.Finish());
  auto next_sorter_row = [](ExternalSorter& s, Row* r, bool* has) -> Status {
    ASSIGN_OR_RETURN(bool, v, s.NextRow(r));
    *has = v;
    return Status::kSuccess;
  };
  Row cand_row, child_row;
  bool has_cand = false, has_child = false;
  RETURN_IF_FAIL(next_sorter_row(candidate_sorter, &cand_row, &has_cand));
  RETURN_IF_FAIL(next_sorter_row(child_key_sorter, &child_row, &has_child));
  while (has_cand && has_child) {
    const std::string_view ck = cand_row[0].AsStringView();
    const std::string_view dk = child_row[0].AsStringView();
    if (ck == dk) {
      const size_t strip =
          (!ck.empty() &&
           static_cast<ValueType>(static_cast<unsigned char>(ck[0])) ==
               ValueType::kVarChar &&
           ck.size() >= 2)
              ? 2
              : 1;
      return std::optional<std::string>(
          ck.size() >= strip ? std::string(ck.substr(strip)) : std::string());
    }
    RETURN_IF_FAIL(
        ck < dk ? next_sorter_row(candidate_sorter, &cand_row, &has_cand)
                : next_sorter_row(child_key_sorter, &child_row, &has_child));
  }
  return std::optional<std::string>(std::nullopt);
}

Status CancelVacatedKeysByTableScan(
    Table& target, Transaction& txn, std::span<const size_t> parent_offsets,
    std::unordered_map<std::string, int64_t>* vacated_counts) {
  if (vacated_counts->empty()) {
    return Status::kSuccess;
  }
  std::vector<slot_t> projection;
  std::vector<size_t> proj_indices;
  BuildSortedProjection(parent_offsets, &projection, &proj_indices);
  auto current = target.BeginFullScan(txn, projection);
  size_t steps = 0;
  for (; current.IsValid(); ++current) {
    RETURN_IF_FAIL(CheckScanTimeoutStep(&steps, txn));
    const Row& parent = *current;
    if (parent.values_.size() < projection.size()) {
      continue;
    }
    const Value kv = ForeignKeyTupleValue(parent, proj_indices);
    if (kv.IsNull()) {
      continue;
    }
    auto found = vacated_counts->find(ForeignKeyString(kv));
    if (found == vacated_counts->end()) {
      continue;
    }
    if (found->second > 0) {
      --found->second;
      continue;
    }
    vacated_counts->erase(found);
    if (vacated_counts->empty()) {
      break;
    }
  }
  return current.GetStatus();
}

}  // namespace tinylamb
