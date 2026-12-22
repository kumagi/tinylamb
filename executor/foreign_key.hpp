/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_FOREIGN_KEY_HPP
#define TINYLAMB_FOREIGN_KEY_HPP

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/status_or.hpp"
#include "page/row_position.hpp"
#include "type/row.hpp"

namespace tinylamb {
class Index;
class SpillStore;
class SpillSegmentWriter;
class Table;
class Transaction;
class Value;

// One enforced FOREIGN KEY edge, resolved to table handles by the query
// layer (which owns catalog access).  Plain data so DML executors stay free
// of statement-layer types.
struct ForeignKeyCheck {
  size_t child_offset{0};   // Offset of the FK column in the target row.
  Table* parent{nullptr};   // Resolved parent table (owned by the txn ctx).
  size_t parent_offset{0};  // Offset of the referenced column in parent rows.
  // Non-empty for composite FKs (overrides child_offset / parent_offset).
  std::vector<size_t> child_offsets;
  std::vector<size_t> parent_offsets;
};

// Reverse edge for NO ACTION checks on the referenced side: deleting (or
// rekeying) a parent row is rejected while a child row references its key.
struct ReferencedByCheck {
  Table* child{nullptr};    // Resolved child table (owned by the txn ctx).
  size_t child_offset{0};   // Offset of the FK column in child rows.
  size_t parent_offset{0};  // Offset of the referenced key in target rows.
  // Non-empty for composite FKs (overrides child_offset / parent_offset).
  std::vector<size_t> child_offsets;
  std::vector<size_t> parent_offsets;
};

// Bounded-memory multiset of non-null parent keys encoded as a type tag plus
// Value::AsString.  Keeps small parent tables in a ProcessMemoryCharge-tracked
// hash table and spills large tables through ExternalSorter + a sparse-indexed
// SpillStore segment (`ooca-v2.md` §5.3).
class ForeignKeyCounts {
 public:
  ForeignKeyCounts();
  ~ForeignKeyCounts();
  ForeignKeyCounts(const ForeignKeyCounts&) = delete;
  ForeignKeyCounts& operator=(const ForeignKeyCounts&) = delete;
  ForeignKeyCounts(ForeignKeyCounts&& other) noexcept;
  ForeignKeyCounts& operator=(ForeignKeyCounts&& other) noexcept;

  static void SetBudgetBytesForTest(size_t bytes) noexcept;
  [[nodiscard]] static size_t EffectiveBudgetBytes() noexcept;

  [[nodiscard]] Status IncrementKey(const Value& key);
  [[nodiscard]] Status DecrementKey(const Value& key);
  [[nodiscard]] StatusOr<bool> Contains(const Value& key) const;
  [[nodiscard]] bool Spilled() const noexcept { return spilled_; }
  [[nodiscard]] bool IndexBacked() const noexcept { return index_backed_; }
  [[nodiscard]] bool IsThreadSafeReadOnly() const noexcept {
    return !spilled_ && !index_backed_;
  }
  [[nodiscard]] size_t IndexProbeCountForTest() const noexcept {
    return index_probe_count_;
  }
  [[nodiscard]] size_t InMemoryEntries() const noexcept {
    return counts_.size() + delta_counts_.size() + index_probe_cache_.size();
  }
  void ClearSpillBlockCachesForTest() const noexcept {
    ClearSpillBlockCaches();
  }

 private:
  friend StatusOr<ForeignKeyCounts> BuildForeignKeyCounts(
      Table& parent, Transaction& txn, std::span<const size_t> parent_offsets);
  friend StatusOr<ForeignKeyCounts> BuildForeignKeyLookup(
      Table& parent, Transaction& txn, std::span<const size_t> parent_offsets,
      bool allow_index_lookup);
  struct LeafMeta {
    std::string first_key;
    uint64_t offset{0};
    uint32_t length{0};
  };
  struct DecodedDirBlock {
    uint64_t offset{std::numeric_limits<uint64_t>::max()};
    uint32_t length{0};
    std::vector<LeafMeta> entries;
    void Clear() noexcept {
      offset = std::numeric_limits<uint64_t>::max();
      length = 0;
      entries.clear();
    }
  };
  struct LeafEntry {
    std::string_view key;
    int64_t count{0};
  };
  struct DecodedLeafBlock {
    uint64_t offset{std::numeric_limits<uint64_t>::max()};
    uint32_t length{0};
    uint64_t stamp{0};
    std::string raw_buf;
    std::vector<LeafEntry> entries;
    void Clear() noexcept {
      offset = std::numeric_limits<uint64_t>::max();
      length = 0;
      stamp = 0;
      entries.clear();
      raw_buf.clear();
    }
  };
  static constexpr size_t kLeafBlockCacheSlots = 4;

  [[nodiscard]] Status MaterializeFromParent() const;
  [[nodiscard]] Status SpillInMemoryToSortedSegment();
  [[nodiscard]] Status RebuildWithDeltas();
  [[nodiscard]] Status ApplySpilledDelta(std::string encoded, int64_t delta);
  [[nodiscard]] Status BuildSortedSegment(
      const std::function<Status(
          const std::function<Status(std::string_view, int64_t)>&)>& producer);
  [[nodiscard]] StatusOr<int64_t> LookupSpilledCount(
      std::string_view key) const;
  void ClearSpillBlockCaches() const noexcept;
  void ReleaseSpillSegment() noexcept;
  void MoveFrom(ForeignKeyCounts&& other) noexcept;

  size_t budget_bytes_{0};
  mutable bool spilled_{false};
  mutable std::unordered_map<std::string, int64_t> counts_;
  mutable size_t in_mem_bytes_{0};
  std::unordered_map<std::string, int64_t> delta_counts_;
  size_t delta_bytes_{0};
  mutable ProcessMemoryCharge mem_charge_{MemoryPoolKind::kQuery, 0, false};
  mutable std::shared_ptr<SpillStore> store_;
  mutable uint64_t segment_id_{0};
  mutable bool two_level_{false};
  mutable std::vector<LeafMeta> top_metas_;
  // Reusable decoded spill-block caches (cleared on move / segment release so
  // string_views in LeafEntry::key never dangle).
  mutable DecodedDirBlock cached_dir_;
  mutable std::string dir_read_buf_;
  mutable std::array<DecodedLeafBlock, kLeafBlockCacheSlots> cached_leaves_;
  mutable uint64_t leaf_cache_clock_{0};
  // Optional lazy parent-index lookup backing (avoids full parent table scan
  // for small-batch / point DML when parent has a clean single-column index).
  Table* parent_table_{nullptr};
  Transaction* parent_txn_{nullptr};
  const Index* parent_index_{nullptr};
  size_t parent_offset_{0};
  mutable bool index_backed_{false};
  mutable std::unordered_map<std::string, bool> index_probe_cache_;
  mutable size_t index_cache_bytes_{0};
  mutable size_t index_probe_count_{0};
};

// Bounded-memory buffer for DML RowPositions (DELETE / MERGE / FK ignore sets):
// stays in a plain std::vector when below budget and streams batches to
// SpillStore once exceeding the query FK budget or under AlwaysSpillEnabled().
class SpillableRowPositionList {
 public:
  SpillableRowPositionList();
  ~SpillableRowPositionList();
  SpillableRowPositionList(const SpillableRowPositionList&) = delete;
  SpillableRowPositionList& operator=(const SpillableRowPositionList&) = delete;
  SpillableRowPositionList(SpillableRowPositionList&&) noexcept;
  SpillableRowPositionList& operator=(SpillableRowPositionList&&) noexcept;

  [[nodiscard]] Status PushBack(const RowPosition& pos);
  [[nodiscard]] bool Empty() const noexcept { return count_ == 0; }
  [[nodiscard]] size_t Size() const noexcept { return count_; }
  [[nodiscard]] bool Spilled() const noexcept { return spilled_; }
  [[nodiscard]] Status ForEach(
      const std::function<Status(const RowPosition&)>& fn) const;
  [[nodiscard]] const std::vector<RowPosition>& InMemory() const noexcept {
    return in_memory_;
  }

 private:
  [[nodiscard]] Status TransitionToSpill();
  [[nodiscard]] Status FlushBatchToSpill(const RowPosition* data, size_t n);

  size_t budget_bytes_{0};
  size_t count_{0};
  bool spilled_{false};
  std::vector<RowPosition> in_memory_;
  ProcessMemoryCharge mem_charge_{MemoryPoolKind::kQuery, 0, false};
  std::shared_ptr<SpillStore> store_;
  std::unique_ptr<SpillSegmentWriter> writer_;
};

// Bounded-memory buffer for DML pending updates `(Row new_row, RowPosition
// pos)`.
class SpillablePendingUpdateList {
 public:
  SpillablePendingUpdateList();
  ~SpillablePendingUpdateList();
  SpillablePendingUpdateList(const SpillablePendingUpdateList&) = delete;
  SpillablePendingUpdateList& operator=(const SpillablePendingUpdateList&) =
      delete;
  SpillablePendingUpdateList(SpillablePendingUpdateList&&) noexcept;
  SpillablePendingUpdateList& operator=(SpillablePendingUpdateList&&) noexcept;

  [[nodiscard]] Status PushBack(Row row, RowPosition pos);
  [[nodiscard]] bool Empty() const noexcept { return count_ == 0; }
  [[nodiscard]] size_t Size() const noexcept { return count_; }
  [[nodiscard]] bool Spilled() const noexcept { return spilled_; }
  [[nodiscard]] Status ForEach(
      const std::function<Status(const Row&, const RowPosition&)>& fn) const;

 private:
  [[nodiscard]] Status TransitionToSpill();
  [[nodiscard]] Status WriteEntryToSpill(const Row& row,
                                         const RowPosition& pos);

  size_t budget_bytes_{0};
  size_t in_mem_bytes_{0};
  size_t count_{0};
  bool spilled_{false};
  std::vector<std::pair<Row, RowPosition>> in_memory_;
  ProcessMemoryCharge mem_charge_{MemoryPoolKind::kQuery, 0, false};
  std::shared_ptr<SpillStore> store_;
  std::unique_ptr<SpillSegmentWriter> writer_;
  std::string scratch_;
};

// Encodes a non-null key value for ForeignKeyCounts.  NULL keys never match
// under SQL semantics and must not be encoded.
std::string ForeignKeyString(const Value& value);

inline std::vector<size_t> EffectiveFkOffsets(
    size_t single, const std::vector<size_t>& multi) {
  return multi.empty() ? std::vector<size_t>{single} : multi;
}

inline bool FkOffsetsInRange(std::span<const size_t> offsets,
                             size_t width) noexcept {
  for (const size_t off : offsets) {
    if (off >= width) {
      return false;
    }
  }
  return !offsets.empty();
}

// Encodes a 1- or multi-column FK key under MATCH SIMPLE: returns NULL (empty
// Value) if any component is NULL; for single-column returns the component
// value verbatim; for composite returns an injective length-prefixed kBytes.
Value EncodeForeignKeyTuple(std::span<const Value> values);

template <typename RowLike>
Value ForeignKeyTupleValue(const RowLike& row,
                           std::span<const size_t> offsets) {
  if (offsets.size() == 1) {
    return row[offsets[0]];
  }
  std::vector<Value> parts;
  parts.reserve(offsets.size());
  for (const size_t off : offsets) {
    parts.push_back(row[off]);
  }
  return EncodeForeignKeyTuple(parts);
}

// True when `parent_offsets` is guaranteed unique on `target` (either a unique
// single-column constraint or a unique index matching the exact column set).
bool ParentKeyIsUnique(const Table& target,
                       std::span<const size_t> parent_offsets);

// Seeds the parent-key multiset from a statement-snapshot scan of the
// parent table (projection-only read of the referenced columns).
StatusOr<ForeignKeyCounts> BuildForeignKeyCounts(
    Table& parent, Transaction& txn, std::span<const size_t> parent_offsets);
inline StatusOr<ForeignKeyCounts> BuildForeignKeyCounts(Table& parent,
                                                        Transaction& txn,
                                                        size_t parent_offset) {
  return BuildForeignKeyCounts(parent, txn,
                               std::span<const size_t>(&parent_offset, 1));
}

// Creates a parent-key lookup structure for child-side FK checks. When
// `allow_index_lookup` is true and the parent table exposes a clean single-
// column index on `parent_offsets[0]`, probes execute via O(log N) index point
// lookups with a bounded memo cache instead of scanning the full parent table.
StatusOr<ForeignKeyCounts> BuildForeignKeyLookup(
    Table& parent, Transaction& txn, std::span<const size_t> parent_offsets,
    bool allow_index_lookup = true);
inline StatusOr<ForeignKeyCounts> BuildForeignKeyLookup(
    Table& parent, Transaction& txn, size_t parent_offset,
    bool allow_index_lookup = true) {
  return BuildForeignKeyLookup(parent, txn,
                               std::span<const size_t>(&parent_offset, 1),
                               allow_index_lookup);
}

// True when a non-null child key has no match in the parent multiset.
StatusOr<bool> IsForeignKeyViolation(const ForeignKeyCounts& counts,
                                     const Value& key);

// Single-pass / ExternalSorter-backed batch check eliminating O(|pending| *
// |child|) nested scans: streams candidate parent keys and child-ignored
// RowPositions, returning the ForeignKeyString/display value of the first
// referenced parent key or std::nullopt if none are referenced.
StatusOr<std::optional<std::string>> FindReferencedParentKey(
    Table& child, Transaction& txn, std::span<const size_t> child_offsets,
    const std::function<
        Status(const std::function<Status(const Value& parent_key)>& emit)>&
        for_each_candidate_key,
    const std::function<
        Status(const std::function<Status(const RowPosition& pos)>& emit)>&
        for_each_ignore_pos);
inline StatusOr<std::optional<std::string>> FindReferencedParentKey(
    Table& child, Transaction& txn, size_t child_offset,
    const std::function<
        Status(const std::function<Status(const Value& parent_key)>& emit)>&
        for_each_candidate_key,
    const std::function<
        Status(const std::function<Status(const RowPosition& pos)>& emit)>&
        for_each_ignore_pos) {
  return FindReferencedParentKey(child, txn,
                                 std::span<const size_t>(&child_offset, 1),
                                 for_each_candidate_key, for_each_ignore_pos);
}

// Removes keys from `vacated_counts` that still exist in surviving rows of
// `target` beyond the count being vacated (for non-unique referenced columns).
Status CancelVacatedKeysByTableScan(
    Table& target, Transaction& txn, std::span<const size_t> parent_offsets,
    std::unordered_map<std::string, int64_t>* vacated_counts);
inline Status CancelVacatedKeysByTableScan(
    Table& target, Transaction& txn, size_t parent_offset,
    std::unordered_map<std::string, int64_t>* vacated_counts) {
  return CancelVacatedKeysByTableScan(
      target, txn, std::span<const size_t>(&parent_offset, 1), vacated_counts);
}

}  // namespace tinylamb

#endif
