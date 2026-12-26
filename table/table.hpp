/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TABLE_HPP
#define TINYLAMB_TABLE_HPP

#include <array>
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/incarnation.hpp"
#include "common/status_or.hpp"
#include "full_scan_iterator.hpp"
#include "index/hnsw_index.hpp"
#include "index/index.hpp"
#include "iterator.hpp"
#include "page/row_position.hpp"
#include "table/scan_options.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

namespace tinylamb {

class Transaction;
class PageRef;
class Decoder;
class Encoder;
struct Row;
struct RowPosition;
struct LSTableStore;
struct LSTableColumnCacheEntry;
struct LSTableBlockLayout;
class TlcsFile;

// Heap-order ordinal of every page linked into a table's row-page chain
// (live links, so another transaction's uncommitted tail page may be listed),
// valid while PageManager::RowChainEpoch still reads `epoch`.
struct TableChainOrdinals {
  uint64_t epoch{0};
  page_id_t first_pid{0};
  std::unordered_map<page_id_t, size_t> ordinal;
};

struct TablePageDirectory {
  uint64_t layout_generation{0};
  page_id_t first_pid{0};
  std::vector<page_id_t> page_ids;
};

inline constexpr uint64_t kForeignKeyDefMagicV1 = 0x544C464B44454631ULL;
inline constexpr size_t kMaxForeignKeysPerTable = 64;
inline constexpr uint64_t kCheckConstraintDefMagicV1 = 0x544C43484B444631ULL;
inline constexpr size_t kMaxCheckConstraintsPerTable = 64;
inline constexpr size_t kMaxCheckConstraintBlobBytes = 65536;

struct TableForeignKey {
  std::string name;
  std::vector<std::string> child_columns;
  std::string parent_table;
  std::vector<std::string> parent_columns;
  bool enforced{true};

  bool operator==(const TableForeignKey&) const = default;
};

struct TableCheckConstraint {
  std::string name;
  std::string expr_sql;
  std::string expr_blob;

  bool operator==(const TableCheckConstraint&) const = default;
};

struct VectorIndexEntry {
  IndexSchema sc;
  uint16_t dim{0};
  HnswParams params{};
  uint64_t generation{0};
  std::shared_ptr<HnswIndex> graph;

  bool operator==(const VectorIndexEntry& rhs) const {
    return sc == rhs.sc && dim == rhs.dim && params == rhs.params &&
           generation == rhs.generation;
  }
  friend Encoder& operator<<(Encoder& e, const VectorIndexEntry& v);
  friend Decoder& operator>>(Decoder& d, VectorIndexEntry& v);
  friend std::ostream& operator<<(std::ostream& o, const VectorIndexEntry& v);
};

class Table {
 public:
  using ScanMorsel = std::vector<page_id_t>;
  // Compatibility alias for IndexValueType in index/index_schema.hpp.
  using IndexValueType = tinylamb::IndexValueType;

  Table() : incarnation_state_(std::make_shared<TableIncarnation>()) {}
  Table(Schema sc, page_id_t pid, uint64_t incarnation = 0)
      : schema_(std::move(sc)),
        first_pid_(pid),
        last_pid_(pid),
        incarnation_(incarnation),
        incarnation_state_(std::make_shared<TableIncarnation>()) {}
  Table(const Table&) = default;
  Table(Table&&) = default;
  Table& operator=(const Table&) = default;
  Table& operator=(Table&&) = default;
  ~Table() = default;

  Status CreateIndex(Transaction& txn, const IndexSchema& idx);
  Status CreateSearchIndex(Transaction& txn, const IndexSchema& idx);
  Status CreateVectorIndex(Transaction& txn, const IndexSchema& idx,
                           const HnswParams& params = {});
  [[nodiscard]] StatusOr<std::vector<std::pair<Row, double>>> VectorSearch(
      Transaction& txn, std::string_view index_name,
      std::string_view query_payload, size_t k, size_t ef_search = 0,
      const std::function<bool(const Row&)>& predicate = nullptr,
      HnswSearchStats* stats = nullptr) const;
  // Persistence helpers for `.hnsw.<first_pid>.<hex_name>` sidecar files
  // keyed to WAL LSN & table incarnation layout generation.
  static void RegisterPersistedHnswAnchor(
      const std::shared_ptr<TableIncarnation>& inc, std::string db_prefix,
      uint64_t expected_wal_lsn, uint64_t initial_gen);
  static void ClearPersistedHnswAnchor(const TableIncarnation* inc);
  static std::string HnswSidecarPath(std::string_view db_prefix,
                                     page_id_t first_pid,
                                     std::string_view index_name);
  static Status WriteHnswSidecar(const std::string& path,
                                 const HnswIndex& graph, uint16_t dim,
                                 const HnswParams& params, uint64_t wal_lsn);
  static StatusOr<std::shared_ptr<HnswIndex>> TryReadHnswSidecar(
      const std::string& path, uint16_t expected_dim,
      const HnswParams& expected_params, uint64_t expected_wal_lsn);
  static void RemoveTableHnswSidecars(std::string_view db_prefix,
                                      page_id_t first_pid);
  [[nodiscard]] StatusOr<bool> TrySplitVectorRangeScan(
      Transaction& txn, slot_t col_idx, std::span<const float> query,
      double threshold, bool strict_less, std::vector<Row>* matched_rows,
      SplitVectorScanStats* stats = nullptr) const;
  static SplitVectorScanStats LastSplitVectorScanStats();
  static void ResetLastSplitVectorScanStats();
  // Switch for IDX-02 SQL composite non-unique / UNIQUE-NULL index writes
  // (`memcomparable_key || 0xFE || BE64(page_id) || BE16(slot)`). Defaults to
  // true; tests may disable it to exercise legacy list-blob compatibility.
  static bool CompositeNonUniqueIndexWritesEnabled();
  static void SetCompositeNonUniqueIndexWritesForTest(bool enabled);

  StatusOr<RowPosition> Insert(Transaction& txn, const Row& row);

  StatusOr<RowPosition> Update(Transaction& txn, const RowPosition& pos,
                               const Row& row);

  // Variant accepting a pre-read before-image (`original_row` empty => read).
  StatusOr<RowPosition> Update(Transaction& txn, const RowPosition& pos,
                               const Row& row, Row original_row);

  Status Delete(Transaction& txn, RowPosition pos);

  // When `resolve_head` is false, reads strictly at `txn`'s MVCC snapshot
  // (required for SELECT/scan readers even when `txn` holds scan-only write
  // intents); DML readers pass `true` to observe committed head.
  StatusOr<Row> Read(Transaction& txn, RowPosition pos,
                     bool resolve_head) const;

  // Probes unique index `idx` at latest committed head, waiting if needed on
  // foreign write intents.
  [[nodiscard]] StatusOr<std::optional<RowPosition>> FindLatestUniqueConflict(
      Transaction& txn, const Index& idx, const Row& probe_row) const;

  [[nodiscard]] StatusOr<TableLease> AcquireLease(txn_id_t owner) const {
    if (incarnation_state_ == nullptr || !incarnation_state_->Acquire(owner)) {
      return Status::kConflicts;
    }
    return TableLease(incarnation_state_, owner);
  }

  Iterator BeginFullScan(Transaction& txn,
                         const TableScanOptions& options = {}) const;
  Iterator BeginFullScan(
      Transaction& txn,
      const std::vector<IntegerPeekCompare>* peek_compares) const {
    return BeginFullScan(txn, {.peek_compares = peek_compares});
  }
  Iterator BeginFullScan(
      Transaction& txn, const std::vector<slot_t>& projection,
      const std::vector<IntegerPeekCompare>* peek_compares = nullptr) const {
    return BeginFullScan(
        txn, {.projection = projection, .peek_compares = peek_compares});
  }
  Iterator BeginFullScan(
      Transaction& txn, const std::vector<slot_t>& projection,
      const std::unordered_set<int64_t>* key_filter, slot_t key_column,
      const std::vector<IntegerPeekCompare>* peek_compares = nullptr) const {
    return BeginFullScan(txn, {.projection = projection,
                               .key_filter = key_filter,
                               .key_column = key_column,
                               .peek_compares = peek_compares});
  }
  Iterator BeginFullScan(
      Transaction& txn, const std::unordered_set<int64_t>* key_filter,
      slot_t key_column,
      const std::vector<IntegerPeekCompare>* peek_compares = nullptr) const {
    return BeginFullScan(txn, {.key_filter = key_filter,
                               .key_column = key_column,
                               .peek_compares = peek_compares});
  }
  Iterator BeginMorselScan(
      Transaction& txn, const ScanMorsel& pages,
      std::optional<std::vector<slot_t>> projection = std::nullopt,
      const std::unordered_set<int64_t>* key_filter = nullptr,
      std::optional<slot_t> key_column = std::nullopt,
      const std::vector<IntegerPeekCompare>* peek_compares = nullptr,
      const RuntimeFilterGroup* runtime_filter = nullptr,
      ValueType runtime_filter_type = ValueType::kNull,
      QueryMemoryGrant* grant = nullptr) const;
  // Empty + txn.MarkFailed() on failure when `status_out == nullptr`;
  // when `status_out != nullptr`, records the cause in `*status_out` without
  // poisoning a live transaction on a read-only scan failure.
  // The chain's page ordinals, cached on the table incarnation and rebuilt
  // by one chain walk after any row-page chain anywhere changed. Unlike
  // BuildScanMorsels this ignores snapshot visibility: callers check a page
  // with PageManager::CheckTableTailPage before trusting it.
  [[nodiscard]] StatusOr<std::shared_ptr<const TableChainOrdinals>>
  ChainOrdinals(Transaction& txn) const;
  [[nodiscard]] std::vector<ScanMorsel> BuildScanMorsels(
      Transaction& txn, size_t pages_per_morsel = 8,
      Status* status_out = nullptr) const;
  Iterator BeginIndexScan(Transaction& txn, const Index& index,
                          const Value& begin = Value(),
                          const Value& end = Value(),
                          bool ascending = true) const;
  Iterator BeginIndexScan(Transaction& txn, const Index& index,
                          const std::vector<Value>& begin_key,
                          const std::vector<Value>& end_key,
                          bool ascending = true) const;

  [[nodiscard]] std::unordered_map<slot_t, size_t> AvailableKeyIndex() const;

  [[nodiscard]] const Schema& GetSchema() const { return schema_; }
  // Set*/Reject* mutate explicit handle config; Refill*/Note* populate caches.
  [[nodiscard]] std::shared_ptr<const LSTableStore> GetLSTableStore() const;
  void SetLSTableStore(std::shared_ptr<const LSTableStore> store);
  void RefillLSTableStore(std::shared_ptr<const LSTableStore> store) const;
  [[nodiscard]] std::shared_ptr<const LSTableStore> GetProjectedLSTableStore()
      const;
  void SetProjectedLSTableStore(std::shared_ptr<const LSTableStore> store);
  void RefillProjectedLSTableStore(
      std::shared_ptr<const LSTableStore> store) const;
  [[nodiscard]] std::shared_ptr<const LSTableColumnCacheEntry>
  GetCachedLSTableColumn(slot_t col, uint64_t generation) const;
  void RefillCachedLSTableColumn(
      slot_t col, uint64_t generation, size_t bytes,
      std::shared_ptr<const LSTableColumnCacheEntry> entry,
      std::shared_ptr<const std::atomic<size_t>> dynamic_bytes = nullptr) const;
  [[nodiscard]] std::shared_ptr<const LSTableStore> GetCachedLSTableView(
      uint64_t generation, const std::vector<uint32_t>& projection) const;
  void RefillCachedLSTableView(uint64_t generation,
                               std::vector<uint32_t> projection,
                               std::shared_ptr<const LSTableStore> store) const;
  [[nodiscard]] std::shared_ptr<const LSTableBlockLayout> GetLSTableBlockLayout(
      uint64_t generation) const;
  void RefillLSTableBlockLayout(
      uint64_t generation,
      std::shared_ptr<const LSTableBlockLayout> layout) const;
  [[nodiscard]] bool LSTableColumnRejected(slot_t col,
                                           uint64_t generation) const;
  void NoteLSTableColumnRejected(slot_t col, uint64_t generation) const;
  [[nodiscard]] size_t EvictIdleColumnarHeadroom(size_t target_bytes) const;
  [[nodiscard]] size_t CachedColumnCountForTest() const;
  [[nodiscard]] std::shared_ptr<const TlcsFile> GetBackingTlcsStore() const;
  void SetBackingTLCSStore(std::shared_ptr<const TlcsFile> store);
  void RefillBackingTLCSStore(std::shared_ptr<const TlcsFile> store) const;
  [[nodiscard]] std::shared_ptr<const TablePageDirectory>
  GetCleanPageDirectory() const;
  void SetCleanPageDirectory(std::shared_ptr<const TablePageDirectory> dir);
  void RefillCleanPageDirectory(
      std::shared_ptr<const TablePageDirectory> dir) const;
  [[nodiscard]] uint64_t BackingColumnarRowCount() const;
  Status EnsurePageHydratedIfStub(Transaction& txn, page_id_t pid) const;
  [[nodiscard]] bool LSTableCapacityRejected(uint64_t generation) const {
    return generation != 0 && incarnation_state_ != nullptr &&
           incarnation_state_->LSTableCapacityRejectedGeneration() ==
               generation;
  }
  void
  RejectLSTableCapacity(  // NOLINT(readability-make-member-function-const):
                          // explicit mutation API
      uint64_t generation) {
    NoteLSTableCapacityRejected(generation);
  }
  void NoteLSTableCapacityRejected(uint64_t generation) const {
    if (incarnation_state_ != nullptr) {
      incarnation_state_->RejectLSTableCapacity(generation);
    }
  }
  std::shared_ptr<const LSTableStore> RebuildLSTableStore(
      Transaction& txn) const;
  [[nodiscard]] size_t IndexCount() const { return indexes_.size(); }
  [[nodiscard]] size_t SearchIndexCount() const {
    return search_indexes_.size();
  }
  [[nodiscard]] const Index& GetSearchIndex(size_t offset) const {
    return search_indexes_.at(offset);
  }
  [[nodiscard]] size_t VectorIndexCount() const {
    return vector_indexes_.size();
  }
  [[nodiscard]] const VectorIndexEntry& GetVectorIndex(size_t offset) const {
    return vector_indexes_.at(offset);
  }
  [[nodiscard]] const VectorIndexEntry* FindVectorIndex(
      std::string_view name) const;
  [[nodiscard]] const VectorIndexEntry* FindVectorIndexForColumn(
      slot_t col) const;
  // Diagnostics: the row-page chain head/tail (for corruption reports).
  [[nodiscard]] page_id_t FirstPageId() const { return first_pid_; }
  [[nodiscard]] page_id_t LastPageId() const { return last_pid_; }
  [[nodiscard]] uint64_t Incarnation() const { return incarnation_; }
  // The per-database identity object this handle was bound to at lookup
  // time (see Database::IsCurrentIncarnation for the reuse check).
  [[nodiscard]] const std::shared_ptr<TableIncarnation>& IncarnationState()
      const {
    return incarnation_state_;
  }

  // Physical row-layout bookkeeping behind the clustered-order proof in
  // table/table_statistics.hpp. Both read the shared TableIncarnation, so every
  // copy of this Table observes the same values. A table without an
  // incarnation state reports "unknown" (0 / false), which no proof matches.
  [[nodiscard]] uint64_t LayoutGeneration() const {
    return incarnation_state_ == nullptr
               ? 0
               : incarnation_state_->LayoutGeneration();
  }
  [[nodiscard]] bool RowsRewrittenInPlace() const {
    return incarnation_state_ != nullptr &&
           incarnation_state_->RowsRewrittenInPlace();
  }
  [[nodiscard]] std::optional<uint64_t> UnanalyzedMutationUpperBound(
      uint64_t stats_layout_gen) const noexcept {
    return incarnation_state_ == nullptr
               ? std::nullopt
               : incarnation_state_->UnanalyzedMutationUpperBound(
                     stats_layout_gen);
  }
  void AddPendingColumnarRows(uint64_t count) const noexcept {
    if (incarnation_state_ != nullptr) {
      incarnation_state_->AddPendingColumnarRows(count);
    }
  }
  [[nodiscard]] uint64_t PendingColumnarRows() const noexcept {
    return incarnation_state_ != nullptr
               ? incarnation_state_->PendingColumnarRows()
               : 0;
  }
  void ResetPendingColumnarRows() const noexcept {
    if (incarnation_state_ != nullptr) {
      incarnation_state_->ResetPendingColumnarRows();
    }
  }

  friend Encoder& operator<<(Encoder& e, const Table& t);
  friend Decoder& operator>>(Decoder& d, Table& t);
  friend std::ostream& operator<<(std::ostream& o, const Table& t);
  bool operator==(const Table& rhs) const;
  [[nodiscard]] const Index& GetIndex(size_t offset) const {
    return indexes_.at(offset);
  }
  // Enforced foreign keys only (Proven-safe: enforcement, join elimination).
  [[nodiscard]] const std::vector<TableForeignKey>& EnforcedForeignKeys()
      const noexcept {
    return enforced_foreign_keys_;
  }
  // All foreign keys including NOT ENFORCED (strictly Estimate-only; never use
  // for equivalence-preserving rewrites or join elimination).
  [[nodiscard]] const std::vector<TableForeignKey>&
  AllForeignKeysForEstimation() const noexcept {
    return all_foreign_keys_;
  }
  void SetForeignKeys(std::vector<TableForeignKey> fks) {
    all_foreign_keys_ = std::move(fks);
    enforced_foreign_keys_.clear();
    for (const TableForeignKey& fk : all_foreign_keys_) {
      if (fk.enforced) {
        enforced_foreign_keys_.push_back(fk);
      }
    }
  }
  // Enforced CHECK constraints only (Proven-safe: DML enforcement and
  // optimizer contradiction/implication proofs). NOT ENFORCED CHECK
  // constraints are never exposed here.
  [[nodiscard]] const std::vector<TableCheckConstraint>&
  EnforcedCheckConstraints() const noexcept {
    return enforced_check_constraints_;
  }
  void SetEnforcedCheckConstraints(std::vector<TableCheckConstraint> checks) {
    enforced_check_constraints_ = std::move(checks);
  }
  [[nodiscard]] Status ReadEncodedFromStub(RowPosition pos,
                                           std::string* out) const;

 private:
  [[nodiscard]] Status CheckRowConstraints(const Row& row) const;
  // Update() minus search-index maintenance, which Update() applies to the
  // row's final position afterwards.
  StatusOr<RowPosition> UpdateWithoutSearch(Transaction& txn,
                                            const RowPosition& pos,
                                            const Row& input_row,
                                            Row original_row);
  Status LinkReservedTableTail(Transaction& txn, page_id_t predecessor_pid,
                               PageRef& successor,
                               bool best_effort = false) const;
  [[nodiscard]] Status CheckIndexNameAvailable(std::string_view name) const;
  [[nodiscard]] Status ValidateSingleColIndex(const IndexSchema& idx,
                                              ValueType req_type,
                                              bool require_vector,
                                              std::string_view label,
                                              std::string_view type_err) const;
  [[nodiscard]] Status AcquireReadableRowPage(
      Transaction& txn, RowPosition pos, std::optional<TableLease>* lease_out,
      std::optional<PageRef>* page_out, std::optional<Row>* stub_row_out) const;
  [[nodiscard]] StatusOr<Row> ReadLatest(Transaction& txn,
                                         RowPosition pos) const;
  [[nodiscard]] StatusOr<Row> ReadFromStub(Transaction& txn,
                                           RowPosition pos) const;
  Status IndexInsert(Transaction& txn, const Index& idx, const Row& new_row,
                     const RowPosition& pos) const;
  // Gate-held RMW bodies; see the escalation loops in IndexInsert/IndexDelete
  // (table.cpp). Callers must hold the index write gate for idx.Root().
  Status IndexInsertGuarded(Transaction& txn, const Index& idx,
                            const Row& new_row, const RowPosition& pos,
                            RowPosition* wait_pos = nullptr) const;
  Status IndexDelete(Transaction& txn, const Index& idx,
                     const RowPosition& pos) const;
  static Status IndexDelete(Transaction& txn, const Index& idx,
                            const RowPosition& pos, const Row& original_row);
  static Status IndexDeleteGuarded(Transaction& txn, const Index& idx,
                                   const RowPosition& pos,
                                   const Row& original_row);

  friend class Database;
  friend class FullScanIterator;
  friend class IndexScanIterator;
  friend struct TableInternal;
  friend struct TableTestPeer;

  void SetIncarnationState(std::shared_ptr<TableIncarnation> state) {
    incarnation_state_ = std::move(state);
    if (incarnation_state_ != nullptr && !vector_indexes_.empty()) {
      incarnation_state_->EnableVectorDeltaTracking();
    }
  }

  // Every row mutation brackets its work with these two calls, unconditionally
  // (a failed or aborted mutation may still have moved rows, and a writer that
  // is in flight while ANALYZE scans must not leave a usable proof behind).
  // `rewrites_in_place` additionally latches the UPDATE/DELETE marker.
  void NoteRowMutationStart(Transaction& txn, bool rewrites_in_place) const;
  void NoteRowMutationEnd(Transaction& txn) const;
  bool RecordVectorDeltas(const Transaction& txn, const RowPosition* positions,
                          size_t count, bool pre_end_bump = false) const;

  // RAII bracket for one row mutation, so every early return (including the
  // failure paths) still closes the generation window.
  class RowMutationScope {
   public:
    RowMutationScope(const Table& table, Transaction& txn,
                     bool rewrites_in_place)
        : table_(&table), txn_(&txn) {
      table_->NoteRowMutationStart(txn, rewrites_in_place);
    }
    RowMutationScope(const RowMutationScope&) = delete;
    RowMutationScope& operator=(const RowMutationScope&) = delete;
    RowMutationScope(RowMutationScope&&) = delete;
    RowMutationScope& operator=(RowMutationScope&&) = delete;
    void RecordVectorDelta(RowPosition pos) {
      if (delta_count_ < delta_positions_.size()) {
        delta_positions_[delta_count_++] = pos;
      } else {
        overflow_positions_.push_back(pos);
      }
    }
    ~RowMutationScope() {
      const bool has_deltas = delta_count_ > 0 || !overflow_positions_.empty();
      auto flush_deltas = [&](bool pre_end_bump) {
        bool recorded = false;
        if (delta_count_ > 0) {
          recorded = table_->RecordVectorDeltas(*txn_, delta_positions_.data(),
                                                delta_count_, pre_end_bump);
        }
        if (!overflow_positions_.empty()) {
          recorded = table_->RecordVectorDeltas(
                         *txn_, overflow_positions_.data(),
                         overflow_positions_.size(), pre_end_bump) ||
                     recorded;
        }
        return recorded;
      };
      bool recorded = false;
      if (has_deltas) {
        recorded = flush_deltas(/*pre_end_bump=*/true);
      }
      table_->NoteRowMutationEnd(*txn_);
      if (has_deltas && !recorded) {
        std::atomic_thread_fence(std::memory_order_seq_cst);
        (void)flush_deltas(/*pre_end_bump=*/false);
      }
    }

   private:
    const Table* table_;
    Transaction* txn_;
    std::array<RowPosition, 2> delta_positions_{};
    size_t delta_count_{0};
    std::vector<RowPosition> overflow_positions_{};
  };

  Schema schema_;
  page_id_t first_pid_{};
  page_id_t last_pid_{};
  uint64_t incarnation_{0};
  std::vector<Index> indexes_{};
  std::vector<Index> search_indexes_{};
  std::vector<VectorIndexEntry> vector_indexes_{};
  std::vector<TableForeignKey> all_foreign_keys_{};
  std::vector<TableForeignKey> enforced_foreign_keys_{};
  std::vector<TableCheckConstraint> enforced_check_constraints_{};
  std::shared_ptr<TableIncarnation> incarnation_state_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_HPP
