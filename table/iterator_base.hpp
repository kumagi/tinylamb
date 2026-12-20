/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_ITERATOR_BASE_HPP
#define TINYLAMB_ITERATOR_BASE_HPP

#include "common/constants.hpp"
#include "common/runtime_filter.hpp"
#include "common/value_type.hpp"
#include "page/row_position.hpp"
#include "type/value.hpp"

namespace tinylamb {
struct Row;
struct VarcharPeekCompare;

class IteratorBase {
 public:
  IteratorBase() = default;
  virtual ~IteratorBase() = default;
  IteratorBase(const IteratorBase&) = delete;
  IteratorBase(IteratorBase&&) = delete;
  IteratorBase& operator=(const IteratorBase&) = delete;
  IteratorBase& operator=(IteratorBase&&) = delete;
  [[nodiscard]] virtual bool IsValid() const = 0;
  [[nodiscard]] virtual RowPosition Position() const = 0;
  virtual const Row& operator*() const = 0;
  virtual Row& operator*() = 0;
  const Row* operator->() const { return &operator*(); }
  Row* operator->() { return &operator*(); }
  virtual IteratorBase& operator++() = 0;
  virtual IteratorBase& operator--() = 0;
  // Releases any held page latch before blocking on downstream queues.
  virtual void DropPageLatch() {}
  [[nodiscard]] virtual Status GetStatus() const { return Status::kSuccess; }
  // Installs dynamic join filter on `column`; `group` must outlive scan.
  virtual void SetRuntimeFilter(const RuntimeFilterGroup* group, slot_t column,
                                ValueType type) {
    (void)group;
    (void)column;
    (void)type;
  }
  virtual void AddExtraRuntimeFilter(const RuntimeFilterGroup* group,
                                     slot_t column, ValueType type) {
    (void)group;
    (void)column;
    (void)type;
  }
  virtual void AddVarcharRuntimeFilter(const RuntimeFilterGroup* group,
                                       slot_t column) {
    (void)group;
    (void)column;
  }
  virtual void SetVarcharPeekCompares(
      const std::vector<VarcharPeekCompare>* peeks) {
    (void)peeks;
  }
  [[nodiscard]] virtual bool EnforcesVarcharRuntimeFilters() const noexcept {
    return false;
  }
  virtual void AddCompositeRuntimeFilter(
      const RuntimeFilterGroup* group, const std::vector<slot_t>& columns,
      const std::vector<uint8_t>& case_insensitive) {
    (void)group;
    (void)columns;
    (void)case_insensitive;
  }
  [[nodiscard]] virtual bool EnforcesCompositeRuntimeFilters() const noexcept {
    return false;
  }
  virtual size_t DecodeNextTypedBatch(struct TypedCellBatch* batch,
                                      size_t max_rows) {
    (void)batch;
    (void)max_rows;
    return 0;
  }
  virtual void Dump(std::ostream& o, int indent) const = 0;
  friend std::ostream& operator<<(std::ostream& o, const IteratorBase& it) {
    it.Dump(o, 0);
    return o;
  }
};

}  // namespace tinylamb

#endif  // TINYLAMB_ITERATOR_BASE_HPP
