/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_ITERATOR_HPP
#define TINYLAMB_ITERATOR_HPP

#include <memory>
#include <ostream>

#include "table/iterator_base.hpp"

namespace tinylamb {
struct Row;
struct TypedCellBatch;

class Iterator {
 public:
  explicit Iterator(IteratorBase* iter) : iter_(iter) {}
  [[nodiscard]] bool IsValid() const { return iter_ && iter_->IsValid(); }
  // Sticky failure after IsValid() becomes false.
  [[nodiscard]] Status GetStatus() const {
    return iter_ ? iter_->GetStatus() : Status::kInvalidArgument;
  }
  [[nodiscard]] RowPosition Position() const { return iter_->Position(); }
  Row* operator->() { return &**iter_; }
  const Row& operator*() const { return **iter_; }
  Row& operator*() { return **iter_; }
  Iterator& operator++() {
    ++(*iter_);
    return *this;
  }
  void SetRuntimeFilter(const RuntimeFilterGroup* group, slot_t column,
                        ValueType type) {
    iter_->SetRuntimeFilter(group, column, type);
  }
  void AddExtraRuntimeFilter(const RuntimeFilterGroup* group, slot_t column,
                             ValueType type) {
    iter_->AddExtraRuntimeFilter(group, column, type);
  }
  void AddVarcharRuntimeFilter(const RuntimeFilterGroup* group, slot_t column) {
    iter_->AddVarcharRuntimeFilter(group, column);
  }
  void SetVarcharPeekCompares(const std::vector<VarcharPeekCompare>* peeks) {
    iter_->SetVarcharPeekCompares(peeks);
  }
  [[nodiscard]] bool EnforcesVarcharRuntimeFilters() const noexcept {
    return iter_ != nullptr && iter_->EnforcesVarcharRuntimeFilters();
  }
  void AddCompositeRuntimeFilter(const RuntimeFilterGroup* group,
                                 const std::vector<slot_t>& columns,
                                 const std::vector<uint8_t>& case_insensitive) {
    iter_->AddCompositeRuntimeFilter(group, columns, case_insensitive);
  }
  [[nodiscard]] bool EnforcesCompositeRuntimeFilters() const noexcept {
    return iter_ != nullptr && iter_->EnforcesCompositeRuntimeFilters();
  }
  // Typed batch decode; 0 means exhausted or unsupported (check GetStatus()).
  size_t DecodeNextTypedBatch(TypedCellBatch* batch, size_t max_rows) {
    return iter_->DecodeNextTypedBatch(batch, max_rows);
  }
  Iterator& operator--() {
    --(*iter_);
    return *this;
  }
  // See IteratorBase::DropPageLatch.
  void DropPageLatch() { iter_->DropPageLatch(); }
  friend std::ostream& operator<<(std::ostream& o, const Iterator& it) {
    if (it.iter_ == nullptr) {
      return o << "Invalid iterator";
    }
    it.iter_->Dump(o, 0);
    return o;
  }

 private:
  std::unique_ptr<IteratorBase> iter_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_ITERATOR_HPP
