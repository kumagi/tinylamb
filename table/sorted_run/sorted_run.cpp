/**
 * Copyright 2026 KUMAZAKI Hiroki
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

#include "table/sorted_run/sorted_run.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <ostream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/log_message.hpp"
#include "common/platform/endian.hpp"
#include "common/status_or.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {

int SortedRun::Entry::Compare(std::string_view rhs,
                              const std::vector<char>& blob) const {
  return KeyView(blob).compare(rhs);
}

std::string_view SortedRun::Entry::KeyView(
    const std::vector<char>& blob) const {
  const size_t data_off = static_cast<size_t>(key_offset_) + sizeof(uint32_t);
  if (data_off > blob.size()) {
    return {};
  }
  uint32_t len = 0;
  std::memcpy(&len, blob.data() + key_offset_, sizeof(uint32_t));
  return {blob.data() + data_off,
          std::min<size_t>(be32toh(len), blob.size() - data_off)};
}

std::string SortedRun::Entry::BuildKey(const std::vector<char>& blob) const {
  return std::string(KeyView(blob));
}

Row SortedRun::Entry::BuildRow(const std::vector<char>& blob,
                               const Schema& sc) const {
  Row r;
  return BuildRowInto(blob, sc, &r) ? std::move(r) : Row{};
}

bool SortedRun::Entry::BuildRowInto(const std::vector<char>& blob,
                                    const Schema& sc, Row* out) const {
  if (out == nullptr || is_deleted_ || row_offset_ >= blob.size()) {
    return false;
  }
  try {
    out->DeserializeBounded(blob.data() + row_offset_,
                            blob.size() - row_offset_, sc);
  } catch (const std::exception&) {
    out->Clear();
    return false;
  }
  return true;
}

std::ostream& operator<<(std::ostream& o, const SortedRun::Entry& e) {
  return o << "key_off=" << e.key_offset_ << " row_off=" << e.row_offset_
           << (e.is_deleted_ ? "(deleted)" : "");
}

size_t SortedRun::LowerBound(std::string_view key) const {
  const auto it = std::lower_bound(index_.begin(), index_.end(), key,
                                   [this](const Entry& e, std::string_view k) {
                                     return e.Compare(k, blob_) < 0;
                                   });
  return static_cast<size_t>(it - index_.begin());
}

Status SortedRun::Lookup(std::string_view key, const Schema& sc,
                         Row* row_out) const {
  if (row_out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SortedRun::Lookup requires an output row");
  }
  const size_t pos = LowerBound(key);
  if (pos >= index_.size() || index_[pos].Compare(key, blob_) != 0) {
    return Status::kNotExists;
  }
  if (index_[pos].is_deleted_) {
    return Status::kDeleted;
  }
  return index_[pos].BuildRowInto(blob_, sc, row_out) ? Status::kSuccess
                                                      : Status::kCorruption;
}

StatusOr<Row> SortedRun::Find(std::string_view key, const Schema& sc) const {
  Row row;
  const Status st = Lookup(key, sc, &row);
  if (st == Status::kSuccess) {
    return Row(std::move(row));
  }
  return st == Status::kDeleted ? Status::kNotExists : st;
}

std::string SortedRun::Iterator::Key() const {
  CHECK_MSG(IsValid(), "SortedRun::Iterator::Key on invalid iterator");
  return GetEntry().BuildKey(parent_->Blob());
}

Row SortedRun::Iterator::Value() const {
  CHECK_MSG(IsValid(), "SortedRun::Iterator::Value on invalid iterator");
  return GetEntry().BuildRow(parent_->Blob(), *schema_);
}

std::ostream& operator<<(std::ostream& o, const SortedRun& s) {
  return o << "SortedRun{ gen=" << s.generation_ << " size=" << s.index_.size()
           << " blob=" << s.blob_.size() << " bytes }";
}

}  // namespace tinylamb
