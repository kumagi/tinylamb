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

#include "hash_join.hpp"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/exc_shim.hpp"
#include "common/exception_status.hpp"
#include "common/hash.hpp"
#include "common/join_hash.hpp"
#include "common/join_kind.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/endian.hpp"
#include "executor/data_chunk.hpp"
#include "executor/executor_base.hpp"
#include "executor/hash_join_mode.hpp"
#include "executor/query_memory.hpp"
#include "executor/spill_file.hpp"
#include "expression/binary_expression.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

using PositionedRow = std::pair<Row, RowPosition>;

struct ValueKeyHash {
  size_t operator()(const Value& v) const noexcept {
    return std::hash<Value>{}(v);
  }
};

struct ValueKeyEqual {
  bool operator()(const Value& a, const Value& b) const noexcept {
    if (a.IsNull() || b.IsNull()) {
      return a.IsNull() && b.IsNull();
    }
    return a == b;
  }
};

struct ValuePairHash {
  size_t operator()(const std::pair<Value, Value>& p) const noexcept {
    return HashCombine64(std::hash<Value>{}(p.first),
                         std::hash<Value>{}(p.second));
  }
};

struct ValuePairEqual {
  bool operator()(const std::pair<Value, Value>& a,
                  const std::pair<Value, Value>& b) const noexcept {
    const ValueKeyEqual eq;
    return eq(a.first, b.first) && eq(a.second, b.second);
  }
};

// Lowers 2-column `(x, y) NOT IN (...)` (3-valued SQL null-aware anti)
// into O(1) presence probes partitioned by NULL pattern.
class TupleAntiIndex {
 public:
  void Insert(const Value& a, const Value& b) {
    nonempty_ = true;
    const bool a_null = a.IsNull();
    const bool b_null = b.IsNull();
    if (a_null && b_null) {
      both_null_ = true;
      missing_left_ = true;
      missing_right_ = true;
      return;
    }
    if (a_null) {
      missing_left_ = true;
      right_only_.insert(b);
      rights_.insert(b);
      return;
    }
    if (b_null) {
      missing_right_ = true;
      left_only_.insert(a);
      lefts_.insert(a);
      return;
    }
    lefts_.insert(a);
    rights_.insert(b);
    complete_.emplace(a, b);
  }

  [[nodiscard]] bool Keep(const Value& a, const Value& b) const {
    const bool a_null = a.IsNull();
    const bool b_null = b.IsNull();
    if (a_null && b_null) {
      return !nonempty_;
    }
    if (!a_null && b_null) {
      return !missing_left_ && !lefts_.contains(a);
    }
    if (a_null && !b_null) {
      return !missing_right_ && !rights_.contains(b);
    }
    return !both_null_ && !left_only_.contains(a) && !right_only_.contains(b) &&
           !complete_.contains(std::make_pair(a, b));
  }

  [[nodiscard]] bool Empty() const noexcept { return !nonempty_; }

 private:
  bool nonempty_{false};
  bool both_null_{false};
  bool missing_left_{false};
  bool missing_right_{false};
  std::unordered_set<Value, ValueKeyHash, ValueKeyEqual> left_only_;
  std::unordered_set<Value, ValueKeyHash, ValueKeyEqual> right_only_;
  std::unordered_set<Value, ValueKeyHash, ValueKeyEqual> lefts_;
  std::unordered_set<Value, ValueKeyHash, ValueKeyEqual> rights_;
  std::unordered_set<std::pair<Value, Value>, ValuePairHash, ValuePairEqual>
      complete_;
};

constexpr size_t kReactiveSpillPartitions = 16;
constexpr size_t kParallelBuildMinRows = 4096;
constexpr size_t kParallelProbeMinRows = size_t{1} << 15;

#if defined(__GNUC__) || defined(__clang__)
void PrefetchRow(const Row& row) {
  __builtin_prefetch(row.values_.data(), 0, 1);
}
#else
void PrefetchRow(const Row& row) { (void)row; }
#endif

void PrefetchProbeRow(const std::vector<PositionedRow>& rows, size_t index) {
  if (index < rows.size()) {
    PrefetchRow(rows[index].first);
  }
}

[[maybe_unused]] void PrefetchProbeRow(const std::vector<Row>& rows,
                                       size_t index) {
  if (index < rows.size()) {
    PrefetchRow(rows[index]);
  }
}

uint64_t BSwap64(uint64_t v) { return htobe64(v); }

uint64_t HashInt64Key(int64_t key) {
  return MixJoinHash(static_cast<uint64_t>(key));
}

uint64_t HashBytesKey(std::string_view key) {
  uint64_t h = 14695981039346656037ULL;
  for (const char c : key) {
    h ^= static_cast<unsigned char>(c);
    h *= 1099511628211ULL;
  }
  return MixJoinHash(h);
}

constexpr char kJoinNegativeIntTag = '\x7f';

bool ContainsUnmatchableNaN(const Value& value) {
  // Only a scalar DOUBLE key with NaN is unmatchable under SQL `=`. Array
  // equality recurses with Value::operator==, where identical NaN payloads
  // ARE equal; excluding array keys at intake would drop valid matches.
  return value.type == ValueType::kDouble &&
         std::isnan(value.value.double_value);
}

constexpr size_t kMaxJoinKeyDepth = 64;

void AppendMemComparableValue(const Value& v, std::string* out,
                              size_t depth = 0) {
  switch (v.type) {
    case ValueType::kInt64: {
      const bool negative = !v.IsUnsigned() && v.value.int_value < 0;
      out->push_back(negative ? kJoinNegativeIntTag
                              : static_cast<char>(ValueType::kInt64));
      const uint64_t be = BSwap64(static_cast<uint64_t>(v.value.int_value));
      std::array<char, 8> buf{};
      std::memcpy(buf.data(), &be, buf.size());
      out->append(buf.data(), buf.size());
      break;
    }
    case ValueType::kDate: {
      out->push_back(static_cast<char>(v.type));
      const uint64_t be = BSwap64(static_cast<uint64_t>(v.value.int_value));
      std::array<char, 8> buf{};
      std::memcpy(buf.data(), &be, buf.size());
      buf[0] ^= static_cast<char>(0x80);
      out->append(buf.data(), buf.size());
      break;
    }
    case ValueType::kVarChar: {
      std::string_view s(v.value.varchar_value.data(),
                         v.value.varchar_value.size());
      // Case-insensitive VARCHAR keys must fold before encoding so that
      // 'A' and 'a' land in the same hash bucket, matching the OOC sink
      // (ooc_hash_join_sink.cpp) and the = ground truth (P372).
      // T4632: keys without ASCII uppercase fold to themselves -- skip the
      // copy; other CI keys fold into a local string before encoding.
      std::string folded;
      if (v.IsCaseInsensitive()) {
        const bool has_upper = std::any_of(s.begin(), s.end(), [](char c) {
          const auto uc = static_cast<unsigned char>(c);
          return uc >= 'A' && uc <= 'Z';
        });
        if (has_upper) {
          folded = FoldCaseForCollation(s);
          s = folded;
        }
      }
      out->push_back(static_cast<char>(ValueType::kVarChar));
      if (s.empty()) {
        out->append(9, '\0');
        break;
      }
      for (size_t i = 0;; i += 8) {
        if (9 <= s.size() - i) {
          out->append(s.substr(i, 8));
          out->push_back('\x09');
        } else {
          const size_t tail = s.size() - i;
          out->append(s.substr(i, tail));
          out->append(8 - tail, '\0');
          out->push_back(
              static_cast<char>((s.size() % 8) + (s.size() % 8 == 0 ? 8 : 0)));
          break;
        }
      }
      break;
    }
    case ValueType::kBytes: {
      const std::string_view s(v.value.varchar_value.data(),
                               v.value.varchar_value.size());
      out->push_back(static_cast<char>(v.IsVector() ? 9 : 8));
      if (s.empty()) {
        out->append(9, '\0');
        break;
      }
      for (size_t i = 0;; i += 8) {
        if (9 <= s.size() - i) {
          out->append(s.substr(i, 8));
          out->push_back('\x09');
        } else {
          const size_t tail = s.size() - i;
          out->append(s.substr(i, tail));
          out->append(8 - tail, '\0');
          out->push_back(
              static_cast<char>((s.size() % 8) + (s.size() % 8 == 0 ? 8 : 0)));
          break;
        }
      }
      break;
    }
    case ValueType::kDouble: {
      out->push_back(static_cast<char>(ValueType::kDouble));
      double d = v.value.double_value;
      if (std::isnan(d)) {
        d = std::numeric_limits<double>::quiet_NaN();
      } else if (d == 0.0) {
        d = 0.0;
      }
      uint64_t bits = 0;
      std::memcpy(&bits, &d, sizeof(bits));
      uint64_t be = BSwap64(bits);
      if (0 <= d) {
        be |= 0x80;
      } else {
        be = ~be;
      }
      std::array<char, 8> buf{};
      std::memcpy(buf.data(), &be, buf.size());
      out->append(buf.data(), buf.size());
      break;
    }
    case ValueType::kNumeric:
      out->push_back(static_cast<char>(11));
      v.value.numeric_value.AppendMemcomparable(out);
      break;
    case ValueType::kArray: {
      out->push_back(static_cast<char>(ValueType::kArray));
      StatusOr<std::string> empty_encoded =
          Value::Array({}, v.ArrayElementSqlType())
              .TryEncodeMemcomparableFormat();
      if (empty_encoded.HasValue()) {
        out->append(empty_encoded.Value());
      } else {
        out->append(v.ArrayElementSqlType());
        out->push_back('\0');
      }
      if (depth < kMaxJoinKeyDepth) {
        for (const Value& elem : v.ArrayElements()) {
          if (elem.IsNull()) {
            out->push_back('\x01');
            continue;
          }
          out->push_back('\x02');
          AppendMemComparableValue(elem, out, depth + 1);
        }
      }
      out->push_back('\x00');
      break;
    }
    case ValueType::kStruct:
      out->push_back(static_cast<char>(10));
      if (depth < kMaxJoinKeyDepth) {
        for (const auto& [name, field] : v.StructFields()) {
          (void)name;
          if (field.IsNull()) {
            out->push_back('\x01');
            continue;
          }
          out->push_back('\x02');
          AppendMemComparableValue(field, out, depth + 1);
        }
      }
      out->push_back('\x00');
      break;
    case ValueType::kNull:
      CHECK_MSG(false, "Cannot encode unknown type.");
  }
}

// `null_safe` parallels `cols`: a true entry encodes a NULL key component as
// a distinct presence-marker byte (NULL IS NOT DISTINCT FROM NULL joins)
// instead of rejecting the row.  Rows are only comparable against encodings
// produced with the SAME null-safe layout, so callers must keep one flag per
// join (both sides) for the whole executor.
bool EncodeJoinKeyInto(const Row& row, const std::vector<slot_t>& cols,
                       std::string* out,
                       const std::vector<bool>* null_safe = nullptr,
                       bool* has_null = nullptr) {
  out->clear();
  if (has_null != nullptr) {
    *has_null = false;
  }
  bool saw_null = false;
  for (size_t i = 0; i < cols.size(); ++i) {
    const Value& value = row[cols[i]];
    const bool safe =
        null_safe != nullptr && i < null_safe->size() && (*null_safe)[i];
    if (value.IsNull()) {
      if (!safe) {
        if (has_null == nullptr) {
          return false;
        }
        saw_null = true;
        continue;
      }
      out->push_back('\0');
      continue;
    }
    if (!safe && ContainsUnmatchableNaN(value)) {
      // A prior key column was NULL: preserve has_null=true so ANTI/NOT IN
      // still treat this probe as UNKNOWN rather than a definite non-match.
      return false;
    }
    if (saw_null) {
      continue;
    }
    if (null_safe != nullptr) {
      out->push_back('\1');
    }
    if (safe && value.type == ValueType::kDouble &&
        std::isnan(value.value.double_value)) {
      out->append(Value(std::numeric_limits<double>::quiet_NaN())
                      .EncodeMemcomparableFormat());
    } else {
      AppendMemComparableValue(value, out);
    }
  }
  if (saw_null) {
    if (has_null != nullptr) {
      *has_null = true;
    }
    return false;
  }
  return true;
}

struct KeyRef {
  bool valid{false};
  bool has_null{false};
  int64_t int_key{0};
  std::string_view byte_key;
  uint64_t hash{0};
};

// `scratch` is caller-owned and may be reused across rows (see e.g.
// process_probe_spilled's single scratch_key). The kBytes path clears it via
// EncodeJoinKeyInto() on EVERY call, including error returns, so a previous
// row's key suffix can never survive into the next KeyRef; the kInt64 path
// does not touch it at all. A returned byte_key is therefore a view valid
// only until the next KeyOf() call on the same scratch.
KeyRef KeyOf(const Row& row, const std::vector<slot_t>& cols,
             JoinHashIndex::KeyMode mode, ValueType int_mode_type,
             std::string* scratch,
             const std::vector<bool>* null_safe = nullptr) {
  if (mode == JoinHashIndex::KeyMode::kInt64) {
    const Value& v = row[cols[0]];
    if (v.IsNull()) {
      KeyRef kr;
      kr.has_null = true;
      return kr;
    }
    if (v.type != int_mode_type) {
      return {};
    }
    return {.valid = true,
            .has_null = false,
            .int_key = v.value.int_value,
            .byte_key = {},
            .hash = HashInt64Key(v.value.int_value)};
  }
  bool key_has_null = false;
  if (!EncodeJoinKeyInto(row, cols, scratch, null_safe, &key_has_null)) {
    KeyRef kr;
    kr.has_null = key_has_null;
    return kr;
  }
  return {.valid = true,
          .has_null = false,
          .int_key = 0,
          .byte_key = std::string_view(*scratch),
          .hash = HashBytesKey(*scratch)};
}

// The helper is intentionally a no-op for the row-only representation.
// NOLINTNEXTLINE(bugprone-return-const-ref-from-parameter)
const Row& RowOf(const Row& row) {
  // NOLINTNEXTLINE(bugprone-return-const-ref-from-parameter)
  return row;
}
const Row& RowOf(const PositionedRow& positioned) { return positioned.first; }

template <typename Container>
std::optional<ValueType> UniformIntLikeType(const Container& rows,
                                            const std::vector<slot_t>& cols) {
  if (cols.size() != 1) {
    return std::nullopt;
  }
  std::optional<ValueType> found;
  for (const auto& item : rows) {
    const Value& v = RowOf(item)[cols[0]];
    if (v.IsNull()) {
      continue;
    }
    if (v.IsUnsigned() ||
        (v.type != ValueType::kInt64 && v.type != ValueType::kDate) ||
        (found && *found != v.type)) {
      return std::nullopt;
    }
    found = v.type;
  }
  return found;
}

// Mode decision for the int64 fast path, shared by both join inputs.  The
// probe side always reuses the build side's mode, so deciding from the build
// rows alone lets a probe-side key slip into a domain it does not belong to:
// UINT64 values share the INT64 storage with an unsigned tag (raw bit
// patterns are NOT ordered like int64_t — UINT64_MAX reads as -1), and
// mixed-signedness equality is numeric (5u = 5 holds, -1 = 2^64-1 does not).
// Any unsigned key anywhere on either side therefore forces the byte
// encoding for the whole join.
template <typename L, typename R>
std::optional<ValueType> JoinIntModeType(
    const L& left_rows, const std::vector<slot_t>& left_cols,
    const R& right_rows, const std::vector<slot_t>& right_cols) {
  const std::optional<ValueType> right_mode =
      UniformIntLikeType(right_rows, right_cols);
  if (!right_mode.has_value()) {
    return std::nullopt;
  }
  const std::optional<ValueType> left_mode =
      UniformIntLikeType(left_rows, left_cols);
  if (left_mode != right_mode) {
    return std::nullopt;
  }
  return right_mode;
}

struct SideIndex {
  JoinHashIndex index;
  JoinHashIndex::KeyMode mode = JoinHashIndex::KeyMode::kBytes;
  ValueType int_type = ValueType::kInt64;
  bool has_null_key{false};
};

template <typename Container>
SideIndex BuildSideIndex(const Container& rows, const std::vector<slot_t>& cols,
                         std::optional<ValueType> int_mode,
                         const std::vector<bool>* null_safe = nullptr,
                         Status* error_out = nullptr) {
  SideIndex side;
  // The int64 fast path cannot represent the null-presence marker, so a
  // null-safe key always uses the byte encoding.  `int_mode` is the joint
  // decision over both inputs (JoinIntModeType); per-partition rebuilds
  // reuse it so every partition of one join agrees on the encoding.
  if (null_safe == nullptr && int_mode.has_value()) {
    side.mode = JoinHashIndex::KeyMode::kInt64;
    side.int_type = *int_mode;
  }
  side.index.Init(side.mode, rows.size());
  std::string scratch;
  for (size_t i = 0; i < rows.size(); ++i) {
    if ((i & 4095U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        if (error_out != nullptr) {
          *error_out = ts;
        }
        return side;
      }
    }
    for (const slot_t col : cols) {
      side.has_null_key = side.has_null_key || RowOf(rows[i])[col].IsNull();
    }
    const KeyRef k = KeyOf(RowOf(rows[i]), cols, side.mode, side.int_type,
                           &scratch, null_safe);
    if (k.valid) {
      side.index.Insert(k.hash, k.int_key, k.byte_key, i);
    }
  }
  return side;
}

// Probe keys encoded once so a resident probe side can be matched against each
// of the kReactiveSpillPartitions per-partition build indexes without
// re-running EncodeJoinKeyInto 16 times per row.  Mode selection mirrors
// BuildSideIndex, so the cached keys are valid for every partition index.
struct PreparedProbeKeys {
  enum State : uint8_t { kNoMatch = 0, kValid = 1, kNull = 2 };
  JoinHashIndex::KeyMode mode = JoinHashIndex::KeyMode::kBytes;
  std::vector<uint8_t> state;
  std::vector<int64_t> int_key;
  std::vector<uint64_t> hash;
  std::vector<uint32_t> offset;  // size()+1 entries into `bytes` (kBytes only)
  std::string bytes;
  QueryMemoryCharge charge;

  // Existence lookup of row `i`: 0 = no match, 1 = match, -1 = NULL key.
  [[nodiscard]] int Lookup(const SideIndex& side, size_t i) const {
    if (state[i] == kNull) {
      return -1;
    }
    if (state[i] != kValid) {
      return 0;
    }
    const std::string_view key = mode == JoinHashIndex::KeyMode::kBytes
                                     ? std::string_view(bytes).substr(
                                           offset[i], offset[i + 1] - offset[i])
                                     : std::string_view();
    return side.index.Find(hash[i], int_key[i], key) != JoinHashIndex::kNil ? 1
                                                                            : 0;
  }
};

// On-the-fly existence lookup used when PreparedProbeKeys cannot fit inside
// QueryMemoryBudget (avoids materializing per-row key arrays outside budget).
int LookupProbeRow(const SideIndex& side, const Row& row,
                   const std::vector<slot_t>& cols,
                   std::optional<ValueType> int_mode,
                   const std::vector<bool>* null_safe, std::string* scratch) {
  JoinHashIndex::KeyMode mode = JoinHashIndex::KeyMode::kBytes;
  ValueType int_type = ValueType::kInt64;
  if (null_safe == nullptr && int_mode.has_value()) {
    mode = JoinHashIndex::KeyMode::kInt64;
    int_type = *int_mode;
  }
  const KeyRef k = KeyOf(row, cols, mode, int_type, scratch, null_safe);
  if (!k.valid) {
    return k.has_null ? -1 : 0;
  }
  return side.index.Find(k.hash, k.int_key, k.byte_key) != JoinHashIndex::kNil
             ? 1
             : 0;
}

template <typename Container>
std::optional<PreparedProbeKeys> TryPrepareProbeKeys(
    const Container& rows, const std::vector<slot_t>& cols,
    std::optional<ValueType> int_mode, const std::vector<bool>* null_safe,
    Status* error_out = nullptr) {
  PreparedProbeKeys out;
  ValueType int_type = ValueType::kInt64;
  if (null_safe == nullptr && int_mode.has_value()) {
    out.mode = JoinHashIndex::KeyMode::kInt64;
    int_type = *int_mode;
  }
  const bool bytes_mode = out.mode == JoinHashIndex::KeyMode::kBytes;
  const size_t fixed_bytes =
      (rows.size() * (sizeof(uint8_t) + sizeof(int64_t) + sizeof(uint64_t))) +
      (bytes_mode ? (rows.size() + 1) * sizeof(uint32_t) : 0);
  if (!out.charge.TryAdd(fixed_bytes)) {
    return std::nullopt;
  }
  out.state.assign(rows.size(), PreparedProbeKeys::kNoMatch);
  out.int_key.assign(rows.size(), 0);
  out.hash.assign(rows.size(), 0);
  if (bytes_mode) {
    out.offset.assign(rows.size() + 1, 0);
  }
  size_t charged_bytes_cap = 0;
  std::string scratch;
  for (size_t i = 0; i < rows.size(); ++i) {
    if ((i & 4095U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        if (error_out != nullptr) {
          *error_out = ts;
        }
        return std::nullopt;
      }
    }
    const KeyRef k =
        KeyOf(RowOf(rows[i]), cols, out.mode, int_type, &scratch, null_safe);
    if (k.valid) {
      out.state[i] = PreparedProbeKeys::kValid;
      out.int_key[i] = k.int_key;
      out.hash[i] = k.hash;
      if (bytes_mode) {
        const size_t needed = out.bytes.size() + k.byte_key.size();
        if (needed > charged_bytes_cap) {
          const size_t next_cap =
              std::max(needed, charged_bytes_cap == 0 ? size_t{64}
                                                      : charged_bytes_cap * 2);
          if (!out.charge.TryAdd(next_cap - charged_bytes_cap)) {
            return std::nullopt;
          }
          charged_bytes_cap = next_cap;
        }
        out.bytes.append(k.byte_key);
      }
    } else if (k.has_null) {
      out.state[i] = PreparedProbeKeys::kNull;
    }
    if (bytes_mode) {
      out.offset[i + 1] = static_cast<uint32_t>(out.bytes.size());
    }
  }
  return out;
}

template <typename Container>
size_t SumRowBytes(const Container& rows) {
  size_t total = 0;
  for (const auto& item : rows) {
    total += EstimateRowBytes(RowOf(item));
  }
  return total;
}

template <typename RightCont>
Status JoinPartitionPairChecked(const std::vector<PositionedRow>& left_part,
                                const RightCont& right_part,
                                const std::vector<slot_t>& left_cols,
                                const std::vector<slot_t>& right_cols,
                                const std::vector<bool>* null_safe,
                                std::vector<PositionedRow>* out) {
  if (left_part.empty() || right_part.empty()) {
    return Status::kSuccess;
  }
  const bool left_builds = SumRowBytes(left_part) < SumRowBytes(right_part);
  // Partitioned paths re-derive the key domain per pair; the byte encoding
  // is domain-safe for any input, so no int fast path here.
  Status build_st = Status::kSuccess;
  const SideIndex build =
      left_builds ? BuildSideIndex(left_part, left_cols, std::nullopt,
                                   null_safe, &build_st)
                  : BuildSideIndex(right_part, right_cols, std::nullopt,
                                   null_safe, &build_st);
  RETURN_IF_FAIL(build_st);
  const std::vector<slot_t>& probe_cols = left_builds ? right_cols : left_cols;
  std::string scratch;
  size_t chain_iter = 0;
  if (left_builds) {
    for (size_t probe_index = 0; probe_index < right_part.size();
         ++probe_index) {
      if ((probe_index & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      PrefetchProbeRow(right_part, probe_index + 8);
      const auto& probe_row = right_part[probe_index];
      const KeyRef k = KeyOf(RowOf(probe_row), probe_cols, build.mode,
                             build.int_type, &scratch, null_safe);
      if (!k.valid) {
        continue;
      }
      for (size_t e = build.index.Find(k.hash, k.int_key, k.byte_key);
           e != JoinHashIndex::kNil; e = build.index.ChainNext(e)) {
        if ((chain_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        const PositionedRow& b = left_part[build.index.RowIndex(e)];
        out->emplace_back(b.first + RowOf(probe_row), b.second);
      }
    }
  } else {
    for (size_t probe_index = 0; probe_index < left_part.size();
         ++probe_index) {
      if ((probe_index & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      PrefetchProbeRow(left_part, probe_index + 8);
      const PositionedRow& probe = left_part[probe_index];
      const KeyRef k = KeyOf(probe.first, probe_cols, build.mode,
                             build.int_type, &scratch, null_safe);
      if (!k.valid) {
        continue;
      }
      for (size_t e = build.index.Find(k.hash, k.int_key, k.byte_key);
           e != JoinHashIndex::kNil; e = build.index.ChainNext(e)) {
        if ((chain_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        out->emplace_back(
            probe.first + RowOf(right_part[build.index.RowIndex(e)]),
            probe.second);
      }
    }
  }
  return Status::kSuccess;
}

Status ReadPositionedRowsFromSpill(const SpillFile& file,
                                   std::vector<PositionedRow>* out) {
  out->clear();
  if (file.Empty()) {
    return Status::kSuccess;
  }
  ASSIGN_OR_RETURN(SpillFile::RowReader, reader, file.OpenPositionedReader());
  Row row;
  RowPosition pos;
  bool has_row = false;
  size_t iter = 0;
  while (true) {
    if ((iter++ & 4095U) == 0) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    RETURN_IF_FAIL(reader.NextPositioned(&row, &pos, &has_row));
    if (!has_row) {
      break;
    }
    out->emplace_back(std::move(row), pos);
  }
  return Status::kSuccess;
}

template <typename Fn>
Status ForEachPositionedBatch(SpillFile& file, Fn&& visit) {
  if (file.Empty()) {
    return Status::kSuccess;
  }
  std::vector<PositionedRow> batch;
  batch.reserve(kDefaultVectorSize);
  Status callback_status = Status::kSuccess;
  size_t row_iter = 0;
  RETURN_IF_FAIL(file.ForEachPositioned([&](Row& row, RowPosition pos) {
    if (callback_status != Status::kSuccess) {
      return;
    }
    if ((row_iter++ & 4095U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        callback_status = ts;
        return;
      }
    }
    batch.emplace_back(std::move(row), pos);
    if (batch.size() == kDefaultVectorSize) {
      callback_status = visit(batch);
      batch.clear();
    }
  }));
  RETURN_IF_FAIL(callback_status);
  if (!batch.empty()) {
    return visit(batch);
  }
  return Status::kSuccess;
}

}  // namespace

size_t JoinHashIndex::AllocatedBytes() const {
  return (slots_.capacity() * sizeof(size_t)) +
         (slot_int_keys_.capacity() * sizeof(int64_t)) +
         (slot_byte_keys_.capacity() * sizeof(std::pair<size_t, size_t>)) +
         (entries_.capacity() * sizeof(Entry)) + arena_.capacity();
}

void JoinHashIndex::SyncCharge() {
  const size_t current = AllocatedBytes();
  const size_t charged = charge_.Bytes();
  if (current > charged) {
    const size_t delta = current - charged;
    if (!charge_.TryAdd(delta)) {
      const size_t remaining = QueryMemoryBudget::Global().Remaining();
      if (remaining > 0) {
        (void)charge_.TryAdd(remaining);
      }
    }
  } else if (charged > current) {
    charge_.Release(charged - current);
  }
}

void JoinHashIndex::Init(KeyMode mode, size_t expected_entries) {
  mode_ = mode;
  entries_.clear();
  arena_.clear();
  size_t slots = 16;
  while (slots * 7 < expected_entries * 10) {
    slots <<= 1;
  }
  slots_.assign(slots, kNil);
  if (mode_ == KeyMode::kInt64) {
    slot_int_keys_.assign(slots, 0);
    slot_byte_keys_.clear();
    slot_byte_keys_.shrink_to_fit();
  } else {
    slot_int_keys_.clear();
    slot_int_keys_.shrink_to_fit();
    slot_byte_keys_.assign(slots, {0, 0});
  }
  mask_ = slots - 1;
  occupied_slots_ = 0;
  entries_.reserve(expected_entries);
  SyncCharge();
}

uint64_t JoinHashIndex::HashInt64(int64_t key) { return HashInt64Key(key); }

uint64_t JoinHashIndex::HashBytes(std::string_view key) {
  return HashBytesKey(key);
}

void JoinHashIndex::StoreSlotKey(size_t slot, int64_t int_key,
                                 std::string_view byte_key) {
  if (mode_ == KeyMode::kInt64) {
    slot_int_keys_[slot] = int_key;
    return;
  }
  const size_t off = arena_.size();
  const size_t prev_cap = arena_.capacity();
  arena_.append(byte_key);
  slot_byte_keys_[slot] = {off, byte_key.size()};
  if (arena_.capacity() != prev_cap) {
    SyncCharge();
  }
}

bool JoinHashIndex::SlotKeyEquals(size_t slot, int64_t int_key,
                                  std::string_view byte_key) const {
  if (mode_ == KeyMode::kInt64) {
    return slot_int_keys_[slot] == int_key;
  }
  const auto& span = slot_byte_keys_[slot];
  return std::string_view(arena_.data() + span.first, span.second) == byte_key;
}

void JoinHashIndex::Insert(uint64_t hash, int64_t int_key,
                           std::string_view byte_key, size_t row_index) {
  if (occupied_slots_ * 10 >= slots_.size() * 7) {
    Grow();
  }
  const size_t prev_entries_cap = entries_.capacity();
  size_t idx = hash & mask_;
  for (;;) {
    const size_t head = slots_[idx];
    if (head == kNil) {
      StoreSlotKey(idx, int_key, byte_key);
      ++occupied_slots_;
      slots_[idx] = entries_.size();
      entries_.push_back(Entry{.row = row_index, .next = kNil});
      if (entries_.capacity() != prev_entries_cap) {
        SyncCharge();
      }
      return;
    }
    if (SlotKeyEquals(idx, int_key, byte_key)) {
      entries_.push_back(Entry{.row = row_index, .next = slots_[idx]});
      slots_[idx] = entries_.size() - 1;
      if (entries_.capacity() != prev_entries_cap) {
        SyncCharge();
      }
      return;
    }
    idx = (idx + 1) & mask_;
  }
}

size_t JoinHashIndex::Find(uint64_t hash, int64_t int_key,
                           std::string_view byte_key) const {
  size_t idx = hash & mask_;
  // Warm the next probe slot while the home slot is being fetched: linear
  // probing walks forward and int-key mode reads slot_int_keys_ right after
  // slots_; prefetching a nearby slot is a cheap best-effort hint for the
  // next linear-probe step.
#if defined(__GNUC__) || defined(__clang__)
  __builtin_prefetch(&slots_[(idx + 2) & mask_], 0, 1);
#endif
  for (;;) {
    const size_t head = slots_[idx];
    if (head == kNil) [[likely]] {
      return kNil;
    }
    if (SlotKeyEquals(idx, int_key, byte_key)) [[likely]] {
      return head;
    }
    idx = (idx + 1) & mask_;
  }
}

size_t JoinHashIndex::ChainNext(size_t entry) const {
  return entries_[entry].next;
}

size_t JoinHashIndex::RowIndex(size_t entry) const {
  return entries_[entry].row;
}

JoinHashIndex::Int64Slots JoinHashIndex::ViewInt64Slots() const {
  return {.heads = slots_.data(), .keys = slot_int_keys_.data(), .mask = mask_};
}

void JoinHashIndex::PrefetchInt64(uint64_t hash) const {
#if defined(__GNUC__) || defined(__clang__)
  const size_t slot = hash & mask_;
  __builtin_prefetch(&slots_[slot], 0, 1);
  __builtin_prefetch(&slot_int_keys_[slot], 0, 1);
#else
  (void)hash;
#endif
}

void JoinHashIndex::Grow() {
  const size_t new_count = slots_.size() * 2;
  const size_t new_mask = new_count - 1;
  std::vector<size_t> new_slots(new_count, kNil);
  std::vector<int64_t> new_int_keys;
  decltype(slot_byte_keys_) new_byte_keys;
  if (mode_ == KeyMode::kInt64) {
    new_int_keys.resize(new_count);
  } else {
    new_byte_keys.resize(new_count);
  }
  for (size_t old = 0; old <= mask_; ++old) {
    if (slots_[old] == kNil) {
      continue;
    }
    const uint64_t hash = mode_ == KeyMode::kInt64
                              ? HashInt64Key(slot_int_keys_[old])
                              : HashBytesKey(std::string_view(
                                    arena_.data() + slot_byte_keys_[old].first,
                                    slot_byte_keys_[old].second));
    size_t idx = hash & new_mask;
    while (new_slots[idx] != kNil) {
      idx = (idx + 1) & new_mask;
    }
    if (mode_ == KeyMode::kInt64) {
      new_int_keys[idx] = slot_int_keys_[old];
    } else {
      new_byte_keys[idx] = slot_byte_keys_[old];
    }
    new_slots[idx] = slots_[old];
  }
  slots_ = std::move(new_slots);
  slot_int_keys_ = std::move(new_int_keys);
  slot_byte_keys_ = std::move(new_byte_keys);
  mask_ = new_mask;
  SyncCharge();
}

struct HashJoin::JoinState {
  struct Side {
    std::vector<PositionedRow> rows;
    std::vector<SpillFile> spills;
    QueryMemoryCharge charge;
    Status child_status{Status::kSuccess};
    // Sticky SpillFile failure (EXC removal, migration Phase 7).
    Status spill_error{Status::kSuccess};
    bool has_null_key{false};
    // Rows the child produced, and how many of them this side's dynamic filter
    // rejected afterwards (0 when the scan applied the filter itself).
    size_t seen_rows{0};
    size_t filtered_rows{0};
    size_t filtered_null_rows{0};
    // Parallels the join's key columns (nullptr unless a null-safe key).
    const std::vector<bool>* null_safe{nullptr};
    // Scratch for the spill-partition key encoding, shared by Flush and
    // Accumulate so neither reallocates per row.
    std::string spill_key;

    [[nodiscard]] bool Spilled() const { return !spills.empty(); }

    // One row's worth of budget-aware accumulation: resident while the global
    // budget allows it, spilled into the matching hash partition otherwise.
    // Shared by the plain intake below and by the reduced semi/anti intake,
    // so both spill under exactly the same rules. Returns false once a spill
    // has failed, which stops the caller from pulling more rows from a child
    // whose output can no longer be stored.
    bool Accumulate(Row row, RowPosition position,
                    const std::vector<slot_t>& cols) {
      QueryMemoryBudget& budget = QueryMemoryBudget::Global();
      const size_t bytes = EstimateRowBytes(row);
      // Reserve headroom for JoinHashIndex slot/key/entry arrays (~48B/row)
      // when checking the spill threshold so tight budgets spill before index
      // allocation blows past QueryMemoryBudget.
      constexpr size_t kPerRowHashIndexReserveBytes = 48;
      if (!Spilled()) {
        if (budget.CanReserve(bytes + kPerRowHashIndexReserveBytes) &&
            charge.TryAdd(bytes)) {
          rows.emplace_back(std::move(row), position);
          return true;
        }
        Flush(cols);
        if (spill_error != Status::kSuccess) {
          return false;
        }
      }
      Status st_sp = Status::kSuccess;
      if (!EncodeJoinKeyInto(row, cols, &spill_key, null_safe)) {
        st_sp = spills[0].Append(row, position);
      } else {
        st_sp =
            spills[HashBytesKey(spill_key) % kReactiveSpillPartitions].Append(
                row, position);
      }
      if (st_sp != Status::kSuccess) {
        spill_error = st_sp;
        return false;
      }
      return true;
    }

    void Flush(const std::vector<slot_t>& cols) {
      spills.resize(kReactiveSpillPartitions);
      size_t iter = 0;
      for (const PositionedRow& item : rows) {
        if ((iter++ & 4095U) == 0) {
          if (const Status ts = Transaction::CheckThreadStatementTimeout();
              ts != Status::kSuccess) {
            spill_error = ts;
            break;
          }
        }
        Status st_sp = Status::kSuccess;
        if (!EncodeJoinKeyInto(item.first, cols, &spill_key, null_safe)) {
          st_sp = spills[0].Append(item.first, item.second);
        } else {
          st_sp =
              spills[HashBytesKey(spill_key) % kReactiveSpillPartitions].Append(
                  item.first, item.second);
        }
        if (st_sp != Status::kSuccess) {
          spill_error = st_sp;
          break;
        }
      }
      charge.ReleaseAll();
      rows.clear();
      rows.shrink_to_fit();
    }

    Status FinishSpills() {
      for (SpillFile& part : spills) {
        RETURN_IF_FAIL(part.FinishWriting());
      }
      return Status::kSuccess;
    }

    // D8 (docs/design.md): strategies that cannot partition-join their input
    // (single-row subquery joins) reload every spilled partition instead of
    // silently dropping the spilled remainder.
    void LoadAll() {
      if (!Spilled()) {
        return;
      }
      std::vector<PositionedRow> loaded;
      QueryMemoryCharge reload_charge;
      for (SpillFile& file : spills) {
        if (file.Empty()) {
          continue;
        }
        StatusOr<SpillFile::RowReader> reader_or = file.OpenPositionedReader();
        if (!reader_or.HasValue()) {
          spill_error = reader_or.GetStatus();
          return;
        }
        SpillFile::RowReader reader = reader_or.MoveValue();
        Row row;
        RowPosition pos;
        bool has_row = false;
        size_t load_iter = 0;
        while (true) {
          if ((load_iter++ & 4095U) == 0) {
            if (const Status ts = Transaction::CheckThreadStatementTimeout();
                ts != Status::kSuccess) {
              reload_charge.ReleaseAll();
              spill_error = ts;
              return;
            }
          }
          const Status st = reader.NextPositioned(&row, &pos, &has_row);
          if (st != Status::kSuccess) {
            reload_charge.ReleaseAll();
            spill_error = st;
            return;
          }
          if (!has_row) {
            break;
          }
          if (!reload_charge.TryAdd(EstimateRowBytes(row))) {
            reload_charge.ReleaseAll();
            spill_error = StatusError(
                StatusCode::kMemoryLimitExceeded,
                "HashJoin spilled input reload exceeds query memory budget");
            return;
          }
          loaded.emplace_back(std::move(row), pos);
        }
      }
      spills.clear();
      charge = std::move(reload_charge);
      rows = std::move(loaded);
    }
  };

  struct LinearKey {
    bool valid{false};
    bool is_null{false};
    uint64_t hash{0};
    std::string bytes;
  };

  // Fields are ordered to minimize padding (8-byte members first, flags last).
  const std::vector<PositionedRow>* build_rows = nullptr;
  const std::vector<slot_t>* build_cols = nullptr;
  const std::vector<slot_t>* probe_cols = nullptr;
  const std::vector<PositionedRow>* probe_rows = nullptr;
  std::vector<SpillFile>* probe_spills = nullptr;
  size_t probe_cursor = 0;
  size_t probe_index = 0;
  size_t spill_partition = 0;
  size_t spill_cursor = 0;
  size_t cur_shard = 0;
  size_t cur_entry = JoinHashIndex::kNil;
  size_t queue_index = 0;
  size_t queue_offset = 0;
  size_t nl_seen = 0;
  uint64_t nl_probe_hash = 0;
  size_t nl_pos = 0;

  std::vector<JoinHashIndex> shards;
  std::optional<SpillFile::RowReader> spill_reader;
  std::vector<PositionedRow> spill_cache;
  std::vector<std::vector<PositionedRow>> stripe_outputs;
  std::vector<std::vector<PositionedRow>> part_outputs;
  struct OutputSpill {
    bool active{false};
    SpillFile file;
    std::optional<SpillFile::RowReader> reader;
    bool eof{false};
  } output_spill;
  std::vector<LinearKey> linear_keys;
  std::string nl_probe_bytes;
  std::string scratch;

  Status spill_error{Status::kSuccess};
  Side left;
  Side right;

  struct HybridStream {
    bool active = false;
    std::vector<SpillFile> left_spills;
    std::vector<SpillFile> right_spills;
    size_t part_idx = 0;
    size_t cur_part = 0;
    std::optional<SpillFile::RowReader> left_reader;
    bool left_eof = false;
    std::optional<SpillFile::RowReader> right_reader;
    std::optional<Row> stashed_right;
    bool right_eof = true;
    std::vector<PositionedRow> cur_left;
    std::vector<Row> cur_right;
    SideIndex cur_right_index;
    size_t left_cursor = 0;
    size_t match_entry = JoinHashIndex::kNil;
    QueryMemoryCharge resident_charge;
  } hybrid;

  uint32_t shard_bits = 0;
  JoinHashIndex::KeyMode key_mode = JoinHashIndex::KeyMode::kBytes;
  ValueType int_mode_type = ValueType::kInt64;
  bool left_builds = false;
  bool have_probe_row = false;
  // Adaptive small-build state: the probe runs as a nested loop over
  // `linear_keys` (the pre-encoded build keys) while the outer row count is
  // within HashJoin::kNestedLoopProbeLimit; beyond that the hash shards are
  // built and the remaining probe rows take the indexed path.
  bool defer_build = false;
  bool nl_row_active = false;
  bool nl_row_matched = false;
  bool nl_probe_valid = false;
  bool nl_probe_null = false;

  struct FallbackFilter {
    std::shared_ptr<const RuntimeFilterGroup> group;
    std::vector<slot_t> cols;
    std::vector<ValueType> types;
    bool is_composite{false};
    bool rejects_all{false};
  };

  // `fallback_filters` holds any dynamic join filters that the probe child
  // could not accept for scan-level pushdown. Scans apply pushed filters
  // themselves before row decode; Consume applies only unpushed filters so a
  // row is never tested against the same filter twice.
  static void Consume(
      ExecutorBase* child, const std::vector<slot_t>& cols, Side* side,
      const std::vector<FallbackFilter>& fallback_filters = {}) {
    DataChunk batch;
    std::atomic<size_t> filtered{0};
    std::atomic<size_t> filtered_null{0};
    const bool apply_filter = !fallback_filters.empty();
    std::string tuple_buf;
    bool stopped = false;
    size_t row_iter = 0;
    while (!stopped && child->NextBatch(&batch) != 0) {
      for (size_t i = 0; i < batch.Size(); ++i) {
        if ((row_iter++ & 4095U) == 0) {
          if (const Status ts = Transaction::CheckThreadStatementTimeout();
              ts != Status::kSuccess) {
            side->child_status = ts;
            return;
          }
        }
        Row row = batch.RowAt(i);
        const RowPosition position = batch.PositionAt(i);
        ++side->seen_rows;
        for (const slot_t col : cols) {
          side->has_null_key = side->has_null_key || row[col].IsNull();
        }
        if (apply_filter) {
          bool rejected = false;
          bool rejected_null = false;
          for (const FallbackFilter& f : fallback_filters) {
            if (!f.is_composite) {
              if (f.cols.empty() || f.cols[0] >= row.Count()) {
                continue;
              }
              const Value& value = row[f.cols[0]];
              // A NULL join key never matches an equi-join, and a value outside
              // the filter's comparison domain is never rejected.
              if (value.IsNull()) {
                rejected = true;
                rejected_null = true;
                break;
              }
              if (f.rejects_all) {
                rejected = true;
                break;
              }
              if (f.types[0] == ValueType::kVarChar) {
                if (value.type == ValueType::kVarChar && !value.IsInterval() &&
                    f.group->HasStringFilter() &&
                    f.group->RejectString(value.value.varchar_value)) {
                  rejected = true;
                  break;
                }
              } else if (f.types[0] == ValueType::kInt64 ||
                         f.types[0] == ValueType::kDate) {
                if (value.type == f.types[0] && !value.IsUnsigned() &&
                    f.group->Reject(value.value.int_value)) {
                  rejected = true;
                  break;
                }
              }
            } else {
              bool any_null = false;
              bool domain_ok = true;
              tuple_buf.clear();
              for (size_t ki = 0; ki < f.cols.size(); ++ki) {
                if (f.cols[ki] >= row.Count()) {
                  domain_ok = false;
                  break;
                }
                const Value& value = row[f.cols[ki]];
                if (value.IsNull()) {
                  any_null = true;
                  break;
                }
                if (value.IsUnsigned()) {
                  domain_ok = false;
                  break;
                }
                if ((f.types[ki] == ValueType::kInt64 ||
                     f.types[ki] == ValueType::kDate) &&
                    value.type == f.types[ki]) {
                  AppendTupleKeyInt64(&tuple_buf, value.value.int_value);
                } else if (f.types[ki] == ValueType::kVarChar &&
                           value.type == ValueType::kVarChar &&
                           !value.IsInterval()) {
                  AppendTupleKeyString(&tuple_buf, value.value.varchar_value,
                                       /*case_insensitive=*/true);
                } else {
                  domain_ok = false;
                  break;
                }
              }
              if (any_null) {
                rejected = true;
                rejected_null = true;
                break;
              }
              if (f.rejects_all || (domain_ok && f.group->HasStringFilter() &&
                                    f.group->RejectString(tuple_buf))) {
                rejected = true;
                break;
              }
            }
          }
          if (rejected) {
            ++filtered;
            if (rejected_null) {
              ++filtered_null;
            }
            continue;
          }
        }
        if (!side->Accumulate(std::move(row), position, cols)) {
          stopped = true;
          break;
        }
      }
    }
    if (side->child_status == Status::kSuccess) {
      side->child_status = child->GetStatus();
    }
    if (side->child_status == Status::kSuccess &&
        side->spill_error == Status::kSuccess && side->Spilled()) {
      if (const Status st_fin = side->FinishSpills();
          st_fin != Status::kSuccess) {
        side->spill_error = st_fin;
      }
    }
    if (filtered.load() != 0) {
      side->filtered_rows += filtered.load();
      side->filtered_null_rows += filtered_null.load();
    }
  }
};

// The int64/date fast path is decided from the RESIDENT rows only.  Spilling
// moves rows out of `Side::rows` into partitions, so a mixed-type key column
// (e.g. UNION-produced INT64 plus VARCHAR values) can leave a resident-only
// int mode behind: KeyOf() then rejects the spilled values, they never enter
// the partition's build index, and existence-only joins silently report "no
// match".  Byte encoding handles every value type, so force it for the whole
// join whenever a side spilled instead of resurrecting the invalid mode on a
// per-partition rebuild.
template <typename LSide, typename RSide>
// NOLINTNEXTLINE(misc-use-anonymous-namespace) static internal linkage is
// intentional
static std::optional<ValueType>
JoinIntModeAvoidingSpillLoss(  // NOLINT(misc-use-anonymous-namespace)
    const LSide& left, const RSide& right, const std::vector<slot_t>& left_cols,
    const std::vector<slot_t>& right_cols) {
  if (left.Spilled() || right.Spilled()) {
    return std::nullopt;
  }
  return JoinIntModeType(left.rows, left_cols, right.rows, right_cols);
}

HashJoin::HashJoin(Executor left, std::vector<slot_t> left_cols, Executor right,
                   std::vector<slot_t> right_cols, size_t worker_count,
                   size_t hybrid_partitions)
    : HashJoin(std::move(left), std::move(left_cols), std::move(right),
               std::move(right_cols), HashJoinMode::kInMemory, worker_count,
               hybrid_partitions) {}

HashJoin::HashJoin(Executor left, std::vector<slot_t> left_cols, Executor right,
                   std::vector<slot_t> right_cols, HashJoinMode mode,
                   size_t worker_count, size_t hybrid_partitions)
    : HashJoin(std::move(left), std::move(left_cols), std::move(right),
               std::move(right_cols), mode, JoinKind::kInner, worker_count, 0,
               0, hybrid_partitions) {}

HashJoin::HashJoin(Executor left, std::vector<slot_t> left_cols, Executor right,
                   std::vector<slot_t> right_cols, HashJoinMode mode,
                   JoinKind kind, size_t worker_count, size_t right_width,
                   size_t left_width, size_t hybrid_partitions)
    : left_(std::move(left)),
      left_cols_(std::move(left_cols)),
      right_(std::move(right)),
      right_cols_(std::move(right_cols)),
      mode_(mode),
      kind_(kind),
      right_width_(right_width),
      left_width_(left_width),
      worker_count_(std::max<size_t>(1, worker_count)),
      hybrid_partitions_(hybrid_partitions) {}

HashJoin::~HashJoin() = default;

std::atomic<size_t> HashJoin::semi_reduction_max_domain_keys_{size_t{1} << 20};

void HashJoin::SetSemiReductionMaxDomainKeysForTest(size_t keys) {
  semi_reduction_max_domain_keys_.store(keys, std::memory_order_relaxed);
}

size_t HashJoin::SemiReductionMaxDomainKeysForTest() {
  return semi_reduction_max_domain_keys_.load(std::memory_order_relaxed);
}

bool HashJoin::MaterializeOrThrow() {
  if (materialize_failed_) {
    return FailWith(materialize_error_);
  }
  const Status st = Materialize();
  if (st != Status::kSuccess) {
    materialize_failed_ = true;
    materialize_error_ = st;
    return FailWith(st);
  }
  return true;
}

size_t HashJoin::NextBatch(DataChunk* destination, size_t max_rows) try {
  destination->Reset();
  if (!ok()) {
    return 0;
  }
  if (materialize_failed_) {
    FailWith(materialize_error_);
    return 0;
  }
  if (!materialized_) {
    if (!MaterializeOrThrow()) {
      return 0;
    }
  }
  if (state_ && state_->spill_error != Status::kSuccess) {
    FailWith(state_->spill_error);
    return 0;
  }
  Row row;
  RowPosition position;
  if (pipelined_) {
    size_t emit_iter = 0;
    while (destination->Size() < max_rows) {
      if ((emit_iter++ & 4095U) == 0) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          destination->Reset();
          materialize_failed_ = true;
          materialize_error_ = ts;
          FailWith(ts);
          return 0;
        }
      }
      if (!EmitNextMatch(&row, &position)) {
        break;
      }
      if (residual_predicate_) {
        StatusOr<Value> pass =
            residual_predicate_->TryEvaluate(row, residual_schema_);
        if (!pass.HasValue()) {
          destination->Reset();
          materialize_failed_ = true;
          materialize_error_ = pass.GetStatus();
          FailWith(materialize_error_);
          return 0;
        }
        if (pass.Value().IsNull() || !pass.Value().Truthy()) {
          if (join_matches_ > 0) {
            --join_matches_;
          }
          continue;
        }
      }
      destination->Append(row, position);
    }
    if (!ok() || (state_ && state_->spill_error != Status::kSuccess)) {
      destination->Reset();
      if (ok()) {
        FailWith(state_->spill_error);
      }
      return 0;
    }
    return destination->Size();
  }
  if (state_ && state_->output_spill.active) {
    auto& osp = state_->output_spill;
    if (osp.eof) {
      return 0;
    }
    if (!osp.reader.has_value()) {
      StatusOr<SpillFile::RowReader> opened = osp.file.OpenPositionedReader();
      if (!opened.HasValue()) {
        destination->Reset();
        materialize_failed_ = true;
        materialize_error_ = opened.GetStatus();
        FailWith(materialize_error_);
        return 0;
      }
      osp.reader = opened.MoveValue();
    }
    bool has_row = false;
    size_t emit_iter = 0;
    while (destination->Size() < max_rows) {
      if ((emit_iter++ & 4095U) == 0) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          destination->Reset();
          materialize_failed_ = true;
          materialize_error_ = ts;
          FailWith(ts);
          return 0;
        }
      }
      const Status st = osp.reader->NextPositioned(&row, &position, &has_row);
      if (st != Status::kSuccess) {
        destination->Reset();
        materialize_failed_ = true;
        materialize_error_ = st;
        FailWith(st);
        return 0;
      }
      if (!has_row) {
        osp.eof = true;
        break;
      }
      destination->Append(std::move(row), position);
    }
    return destination->Size();
  }
  size_t emit_iter = 0;
  while (output_offset_ < output_.size() && destination->Size() < max_rows) {
    if ((emit_iter++ & 4095U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        destination->Reset();
        materialize_failed_ = true;
        materialize_error_ = ts;
        FailWith(ts);
        return 0;
      }
    }
    destination->Append(output_[output_offset_].first,
                        output_[output_offset_].second);
    ++output_offset_;
  }
  return destination->Size();
} catch (const std::exception& error) {
  destination->Reset();
  materialize_failed_ = true;
  materialize_error_ = StatusError(StatusCode::kRuntimeError, error.what());
  FailWith(materialize_error_);
  return 0;
} catch (...) {
  destination->Reset();
  materialize_failed_ = true;
  materialize_error_ =
      StatusError(StatusCode::kRuntimeError, "hash join worker failed");
  FailWith(materialize_error_);
  return 0;
}

Status HashJoin::Materialize() {
  output_.clear();
  output_offset_ = 0;
  if (kind_ == JoinKind::kLeftOuter || kind_ == JoinKind::kRightOuter ||
      kind_ == JoinKind::kFullOuter) {
    RETURN_IF_FAIL(MaterializeOuter());
    pipelined_ = false;
    materialized_ = true;
    return Status::kSuccess;
  }
  if (kind_ == JoinKind::kSingle) {
    RETURN_IF_FAIL(MaterializeSingle());
    pipelined_ = false;
    materialized_ = true;
    return Status::kSuccess;
  }
  if (kind_ == JoinKind::kMark) {
    RETURN_IF_FAIL(MaterializeMarkJoin());
    pipelined_ = false;
    materialized_ = true;
    return Status::kSuccess;
  }
  if (kind_ != JoinKind::kInner) {
    // Hash semi reduction: an existence-only join may shrink its hash build
    // (Phase 2 "Hash Semi Reduction"). Inner / outer / mark / single kinds are
    // not existence-only -- they emit or null-pad build columns -- so they keep
    // the unrestricted intake no matter what the plan asked for.
    const bool existence_only =
        semi_reduction_ && !residual_predicate_ &&
        (kind_ == JoinKind::kSemi || kind_ == JoinKind::kAnti ||
         (kind_ == JoinKind::kNullAwareAnti && left_cols_.size() == 1));
    if (existence_only) {
      RETURN_IF_FAIL(MaterializeSemiAntiReduced());
    } else {
      RETURN_IF_FAIL(MaterializeSemiAnti());
    }
    pipelined_ = false;
    materialized_ = true;
    return Status::kSuccess;
  }
  if (mode_ == HashJoinMode::kHybrid) {
    RETURN_IF_FAIL(MaterializeHybrid());
    pipelined_ = true;
  } else {
    // Ignoring the status here left a half-built JoinState (probe_rows ==
    // nullptr) behind: the pipelined probe then dereferenced it and crashed
    // instead of surfacing the intake/spill error (sql_oracle_fuzz find).
    RETURN_IF_FAIL(MaterializeInMemory());
    pipelined_ = true;
  }
  materialized_ = true;

  return Status::kSuccess;
}

Status HashJoin::MaterializeSingle() {
  state_ = std::make_unique<JoinState>();
  JoinState& s = *state_;
  RETURN_IF_FAIL(IntakeBothSides());
  auto append_output = [&](Row row, RowPosition pos) -> Status {
    if (s.output_spill.active) {
      return s.output_spill.file.Append(row, pos);
    }
    if (output_charge_.TryAdd(EstimateRowBytes(row))) {
      output_.emplace_back(std::move(row), pos);
      return Status::kSuccess;
    }
    s.output_spill.active = true;
    size_t flush_iter = 0;
    for (const PositionedRow& item : output_) {
      if ((flush_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      RETURN_IF_FAIL(s.output_spill.file.Append(item.first, item.second));
    }
    decltype(output_){}.swap(output_);
    output_charge_.ReleaseAll();
    return s.output_spill.file.Append(row, pos);
  };
  Row combined_scratch;
  const auto pair_passes = [&](const PositionedRow& left,
                               const PositionedRow& right) -> StatusOr<bool> {
    if (!residual_predicate_) {
      return true;
    }
    combined_scratch.values_.clear();
    combined_scratch.values_.reserve(left.first.values_.size() +
                                     right.first.values_.size());
    combined_scratch.values_.insert(combined_scratch.values_.end(),
                                    left.first.values_.begin(),
                                    left.first.values_.end());
    combined_scratch.values_.insert(combined_scratch.values_.end(),
                                    right.first.values_.begin(),
                                    right.first.values_.end());
    StatusOr<Value> value =
        residual_predicate_->TryEvaluate(combined_scratch, residual_schema_);
    if (!value.HasValue()) {
      return value.GetStatus();
    }
    return !value.Value().IsNull() && value.Value().Truthy();
  };
  std::string scratch;

  if (s.left.Spilled() || s.right.Spilled()) {
    if (right_width_ == 0 && !s.right.rows.empty()) {
      right_width_ = s.right.rows.front().first.Count();
    }
    if (!s.left.Spilled()) {
      s.left.Flush(left_cols_);
      RETURN_IF_FAIL(s.left.spill_error);
      for (SpillFile& part : s.left.spills) {
        RETURN_IF_FAIL(part.FinishWriting());
      }
    } else {
      s.left.charge.ReleaseAll();
    }
    if (!s.right.Spilled()) {
      s.right.Flush(right_cols_);
      RETURN_IF_FAIL(s.right.spill_error);
      for (SpillFile& part : s.right.spills) {
        RETURN_IF_FAIL(part.FinishWriting());
      }
    } else {
      s.right.charge.ReleaseAll();
    }
    bool left_any = false;
    bool right_any = false;
    for (size_t p = 0; p < kReactiveSpillPartitions; ++p) {
      left_any = left_any || !s.left.spills[p].Empty();
      right_any = right_any || !s.right.spills[p].Empty();
      if (right_width_ == 0 && !s.right.spills[p].Empty()) {
        ASSIGN_OR_RETURN(SpillFile::RowReader, reader,
                         s.right.spills[p].OpenPositionedReader());
        Row first;
        RowPosition pos;
        bool has_row = false;
        RETURN_IF_FAIL(reader.NextPositioned(&first, &pos, &has_row));
        if (has_row) {
          right_width_ = first.Count();
        }
      }
    }
    if (right_width_ == 0 && !right_any && left_any) {
      return StatusError(StatusCode::kInvalidArgument,
                         "SingleJoin requires the empty right input width");
    }
    for (size_t p = 0; p < kReactiveSpillPartitions; ++p) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      if (s.left.spills[p].Empty()) {
        continue;
      }
      if (s.right.spills[p].Empty()) {
        const Row pad(std::vector<Value>(right_width_, Value()));
        Status cb_st = Status::kSuccess;
        size_t iter = 0;
        RETURN_IF_FAIL(s.left.spills[p].ForEachPositioned([&](Row& row,
                                                              RowPosition pos) {
          if (cb_st != Status::kSuccess) {
            return;
          }
          if ((iter++ & 4095U) == 0) {
            if (const Status ts = Transaction::CheckThreadStatementTimeout();
                ts != Status::kSuccess) {
              cb_st = ts;
              return;
            }
          }
          cb_st = append_output(row + pad, pos);
        }));
        RETURN_IF_FAIL(cb_st);
        continue;
      }
      std::vector<PositionedRow> right_part;
      QueryMemoryCharge part_right_charge;
      {
        ASSIGN_OR_RETURN(SpillFile::RowReader, rr,
                         s.right.spills[p].OpenPositionedReader());
        Row r;
        RowPosition rpos;
        bool has_r = false;
        size_t r_iter = 0;
        while (true) {
          if ((r_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          RETURN_IF_FAIL(rr.NextPositioned(&r, &rpos, &has_r));
          if (!has_r) {
            break;
          }
          if (!part_right_charge.TryAdd(EstimateRowBytes(r))) {
            return StatusError(
                StatusCode::kMemoryLimitExceeded,
                "SingleJoin spilled partition exceeds query memory budget");
          }
          right_part.emplace_back(std::move(r), rpos);
        }
      }
      Status build_st = Status::kSuccess;
      const SideIndex build = BuildSideIndex(
          right_part, right_cols_, std::nullopt, NullSafeArg(), &build_st);
      RETURN_IF_FAIL(build_st);
      ASSIGN_OR_RETURN(SpillFile::RowReader, lr,
                       s.left.spills[p].OpenPositionedReader());
      Row left_row;
      RowPosition left_pos;
      bool has_left = false;
      size_t probe_iter = 0;
      size_t chain_iter = 0;
      while (true) {
        if ((probe_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        RETURN_IF_FAIL(lr.NextPositioned(&left_row, &left_pos, &has_left));
        if (!has_left) {
          break;
        }
        const PositionedRow left{std::move(left_row), left_pos};
        const KeyRef key = KeyOf(left.first, left_cols_, build.mode,
                                 build.int_type, &scratch, NullSafeArg());
        const size_t first =
            key.valid ? build.index.Find(key.hash, key.int_key, key.byte_key)
                      : JoinHashIndex::kNil;
        if (first == JoinHashIndex::kNil) {
          RETURN_IF_FAIL(append_output(
              left.first + Row(std::vector<Value>(right_width_)), left.second));
          continue;
        }
        size_t match_count = 0;
        size_t matched_right_index = 0;
        for (size_t entry = first; entry != JoinHashIndex::kNil;
             entry = build.index.ChainNext(entry)) {
          if ((chain_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          const size_t right_index = build.index.RowIndex(entry);
          StatusOr<bool> passes = pair_passes(left, right_part[right_index]);
          if (!passes.HasValue()) {
            return passes.GetStatus();
          }
          if (!passes.Value()) {
            continue;
          }
          matched_right_index = right_index;
          ++match_count;
          if (match_count > 1) {
            return StatusError(StatusCode::kInvalidArgument,
                               "SingleJoin subquery returned more than 1 row");
          }
        }
        if (match_count == 0) {
          RETURN_IF_FAIL(append_output(
              left.first + Row(std::vector<Value>(right_width_)), left.second));
          continue;
        }
        RETURN_IF_FAIL(append_output(
            left.first + right_part[matched_right_index].first, left.second));
      }
    }
    if (s.output_spill.active) {
      RETURN_IF_FAIL(s.output_spill.file.FinishWriting());
    }
    return Status::kSuccess;
  }

  const std::vector<PositionedRow>& left_rows = s.left.rows;
  const std::vector<PositionedRow>& right_rows = s.right.rows;
  if (right_width_ == 0 && !right_rows.empty()) {
    right_width_ = right_rows.front().first.Count();
  }
  if (right_width_ == 0 && right_rows.empty() && !left_rows.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SingleJoin requires the empty right input width");
  }

  const std::optional<ValueType> int_mode =
      JoinIntModeType(left_rows, left_cols_, right_rows, right_cols_);
  Status build_st = Status::kSuccess;
  const SideIndex build = BuildSideIndex(right_rows, right_cols_, int_mode,
                                         NullSafeArg(), &build_st);
  RETURN_IF_FAIL(build_st);
  size_t probe_iter = 0;
  size_t chain_iter = 0;
  for (const auto& left : left_rows) {
    if ((probe_iter++ & 4095U) == 0) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    const KeyRef key = KeyOf(left.first, left_cols_, build.mode, build.int_type,
                             &scratch, NullSafeArg());
    const size_t first =
        key.valid ? build.index.Find(key.hash, key.int_key, key.byte_key)
                  : JoinHashIndex::kNil;
    if (first == JoinHashIndex::kNil) {
      RETURN_IF_FAIL(append_output(
          left.first + Row(std::vector<Value>(right_width_)), left.second));
      continue;
    }
    size_t match_count = 0;
    size_t matched_right_index = 0;
    for (size_t entry = first; entry != JoinHashIndex::kNil;
         entry = build.index.ChainNext(entry)) {
      if ((chain_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      const size_t right_index = build.index.RowIndex(entry);
      StatusOr<bool> passes = pair_passes(left, right_rows[right_index]);
      if (!passes.HasValue()) {
        return passes.GetStatus();
      }
      if (!passes.Value()) {
        continue;
      }
      matched_right_index = right_index;
      ++match_count;
      if (match_count > 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SingleJoin subquery returned more than 1 row");
      }
    }
    if (match_count == 0) {
      RETURN_IF_FAIL(append_output(
          left.first + Row(std::vector<Value>(right_width_)), left.second));
      continue;
    }
    RETURN_IF_FAIL(append_output(
        left.first + right_rows[matched_right_index].first, left.second));
  }
  if (s.output_spill.active) {
    RETURN_IF_FAIL(s.output_spill.file.FinishWriting());
  }
  return Status::kSuccess;
}

Status HashJoin::MaterializeMarkJoin() {
  state_ = std::make_unique<JoinState>();
  JoinState& s = *state_;
  RETURN_IF_FAIL(IntakeBothSides());
  s.left.charge.ReleaseAll();
  s.right.charge.ReleaseAll();

  std::string scratch;
  const std::optional<ValueType> int_mode =
      JoinIntModeAvoidingSpillLoss(s.left, s.right, left_cols_, right_cols_);
  const auto emit_row = [&](const Row& row, const RowPosition& pos) -> Status {
    if (s.output_spill.active) {
      return s.output_spill.file.Append(row, pos);
    }
    if (output_charge_.TryAdd(EstimateRowBytes(row))) {
      output_.emplace_back(row, pos);
      return Status::kSuccess;
    }
    s.output_spill.active = true;
    size_t flush_iter = 0;
    for (const PositionedRow& item : output_) {
      if ((flush_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      RETURN_IF_FAIL(s.output_spill.file.Append(item.first, item.second));
    }
    decltype(output_){}.swap(output_);
    output_charge_.ReleaseAll();
    return s.output_spill.file.Append(row, pos);
  };

  Row combined_scratch;
  const auto pair_passes = [&](const PositionedRow& left,
                               const PositionedRow& right) -> StatusOr<bool> {
    if (!residual_predicate_) {
      return true;
    }
    combined_scratch.values_.clear();
    combined_scratch.values_.reserve(left.first.values_.size() +
                                     right.first.values_.size());
    combined_scratch.values_.insert(combined_scratch.values_.end(),
                                    left.first.values_.begin(),
                                    left.first.values_.end());
    combined_scratch.values_.insert(combined_scratch.values_.end(),
                                    right.first.values_.begin(),
                                    right.first.values_.end());
    StatusOr<Value> value =
        residual_predicate_->TryEvaluate(combined_scratch, residual_schema_);
    if (!value.HasValue()) {
      return value.GetStatus();
    }
    return !value.Value().IsNull() && value.Value().Truthy();
  };

  const auto probe_lookup =
      [&](const PositionedRow& probe, const SideIndex& build,
          const std::vector<PositionedRow>& build_rows) -> StatusOr<int> {
    const KeyRef k = KeyOf(probe.first, left_cols_, build.mode, build.int_type,
                           &scratch, NullSafeArg());
    if (!k.valid) {
      return k.has_null ? -1 : 0;
    }
    const size_t first = build.index.Find(k.hash, k.int_key, k.byte_key);
    if (first == JoinHashIndex::kNil) {
      return 0;
    }
    if (!residual_predicate_) {
      return 1;
    }
    size_t chain_iter = 0;
    for (size_t entry = first; entry != JoinHashIndex::kNil;
         entry = build.index.ChainNext(entry)) {
      if ((chain_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      ASSIGN_OR_RETURN(
          bool, passes,
          pair_passes(probe, build_rows[build.index.RowIndex(entry)]));
      if (passes) {
        return 1;
      }
    }
    return 0;
  };

  size_t build_total = s.right.rows.size();
  for (const SpillFile& part : s.right.spills) {
    build_total += part.Count();
  }

  if (!s.right.Spilled()) {
    Status build_st = Status::kSuccess;
    const SideIndex build = BuildSideIndex(s.right.rows, right_cols_, int_mode,
                                           NullSafeArg(), &build_st);
    RETURN_IF_FAIL(build_st);
    const auto process_probe_rows =
        [&](const std::vector<PositionedRow>& rows) -> Status {
      size_t probe_iter = 0;
      for (const PositionedRow& probe : rows) {
        if ((probe_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        ASSIGN_OR_RETURN(int, match, probe_lookup(probe, build, s.right.rows));
        Value marker;
        if (match == 1) {
          marker = Value(true);
        } else if (match == 0) {
          if (s.right.has_null_key) {
            marker = Value();
          } else {
            marker = Value(false);
          }
        } else {
          if (build_total == 0) {
            marker = Value(false);
          } else {
            marker = Value();
          }
        }
        RETURN_IF_FAIL(emit_row(probe.first + Row({marker}), probe.second));
      }
      return Status::kSuccess;
    };

    if (!s.left.Spilled()) {
      RETURN_IF_FAIL(process_probe_rows(s.left.rows));
    } else {
      for (SpillFile& part : s.left.spills) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        RETURN_IF_FAIL(ForEachPositionedBatch(part, process_probe_rows));
      }
    }
    if (s.output_spill.active) {
      RETURN_IF_FAIL(s.output_spill.file.FinishWriting());
    }
    return Status::kSuccess;
  }

  const auto process_probe_spilled =
      [&](const std::vector<PositionedRow>& rows) -> Status {
    std::vector<int> match_state(rows.size(), 0);
    std::string scratch_key;
    for (size_t i = 0; i < rows.size(); ++i) {
      if ((i & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      const KeyRef k =
          KeyOf(rows[i].first, left_cols_, JoinHashIndex::KeyMode::kBytes,
                ValueType::kInt64, &scratch_key, NullSafeArg());
      if (!k.valid && k.has_null) {
        match_state[i] = -1;
      }
    }

    Status prep_st = Status::kSuccess;
    const std::optional<PreparedProbeKeys> probe_keys =
        residual_predicate_ ? std::nullopt
                            : TryPrepareProbeKeys(rows, left_cols_, int_mode,
                                                  NullSafeArg(), &prep_st);
    RETURN_IF_FAIL(prep_st);
    for (size_t p = 0; p < kReactiveSpillPartitions; ++p) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      std::vector<PositionedRow> right_part;
      RETURN_IF_FAIL(
          ReadPositionedRowsFromSpill(s.right.spills[p], &right_part));
      if (right_part.empty()) {
        continue;
      }
      Status part_build_st = Status::kSuccess;
      const SideIndex build = BuildSideIndex(right_part, right_cols_, int_mode,
                                             NullSafeArg(), &part_build_st);
      RETURN_IF_FAIL(part_build_st);
      for (size_t i = 0; i < rows.size(); ++i) {
        if ((i & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        if (match_state[i] == 1 || match_state[i] == -1) {
          continue;
        }
        int found = 0;
        if (residual_predicate_) {
          ASSIGN_OR_RETURN(int, match,
                           probe_lookup(rows[i], build, right_part));
          found = match;
        } else {
          found = probe_keys.has_value()
                      ? probe_keys->Lookup(build, i)
                      : LookupProbeRow(build, rows[i].first, left_cols_,
                                       int_mode, NullSafeArg(), &scratch_key);
        }
        if (found == 1) {
          match_state[i] = 1;
        }
      }
    }

    for (size_t i = 0; i < rows.size(); ++i) {
      if ((i & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      Value marker;
      if (match_state[i] == 1) {
        marker = Value(true);
      } else if (match_state[i] == 0) {
        if (s.right.has_null_key) {
          marker = Value();
        } else {
          marker = Value(false);
        }
      } else {
        if (build_total == 0) {
          marker = Value(false);
        } else {
          marker = Value();
        }
      }
      RETURN_IF_FAIL(emit_row(rows[i].first + Row({marker}), rows[i].second));
    }
    return Status::kSuccess;
  };

  if (!s.left.Spilled()) {
    RETURN_IF_FAIL(process_probe_spilled(s.left.rows));
  } else {
    for (SpillFile& part : s.left.spills) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      RETURN_IF_FAIL(ForEachPositionedBatch(part, process_probe_spilled));
    }
  }
  if (s.output_spill.active) {
    RETURN_IF_FAIL(s.output_spill.file.FinishWriting());
  }

  return Status::kSuccess;
}

Status HashJoin::MaterializeOuter() {
  state_ = std::make_unique<JoinState>();
  JoinState& s = *state_;
  RETURN_IF_FAIL(IntakeBothSides());
  auto append_output = [&](Row row, RowPosition pos) -> Status {
    if (s.output_spill.active) {
      return s.output_spill.file.Append(row, pos);
    }
    if (output_charge_.TryAdd(EstimateRowBytes(row))) {
      output_.emplace_back(std::move(row), pos);
      return Status::kSuccess;
    }
    s.output_spill.active = true;
    size_t flush_iter = 0;
    for (const PositionedRow& item : output_) {
      if ((flush_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      RETURN_IF_FAIL(s.output_spill.file.Append(item.first, item.second));
    }
    decltype(output_){}.swap(output_);
    output_charge_.ReleaseAll();
    return s.output_spill.file.Append(row, pos);
  };

  const bool preserve_left = kind_ != JoinKind::kRightOuter;
  const bool preserve_right = kind_ != JoinKind::kLeftOuter;
  Row combined_scratch;
  const auto pair_passes = [&](const PositionedRow& left,
                               const PositionedRow& right) -> StatusOr<bool> {
    if (!residual_predicate_) {
      return true;
    }
    combined_scratch.values_.clear();
    combined_scratch.values_.reserve(left.first.values_.size() +
                                     right.first.values_.size());
    combined_scratch.values_.insert(combined_scratch.values_.end(),
                                    left.first.values_.begin(),
                                    left.first.values_.end());
    combined_scratch.values_.insert(combined_scratch.values_.end(),
                                    right.first.values_.begin(),
                                    right.first.values_.end());
    StatusOr<Value> value =
        residual_predicate_->TryEvaluate(combined_scratch, residual_schema_);
    if (!value.HasValue()) {
      return value.GetStatus();
    }
    return !value.Value().IsNull() && value.Value().Truthy();
  };
  std::string scratch;

  if (!s.left.Spilled() && !s.right.Spilled()) {
    const std::vector<PositionedRow>& left_rows = s.left.rows;
    const std::vector<PositionedRow>& right_rows = s.right.rows;
    if (right_width_ == 0 && !right_rows.empty()) {
      right_width_ = right_rows.front().first.values_.size();
    }
    if (left_width_ == 0 && !left_rows.empty()) {
      left_width_ = left_rows.front().first.values_.size();
    }
    if ((preserve_left && !left_rows.empty() && right_rows.empty() &&
         right_width_ == 0) ||
        (preserve_right && !right_rows.empty() && left_rows.empty() &&
         left_width_ == 0)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "outer join requires the empty input width");
    }
    std::vector<bool> matched_right(right_rows.size(), false);
    const std::optional<ValueType> int_mode =
        JoinIntModeType(left_rows, left_cols_, right_rows, right_cols_);
    if (preserve_left) {
      Status build_st = Status::kSuccess;
      const SideIndex build = BuildSideIndex(right_rows, right_cols_, int_mode,
                                             NullSafeArg(), &build_st);
      RETURN_IF_FAIL(build_st);
      size_t probe_iter = 0;
      size_t chain_iter = 0;
      for (const auto& left : left_rows) {
        if ((probe_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        const KeyRef key = KeyOf(left.first, left_cols_, build.mode,
                                 build.int_type, &scratch, NullSafeArg());
        const size_t first =
            key.valid ? build.index.Find(key.hash, key.int_key, key.byte_key)
                      : JoinHashIndex::kNil;
        bool left_matched = false;
        if (first == JoinHashIndex::kNil) {
          RETURN_IF_FAIL(append_output(
              left.first + Row(std::vector<Value>(right_width_)), left.second));
          continue;
        }
        for (size_t entry = first; entry != JoinHashIndex::kNil;
             entry = build.index.ChainNext(entry)) {
          if ((chain_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          const size_t right_index = build.index.RowIndex(entry);
          StatusOr<bool> passes = pair_passes(left, right_rows[right_index]);
          if (!passes.HasValue()) {
            return passes.GetStatus();
          }
          if (!passes.Value()) {
            continue;
          }
          left_matched = true;
          matched_right[right_index] = true;
          RETURN_IF_FAIL(append_output(
              left.first + right_rows[right_index].first, left.second));
        }
        if (!left_matched) {
          RETURN_IF_FAIL(append_output(
              left.first + Row(std::vector<Value>(right_width_)), left.second));
        }
      }
    } else {
      Status build_st = Status::kSuccess;
      const SideIndex build = BuildSideIndex(left_rows, left_cols_, int_mode,
                                             NullSafeArg(), &build_st);
      RETURN_IF_FAIL(build_st);
      size_t chain_iter = 0;
      for (size_t right_index = 0; right_index < right_rows.size();
           ++right_index) {
        if ((right_index & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        const PositionedRow& right = right_rows[right_index];
        const KeyRef key = KeyOf(right.first, right_cols_, build.mode,
                                 build.int_type, &scratch, NullSafeArg());
        const size_t first =
            key.valid ? build.index.Find(key.hash, key.int_key, key.byte_key)
                      : JoinHashIndex::kNil;
        if (first == JoinHashIndex::kNil) {
          continue;
        }
        for (size_t entry = first; entry != JoinHashIndex::kNil;
             entry = build.index.ChainNext(entry)) {
          if ((chain_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          const PositionedRow& left = left_rows[build.index.RowIndex(entry)];
          StatusOr<bool> passes = pair_passes(left, right);
          if (!passes.HasValue()) {
            return passes.GetStatus();
          }
          if (!passes.Value()) {
            continue;
          }
          matched_right[right_index] = true;
          RETURN_IF_FAIL(append_output(left.first + right.first, left.second));
        }
      }
    }
    if (preserve_right) {
      for (size_t right_index = 0; right_index < right_rows.size();
           ++right_index) {
        if ((right_index & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        if (matched_right[right_index]) {
          continue;
        }
        RETURN_IF_FAIL(append_output(Row(std::vector<Value>(left_width_)) +
                                         right_rows[right_index].first,
                                     right_rows[right_index].second));
      }
    }
    if (s.output_spill.active) {
      RETURN_IF_FAIL(s.output_spill.file.FinishWriting());
    }
    return Status::kSuccess;
  }

  // Partitioned grace outer join: flush any resident side so both sides are
  // symmetrically partitioned on disk and release intake charges before opening
  // per-partition blocks.
  if (left_width_ == 0 && !s.left.rows.empty()) {
    left_width_ = s.left.rows.front().first.values_.size();
  }
  if (right_width_ == 0 && !s.right.rows.empty()) {
    right_width_ = s.right.rows.front().first.values_.size();
  }
  if (!s.left.Spilled()) {
    s.left.Flush(left_cols_);
    RETURN_IF_FAIL(s.left.spill_error);
    for (SpillFile& part : s.left.spills) {
      RETURN_IF_FAIL(part.FinishWriting());
    }
  } else {
    s.left.charge.ReleaseAll();
  }
  if (!s.right.Spilled()) {
    s.right.Flush(right_cols_);
    RETURN_IF_FAIL(s.right.spill_error);
    for (SpillFile& part : s.right.spills) {
      RETURN_IF_FAIL(part.FinishWriting());
    }
  } else {
    s.right.charge.ReleaseAll();
  }
  bool left_any = false;
  bool right_any = false;
  for (size_t p = 0; p < kReactiveSpillPartitions; ++p) {
    if (!s.left.spills[p].Empty()) {
      left_any = true;
      if (left_width_ == 0) {
        ASSIGN_OR_RETURN(SpillFile::RowReader, lr,
                         s.left.spills[p].OpenPositionedReader());
        Row first;
        RowPosition pos;
        bool has_row = false;
        RETURN_IF_FAIL(lr.NextPositioned(&first, &pos, &has_row));
        if (has_row) {
          left_width_ = first.values_.size();
        }
      }
    }
    if (!s.right.spills[p].Empty()) {
      right_any = true;
      if (right_width_ == 0) {
        ASSIGN_OR_RETURN(SpillFile::RowReader, rr,
                         s.right.spills[p].OpenPositionedReader());
        Row first;
        RowPosition pos;
        bool has_row = false;
        RETURN_IF_FAIL(rr.NextPositioned(&first, &pos, &has_row));
        if (has_row) {
          right_width_ = first.values_.size();
        }
      }
    }
  }
  if ((preserve_left && left_any && !right_any && right_width_ == 0) ||
      (preserve_right && right_any && !left_any && left_width_ == 0)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "outer join requires the empty input width");
  }

  for (size_t p = 0; p < kReactiveSpillPartitions; ++p) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    const bool left_empty = s.left.spills[p].Empty();
    const bool right_empty = s.right.spills[p].Empty();
    if (left_empty && right_empty) {
      continue;
    }
    if (right_empty) {
      if (preserve_left) {
        const Row pad(std::vector<Value>(right_width_, Value()));
        Status cb_st = Status::kSuccess;
        size_t iter = 0;
        RETURN_IF_FAIL(s.left.spills[p].ForEachPositioned([&](Row& row,
                                                              RowPosition pos) {
          if (cb_st != Status::kSuccess) {
            return;
          }
          if ((iter++ & 4095U) == 0) {
            if (const Status ts = Transaction::CheckThreadStatementTimeout();
                ts != Status::kSuccess) {
              cb_st = ts;
              return;
            }
          }
          cb_st = append_output(row + pad, pos);
        }));
        RETURN_IF_FAIL(cb_st);
      }
      continue;
    }
    if (left_empty) {
      if (preserve_right) {
        const Row pad(std::vector<Value>(left_width_, Value()));
        Status cb_st = Status::kSuccess;
        size_t iter = 0;
        RETURN_IF_FAIL(
            s.right.spills[p].ForEachPositioned([&](Row& row, RowPosition pos) {
              if (cb_st != Status::kSuccess) {
                return;
              }
              if ((iter++ & 4095U) == 0) {
                if (const Status ts =
                        Transaction::CheckThreadStatementTimeout();
                    ts != Status::kSuccess) {
                  cb_st = ts;
                  return;
                }
              }
              cb_st = append_output(pad + row, pos);
            }));
        RETURN_IF_FAIL(cb_st);
      }
      continue;
    }

    // Both sides non-empty in partition p. Read right side in blocks bounded by
    // QueryMemoryBudget::TryAdd; if the entire partition fits on the first
    // block use SideIndex, otherwise fall back to block-nested-loop over
    // blocks.
    ASSIGN_OR_RETURN(SpillFile::RowReader, rr,
                     s.right.spills[p].OpenPositionedReader());
    std::optional<PositionedRow> stashed_right;
    bool right_eof = false;
    auto read_right_block = [&](std::vector<PositionedRow>* block,
                                QueryMemoryCharge* block_charge) -> Status {
      block->clear();
      block_charge->ReleaseAll();
      size_t iter = 0;
      while (!right_eof) {
        if ((iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        PositionedRow item;
        if (stashed_right.has_value()) {
          item = std::move(*stashed_right);
          stashed_right.reset();
        } else {
          bool has_row = false;
          RETURN_IF_FAIL(
              rr.NextPositioned(&item.first, &item.second, &has_row));
          if (!has_row) {
            right_eof = true;
            break;
          }
        }
        if (!block_charge->TryAdd(EstimateRowBytes(item.first))) {
          if (block->empty()) {
            return StatusError(
                StatusCode::kMemoryLimitExceeded,
                "HashJoin outer partition row exceeds query memory budget");
          }
          stashed_right = std::move(item);
          break;
        }
        block->push_back(std::move(item));
      }
      return Status::kSuccess;
    };

    std::vector<PositionedRow> right_block;
    QueryMemoryCharge right_block_charge;
    RETURN_IF_FAIL(read_right_block(&right_block, &right_block_charge));
    if (right_eof && !right_block.empty()) {
      Status build_st = Status::kSuccess;
      const SideIndex build = BuildSideIndex(
          right_block, right_cols_, std::nullopt, NullSafeArg(), &build_st);
      RETURN_IF_FAIL(build_st);
      std::vector<bool> matched_right(right_block.size(), false);
      ASSIGN_OR_RETURN(SpillFile::RowReader, lr,
                       s.left.spills[p].OpenPositionedReader());
      Row left_row;
      RowPosition left_pos;
      bool has_left = false;
      size_t probe_iter = 0;
      size_t chain_iter = 0;
      while (true) {
        if ((probe_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        RETURN_IF_FAIL(lr.NextPositioned(&left_row, &left_pos, &has_left));
        if (!has_left) {
          break;
        }
        const PositionedRow left{std::move(left_row), left_pos};
        const KeyRef key = KeyOf(left.first, left_cols_, build.mode,
                                 build.int_type, &scratch, NullSafeArg());
        const size_t first =
            key.valid ? build.index.Find(key.hash, key.int_key, key.byte_key)
                      : JoinHashIndex::kNil;
        bool left_matched = false;
        if (first != JoinHashIndex::kNil) {
          for (size_t entry = first; entry != JoinHashIndex::kNil;
               entry = build.index.ChainNext(entry)) {
            if ((chain_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
            }
            const size_t right_index = build.index.RowIndex(entry);
            StatusOr<bool> passes = pair_passes(left, right_block[right_index]);
            if (!passes.HasValue()) {
              return passes.GetStatus();
            }
            if (!passes.Value()) {
              continue;
            }
            left_matched = true;
            matched_right[right_index] = true;
            RETURN_IF_FAIL(append_output(
                left.first + right_block[right_index].first, left.second));
          }
        }
        if (preserve_left && !left_matched) {
          RETURN_IF_FAIL(append_output(
              left.first + Row(std::vector<Value>(right_width_)), left.second));
        }
      }
      if (preserve_right) {
        for (size_t right_index = 0; right_index < right_block.size();
             ++right_index) {
          if ((right_index & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          if (!matched_right[right_index]) {
            RETURN_IF_FAIL(append_output(Row(std::vector<Value>(left_width_)) +
                                             right_block[right_index].first,
                                         right_block[right_index].second));
          }
        }
      }
      continue;
    }

    // Multi-block partition fallback: outer partition could not fit in one
    // budget block (e.g. tight QueryMemoryBudget); probe left stream block by
    // block so memory stays bounded within the block charge.
    std::vector<uint8_t> left_matched;
    std::string left_key;
    while (!right_block.empty()) {
      std::vector<std::string> right_keys(right_block.size());
      std::vector<bool> right_valid(right_block.size(), false);
      for (size_t r = 0; r < right_block.size(); ++r) {
        right_valid[r] = EncodeJoinKeyInto(right_block[r].first, right_cols_,
                                           &right_keys[r], NullSafeArg());
      }
      std::vector<bool> matched_right(right_block.size(), false);
      ASSIGN_OR_RETURN(SpillFile::RowReader, lr,
                       s.left.spills[p].OpenPositionedReader());
      Row left_row;
      RowPosition left_pos;
      bool has_left = false;
      size_t left_idx = 0;
      while (true) {
        if ((left_idx & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        RETURN_IF_FAIL(lr.NextPositioned(&left_row, &left_pos, &has_left));
        if (!has_left) {
          break;
        }
        if (preserve_left && left_idx >= left_matched.size()) {
          left_matched.push_back(0);
        }
        const PositionedRow left{std::move(left_row), left_pos};
        if (EncodeJoinKeyInto(left.first, left_cols_, &left_key,
                              NullSafeArg())) {
          for (size_t r = 0; r < right_block.size(); ++r) {
            if (!right_valid[r] || left_key != right_keys[r]) {
              continue;
            }
            StatusOr<bool> passes = pair_passes(left, right_block[r]);
            if (!passes.HasValue()) {
              return passes.GetStatus();
            }
            if (!passes.Value()) {
              continue;
            }
            matched_right[r] = true;
            if (preserve_left) {
              left_matched[left_idx] = 1;
            }
            RETURN_IF_FAIL(
                append_output(left.first + right_block[r].first, left.second));
          }
        }
        ++left_idx;
      }
      if (preserve_right) {
        for (size_t r = 0; r < right_block.size(); ++r) {
          if (!matched_right[r]) {
            RETURN_IF_FAIL(append_output(
                Row(std::vector<Value>(left_width_)) + right_block[r].first,
                right_block[r].second));
          }
        }
      }
      RETURN_IF_FAIL(read_right_block(&right_block, &right_block_charge));
    }
    if (preserve_left) {
      ASSIGN_OR_RETURN(SpillFile::RowReader, lr,
                       s.left.spills[p].OpenPositionedReader());
      Row left_row;
      RowPosition left_pos;
      bool has_left = false;
      size_t left_idx = 0;
      const Row pad(std::vector<Value>(right_width_, Value()));
      while (true) {
        if ((left_idx & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        RETURN_IF_FAIL(lr.NextPositioned(&left_row, &left_pos, &has_left));
        if (!has_left) {
          break;
        }
        if (left_idx >= left_matched.size() || left_matched[left_idx] == 0) {
          RETURN_IF_FAIL(append_output(left_row + pad, left_pos));
        }
        ++left_idx;
      }
    }
  }
  if (s.output_spill.active) {
    RETURN_IF_FAIL(s.output_spill.file.FinishWriting());
  }
  return Status::kSuccess;
}

Status HashJoin::MaterializeSemiAnti() {
  state_ = std::make_unique<JoinState>();
  JoinState& s = *state_;
  RETURN_IF_FAIL(IntakeBothSides());
  s.left.charge.ReleaseAll();
  s.right.charge.ReleaseAll();
  SemiAntiBuild build;
  build.total_rows = s.right.rows.size();
  for (const SpillFile& part : s.right.spills) {
    build.total_rows += part.Count();
  }
  build.has_null_key = s.right.has_null_key;
  // The reduced intake replaces the unrestricted one above only for
  // existence-only kinds; everything else keeps the unchanged pipeline.
  return EmitSemiAnti(
      JoinIntModeAvoidingSpillLoss(s.left, s.right, left_cols_, right_cols_),
      build);
}

Status HashJoin::MaterializeSemiAntiReduced() {
  CHECK_MSG(!residual_predicate_,
            "semi-reduction cannot deduplicate keys when a residual predicate "
            "is set");
  state_ = std::make_unique<JoinState>();
  JoinState& s = *state_;
  s.left.null_safe = NullSafeArg();
  s.right.null_safe = NullSafeArg();

  // 1) The probe side first. It is the domain the build side is filtered
  //    against, and it must be COMPLETE before a single build row is judged, so
  //    it is consumed exactly as the plain pipeline consumes it -- resident
  //    rows plus every spilled partition, which together are the whole child
  //    output. This is not an extra pass over the input: the plain pipeline
  //    materializes the probe side before the first lookup as well.
  JoinState::Consume(left_.get(), left_cols_, &s.left);
  if (s.left.child_status != Status::kSuccess) {
    return s.left.child_status;
  }
  if (s.left.spill_error != Status::kSuccess) {
    return s.left.spill_error;
  }
  s.left.charge.ReleaseAll();

  // 2) The probe key domain. Built from the same memcomparable byte encoding
  //    (and the same per-key null-safety annotation) the build index uses, so
  //    a membership test here decides exactly what the real lookup would. A
  //    NULL key encodes to the null-rejecting failure and therefore adds no
  //    domain member, matching the probe phase, where such a row matches
  //    nothing either.
  std::unique_ptr<JoinHashIndex> domain = std::make_unique<JoinHashIndex>();
  domain->Init(JoinHashIndex::KeyMode::kBytes, 0);
  std::string domain_key;
  size_t domain_keys = 0;
  bool domain_capped = false;
  const auto observe = [&](const PositionedRow& probe) {
    if (domain_capped) {
      return;
    }
    if (!EncodeJoinKeyInto(probe.first, left_cols_, &domain_key,
                           NullSafeArg())) {
      return;
    }
    const uint64_t hash = HashBytesKey(domain_key);
    if (domain->Find(hash, 0, domain_key) != JoinHashIndex::kNil) {
      return;
    }
    if (domain_keys >=
        semi_reduction_max_domain_keys_.load(std::memory_order_relaxed)) {
      domain_capped = true;
      return;
    }
    // The stored row index is the domain ordinal, which doubles as the "a build
    // row with this key was already kept" bit below.
    domain->Insert(hash, 0, domain_key, domain_keys);
    ++domain_keys;
  };
  size_t probe_iter = 0;
  for (const PositionedRow& probe : s.left.rows) {
    if ((probe_iter++ & 4095U) == 0) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    observe(probe);
  }
  if (!domain_capped) {
    for (SpillFile& part : s.left.spills) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      Status cb_st = Status::kSuccess;
      RETURN_IF_FAIL(part.ForEachPositioned([&](Row& row, RowPosition pos) {
        if (cb_st != Status::kSuccess) {
          return;
        }
        if ((probe_iter++ & 4095U) == 0) {
          if (const Status ts = Transaction::CheckThreadStatementTimeout();
              ts != Status::kSuccess) {
            cb_st = ts;
            return;
          }
        }
        observe(PositionedRow(std::move(row), pos));
      }));
      RETURN_IF_FAIL(cb_st);
    }
  }
  if (domain_capped) {
    // The probe side is itself a huge key domain: holding it would cost more
    // than the build rows it could prune, so the domain is released and the
    // intake below runs unrestricted. Deduplication stays, because it is
    // unconditionally sound for an existence-only join. The emitted rows are
    // identical either way.
    domain.reset();
    semi_reduction_description_ = "fallback=domain_cap";
  } else {
    semi_reduction_probe_keys_ = domain_keys;
    semi_reduction_description_ =
        domain_keys == 0 ? "empty_probe_domain" : "probe_key_domain";
  }

  // 3) The build side, through the domain. `kept` marks the domain ordinals
  //    that already have a resident build row, so a duplicate key is dropped
  //    instead of extending an entry chain the existence lookup never walks.
  //    On the fallback path a second index plays the same role, over the keys
  //    that were actually kept.
  std::vector<bool> kept(domain_keys, false);
  std::unique_ptr<JoinHashIndex> seen;
  if (domain == nullptr) {
    seen = std::make_unique<JoinHashIndex>();
    seen->Init(JoinHashIndex::KeyMode::kBytes, 0);
  }
  size_t seen_keys = 0;
  bool raw_build_null_key = false;
  std::string build_key;
  DataChunk build_batch;
  bool build_stopped = false;
  size_t build_iter = 0;
  while (!build_stopped && right_->NextBatch(&build_batch) != 0) {
    for (size_t i = 0; i < build_batch.Size(); ++i) {
      if ((build_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      Row build_row = build_batch.RowAt(i);
      const RowPosition build_position = build_batch.PositionAt(i);
      ++semi_reduction_build_rows_;
      // Mirrors JoinState::Consume's own accounting: `NOT IN` is UNKNOWN for
      // every non-match as soon as the build side carries a NULL key, and an
      // empty build side makes `x NOT IN S` true for every x. Both read the RAW
      // build side, not the reduced one.
      for (const slot_t col : right_cols_) {
        raw_build_null_key = raw_build_null_key || build_row[col].IsNull();
      }
      if (!EncodeJoinKeyInto(build_row, right_cols_, &build_key,
                             NullSafeArg())) {
        // No encodable key: the row can never join anything.
        continue;
      }
      const uint64_t hash = HashBytesKey(build_key);
      if (domain != nullptr) {
        const size_t entry = domain->Find(hash, 0, build_key);
        if (entry == JoinHashIndex::kNil) {
          // No probe row carries this key, so this build row joins nothing.
          continue;
        }
        const size_t ordinal = domain->RowIndex(entry);
        if (kept[ordinal]) {
          ++semi_reduction_duplicate_keys_;
          continue;
        }
        kept[ordinal] = true;
      } else {
        const size_t entry = seen->Find(hash, 0, build_key);
        if (entry != JoinHashIndex::kNil) {
          ++semi_reduction_duplicate_keys_;
          continue;
        }
        seen->Insert(hash, 0, build_key, seen_keys);
        ++seen_keys;
      }
      if (!s.right.Accumulate(std::move(build_row), build_position,
                              right_cols_)) {
        build_stopped = true;
        break;
      }
      ++semi_reduction_build_rows_kept_;
    }
  }
  if (s.right.spill_error != Status::kSuccess) {
    return s.right.spill_error;
  }
  if (right_->GetStatus() != Status::kSuccess) {
    return right_->GetStatus();
  }
  if (s.right.Spilled()) {
    RETURN_IF_FAIL(s.right.FinishSpills());
  }
  s.right.charge.ReleaseAll();
  semi_reduction_active_ = true;

  SemiAntiBuild build;
  build.total_rows = semi_reduction_build_rows_;
  build.has_null_key = raw_build_null_key;
  return EmitSemiAnti(
      JoinIntModeAvoidingSpillLoss(s.left, s.right, left_cols_, right_cols_),
      build);
}

Status HashJoin::EmitSemiAnti(std::optional<ValueType> int_mode,
                              const SemiAntiBuild& build) {
  JoinState& s = *state_;
  const bool semi = kind_ == JoinKind::kSemi;
  std::string scratch;
  const auto emit_probe = [&](const PositionedRow& probe) -> Status {
    if (s.output_spill.active) {
      return s.output_spill.file.Append(probe.first, probe.second);
    }
    if (output_charge_.TryAdd(EstimateRowBytes(probe.first))) {
      output_.emplace_back(probe.first, probe.second);
      return Status::kSuccess;
    }
    s.output_spill.active = true;
    size_t flush_iter = 0;
    for (const PositionedRow& item : output_) {
      if ((flush_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      RETURN_IF_FAIL(s.output_spill.file.Append(item.first, item.second));
    }
    decltype(output_){}.swap(output_);
    output_charge_.ReleaseAll();
    return s.output_spill.file.Append(probe.first, probe.second);
  };
  Row combined_scratch;
  const auto pair_passes = [&](const PositionedRow& left,
                               const PositionedRow& right) -> StatusOr<bool> {
    if (!residual_predicate_) {
      return true;
    }
    combined_scratch.values_.clear();
    combined_scratch.values_.reserve(left.first.values_.size() +
                                     right.first.values_.size());
    combined_scratch.values_.insert(combined_scratch.values_.end(),
                                    left.first.values_.begin(),
                                    left.first.values_.end());
    combined_scratch.values_.insert(combined_scratch.values_.end(),
                                    right.first.values_.begin(),
                                    right.first.values_.end());
    StatusOr<Value> value =
        residual_predicate_->TryEvaluate(combined_scratch, residual_schema_);
    if (!value.HasValue()) {
      return value.GetStatus();
    }
    return !value.Value().IsNull() && value.Value().Truthy();
  };
  // Existence lookup of one probe row against an already-built index.
  // Returns: 0 = no match, 1 = match, -1 = NULL key (never matches).
  const auto probe_lookup =
      [&](const PositionedRow& probe, const SideIndex& side,
          const std::vector<PositionedRow>& build_rows) -> StatusOr<int> {
    const KeyRef k = KeyOf(probe.first, left_cols_, side.mode, side.int_type,
                           &scratch, NullSafeArg());
    if (!k.valid) {
      return k.has_null ? -1 : 0;
    }
    const size_t first = side.index.Find(k.hash, k.int_key, k.byte_key);
    if (first == JoinHashIndex::kNil) {
      return 0;
    }
    if (!residual_predicate_) {
      return 1;
    }
    size_t chain_iter = 0;
    for (size_t entry = first; entry != JoinHashIndex::kNil;
         entry = side.index.ChainNext(entry)) {
      if ((chain_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      ASSIGN_OR_RETURN(
          bool, passes,
          pair_passes(probe, build_rows[side.index.RowIndex(entry)]));
      if (passes) {
        return 1;
      }
    }
    return 0;
  };
  // A NULL probe key can never match, so kAnti (NOT EXISTS decorrelation)
  // must emit it exactly like a no-match row: nested-loop and merge joins
  // already do.  kNullAwareAnti (NOT IN) keeps three-valued semantics: a
  // NULL probe key is UNKNOWN and filtered out.
  const bool null_aware = kind_ == JoinKind::kNullAwareAnti;
  const auto probe_survives = [&](int state) {
    if (semi) {
      return state == 1;
    }
    if (null_aware) {
      return state == 0;
    }
    return state != 1;
  };

  // EngineDecisions.Optimizer.TupleAnti: for 2-column `WHERE (x, y) NOT IN
  // (...)` with resident build side, no semi-reduction, homogeneous non-NaN
  // binary-collated primitive columns, and no residual predicate or null-safe
  // keys, partition the build side by NULL pattern for exact 3VL O(1) probes.
  const bool any_null_safe_key =
      std::ranges::any_of(key_null_safe_, [](bool ns) { return ns; });
  Status tc_st = Status::kSuccess;
  auto tuple_anti_compatible = [&]() -> bool {
    if (!null_aware || left_cols_.size() != 2 || right_cols_.size() != 2 ||
        semi_reduction_active_ || s.left.Spilled() || s.right.Spilled() ||
        residual_predicate_ || any_null_safe_key) {
      return false;
    }
    size_t scan_iter = 0;
    for (size_t k = 0; k < 2; ++k) {
      std::optional<ValueType> dom_type;
      bool dom_unsigned = false;
      auto accept = [&](const Row& row, slot_t col) -> bool {
        if (col >= row.values_.size()) {
          return false;
        }
        const Value& v = row[col];
        if (v.IsNull()) {
          return true;
        }
        if (v.type == ValueType::kArray) {
          return false;
        }
        if (v.type == ValueType::kDouble && std::isnan(v.value.double_value)) {
          return false;
        }
        if (v.type == ValueType::kVarChar &&
            (v.Collation() != 0 || v.IsInterval())) {
          return false;
        }
        if (!dom_type.has_value()) {
          dom_type = v.type;
          dom_unsigned = v.IsUnsigned();
          return true;
        }
        return *dom_type == v.type && dom_unsigned == v.IsUnsigned();
      };
      for (const PositionedRow& br : s.right.rows) {
        if ((scan_iter++ & 4095U) == 0) {
          if (const Status ts = Transaction::CheckThreadStatementTimeout();
              ts != Status::kSuccess) {
            tc_st = ts;
            return false;
          }
        }
        if (!accept(br.first, right_cols_[k])) {
          return false;
        }
      }
      for (const PositionedRow& pr : s.left.rows) {
        if ((scan_iter++ & 4095U) == 0) {
          if (const Status ts = Transaction::CheckThreadStatementTimeout();
              ts != Status::kSuccess) {
            tc_st = ts;
            return false;
          }
        }
        if (!accept(pr.first, left_cols_[k])) {
          return false;
        }
      }
    }
    return true;
  };
  const bool use_tuple_anti = tuple_anti_compatible();
  RETURN_IF_FAIL(tc_st);
  if (use_tuple_anti) {
    const slot_t rc0 = right_cols_[0];
    const slot_t rc1 = right_cols_[1];
    const slot_t lc0 = left_cols_[0];
    const slot_t lc1 = left_cols_[1];
    bool tuple_anti_fit = true;
    {
      TupleAntiIndex tuple_anti;
      QueryMemoryCharge tuple_anti_charge;
      size_t build_iter = 0;
      for (const PositionedRow& br : s.right.rows) {
        if ((build_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        const Value& v0 = br.first[rc0];
        const Value& v1 = br.first[rc1];
        const size_t est_bytes =
            (v0.IsNull() && v1.IsNull()) ? 0
            : v0.IsNull()                ? ((2 * EstimateValueBytes(v1)) + 96)
            : v1.IsNull()
                ? ((2 * EstimateValueBytes(v0)) + 96)
                : ((2 * (EstimateValueBytes(v0) + EstimateValueBytes(v1))) +
                   192);
        if (est_bytes > 0 && !tuple_anti_charge.TryAdd(est_bytes)) {
          tuple_anti_fit = false;
          break;
        }
        tuple_anti.Insert(v0, v1);
      }
      if (tuple_anti_fit) {
        size_t probe_iter = 0;
        for (const PositionedRow& probe : s.left.rows) {
          if ((probe_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          if (tuple_anti.Keep(probe.first[lc0], probe.first[lc1])) {
            RETURN_IF_FAIL(emit_probe(probe));
          }
        }
        if (s.output_spill.active) {
          RETURN_IF_FAIL(s.output_spill.file.FinishWriting());
        }
        return Status::kSuccess;
      }
    }
    // Fall back to the same three-valued comparison as spilled partitions.
  }

  // General exact 3VL fallback for kNullAwareAnti (multi-column or residual
  // predicates, where 3VL interacts with NULL keys and residual evaluation).
  if (null_aware && (left_cols_.size() >= 2 || residual_predicate_)) {
    auto eval_tuple_match = [&](const Row& probe_row,
                                const Row& build_row) -> StatusOr<int> {
      bool all_true = true;
      for (size_t c = 0; c < left_cols_.size(); ++c) {
        const Value& pv = probe_row[left_cols_[c]];
        const Value& bv = build_row[right_cols_[c]];
        if (c < key_null_safe_.size() && key_null_safe_[c]) {
          ASSIGN_OR_RETURN(
              Value, eq,
              TryEvaluateBinary(BinaryOperation::kIsNotDistinctFrom, pv, bv));
          if (eq.IsNull() || !eq.Truthy()) {
            return 0;
          }
          continue;
        }
        if (!pv.IsNull() && !bv.IsNull()) {
          ASSIGN_OR_RETURN(Value, eq,
                           TryEvaluateBinary(BinaryOperation::kEquals, pv, bv));
          if (eq.IsNull() || !eq.Truthy()) {
            return 0;
          }
        } else {
          all_true = false;
        }
      }
      if (!residual_predicate_) {
        return all_true ? 1 : -1;
      }
      ASSIGN_OR_RETURN(Value, res,
                       residual_predicate_->TryEvaluate(probe_row + build_row,
                                                        residual_schema_));
      if (!res.IsNull() && !res.Truthy()) {
        return 0;
      }
      return (all_true && !res.IsNull() && res.Truthy()) ? 1 : -1;
    };
    auto visit_batches = [](SpillFile& file, auto&& visit) -> Status {
      std::vector<PositionedRow> batch;
      size_t row_iter = 0;
      RETURN_IF_FAIL(
          file.ForEachPositioned([&](Row& row, RowPosition pos) -> Status {
            if ((row_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
            }
            batch.emplace_back(std::move(row), pos);
            if (batch.size() == kDefaultVectorSize) {
              RETURN_IF_FAIL(visit(batch));
              batch.clear();
            }
            return Status::kSuccess;
          }));
      return visit(batch);
    };
    auto filter_probes =
        [&](const std::vector<PositionedRow>& probes) -> Status {
      if (probes.empty()) {
        return Status::kSuccess;
      }
      std::vector<uint8_t> keep(probes.size(), 1);
      auto check_against =
          [&](const std::vector<PositionedRow>& builds) -> Status {
        size_t pair_iter = 0;
        for (size_t i = 0; i < probes.size(); ++i) {
          if (keep[i] == 0) {
            continue;
          }
          for (const PositionedRow& br : builds) {
            if ((pair_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
            }
            ASSIGN_OR_RETURN(int, st,
                             eval_tuple_match(probes[i].first, br.first));
            if (st != 0) {
              keep[i] = 0;
              break;
            }
          }
        }
        return Status::kSuccess;
      };
      if (!s.right.Spilled()) {
        RETURN_IF_FAIL(check_against(s.right.rows));
      } else {
        for (size_t p = 0; p < kReactiveSpillPartitions; ++p) {
          RETURN_IF_FAIL(visit_batches(s.right.spills[p], check_against));
        }
      }
      for (size_t i = 0; i < probes.size(); ++i) {
        if ((i & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        if (keep[i] != 0) {
          RETURN_IF_FAIL(emit_probe(probes[i]));
        }
      }
      return Status::kSuccess;
    };
    if (!s.left.Spilled()) {
      RETURN_IF_FAIL(filter_probes(s.left.rows));
    } else {
      for (SpillFile& part : s.left.spills) {
        RETURN_IF_FAIL(visit_batches(part, filter_probes));
      }
    }
    if (s.output_spill.active) {
      RETURN_IF_FAIL(s.output_spill.file.FinishWriting());
    }
    return Status::kSuccess;
  }

  if (null_aware && build.has_null_key) {
    // NOT IN is UNKNOWN for every non-matching probe when the build set has a
    // NULL key; UNKNOWN is filtered out by a surrounding WHERE.
    return Status::kSuccess;
  }

  // Raw build-side cardinality decides how NULL probe keys behave: an empty
  // set makes `x NOT IN S` true for every x (anti emits everything), while a
  // non-empty set turns it into UNKNOWN unless x is found (NULL probes are
  // then dropped). Callers decorrelating NOT IN must guarantee a NOT NULL
  // build key so this case cannot arise (see optimizer.cpp).
  const size_t build_total = build.total_rows;
  if (!semi && build_total == 0) {
    size_t emit_iter = 0;
    if (!s.left.Spilled()) {
      for (const PositionedRow& probe : s.left.rows) {
        if ((emit_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        RETURN_IF_FAIL(emit_probe(probe));
      }
    } else {
      for (SpillFile& part : s.left.spills) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        Status cb_st = Status::kSuccess;
        RETURN_IF_FAIL(part.ForEachPositioned([&](Row& row, RowPosition pos) {
          if (cb_st != Status::kSuccess) {
            return;
          }
          if ((emit_iter++ & 4095U) == 0) {
            if (const Status ts = Transaction::CheckThreadStatementTimeout();
                ts != Status::kSuccess) {
              cb_st = ts;
              return;
            }
          }
          cb_st = emit_probe(PositionedRow(std::move(row), pos));
        }));
        RETURN_IF_FAIL(cb_st);
      }
    }
    if (s.output_spill.active) {
      RETURN_IF_FAIL(s.output_spill.file.FinishWriting());
    }
    return Status::kSuccess;
  }

  if (!s.right.Spilled()) {
    // Resident build side: index it once and stream every left partition
    // through an existence check.
    Status build_st = Status::kSuccess;
    const SideIndex side_index = BuildSideIndex(
        s.right.rows, right_cols_, int_mode, NullSafeArg(), &build_st);
    RETURN_IF_FAIL(build_st);
    const auto stream_left =
        [&](const std::vector<PositionedRow>& rows) -> Status {
      size_t probe_iter = 0;
      for (const PositionedRow& probe : rows) {
        if ((probe_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        ASSIGN_OR_RETURN(int, st,
                         probe_lookup(probe, side_index, s.right.rows));
        if (probe_survives(st)) {
          RETURN_IF_FAIL(emit_probe(probe));
        }
      }
      return Status::kSuccess;
    };
    if (!s.left.Spilled()) {
      RETURN_IF_FAIL(stream_left(s.left.rows));
    } else {
      for (SpillFile& part : s.left.spills) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        RETURN_IF_FAIL(ForEachPositionedBatch(part, stream_left));
      }
    }
    if (s.output_spill.active) {
      RETURN_IF_FAIL(s.output_spill.file.FinishWriting());
    }
    return Status::kSuccess;
  }

  // Build side spilled: both sides partition by the same key hash, so a
  // per-partition index is exhaustive.
  if (!s.left.Spilled()) {
    // Resident probe side: one row may match in any partition, so match
    // states accumulate across partitions before emission.  Three states
    // (PRODUCTION FIX): -1 = NULL probe key, 0 = no match, 1 = match.  The
    // old bool array turned a NULL probe key into "no match", which emitted
    // NULL-key rows for ANTI joins although `NULL NOT IN (...)` is UNKNOWN.
    enum class ProbeState : int8_t { kNull = -1, kNoMatch = 0, kMatch = 1 };
    std::vector<ProbeState> matched(s.left.rows.size(), ProbeState::kNoMatch);
    for (size_t i = 0; i < s.left.rows.size(); ++i) {
      if ((i & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      const KeyRef k = KeyOf(s.left.rows[i].first, left_cols_,
                             JoinHashIndex::KeyMode::kBytes, ValueType::kInt64,
                             &scratch, NullSafeArg());
      if (!k.valid && k.has_null) {
        matched[i] = ProbeState::kNull;
      }
    }
    Status prep_st = Status::kSuccess;
    const std::optional<PreparedProbeKeys> probe_keys =
        residual_predicate_
            ? std::nullopt
            : TryPrepareProbeKeys(s.left.rows, left_cols_, int_mode,
                                  NullSafeArg(), &prep_st);
    RETURN_IF_FAIL(prep_st);
    for (size_t p = 0; p < kReactiveSpillPartitions; ++p) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      std::vector<PositionedRow> right_part;
      RETURN_IF_FAIL(
          ReadPositionedRowsFromSpill(s.right.spills[p], &right_part));
      if (right_part.empty()) {
        continue;
      }
      Status part_build_st = Status::kSuccess;
      const SideIndex side_index = BuildSideIndex(
          right_part, right_cols_, int_mode, NullSafeArg(), &part_build_st);
      RETURN_IF_FAIL(part_build_st);
      for (size_t i = 0; i < s.left.rows.size(); ++i) {
        if ((i & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        if (matched[i] == ProbeState::kMatch ||
            matched[i] == ProbeState::kNull) {
          continue;
        }
        int state = 0;
        if (residual_predicate_) {
          ASSIGN_OR_RETURN(
              int, st, probe_lookup(s.left.rows[i], side_index, right_part));
          state = st;
        } else {
          state =
              probe_keys.has_value()
                  ? probe_keys->Lookup(side_index, i)
                  : LookupProbeRow(side_index, s.left.rows[i].first, left_cols_,
                                   int_mode, NullSafeArg(), &scratch);
        }
        if (state == 1) {
          matched[i] = ProbeState::kMatch;
        } else if (state < 0) {
          matched[i] = ProbeState::kNull;
        }
      }
    }
    for (size_t i = 0; i < s.left.rows.size(); ++i) {
      if ((i & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      if (probe_survives(static_cast<int>(matched[i]))) {
        RETURN_IF_FAIL(emit_probe(s.left.rows[i]));
      }
    }
  } else {
    for (size_t p = 0; p < kReactiveSpillPartitions; ++p) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      if (s.left.spills[p].Empty()) {
        continue;
      }
      if (s.right.spills[p].Empty()) {
        if (!semi) {
          size_t emit_iter = 0;
          Status cb_st = Status::kSuccess;
          RETURN_IF_FAIL(s.left.spills[p].ForEachPositioned(
              [&](Row& row, RowPosition pos) {
                if (cb_st != Status::kSuccess) {
                  return;
                }
                if ((emit_iter++ & 4095U) == 0) {
                  if (const Status ts =
                          Transaction::CheckThreadStatementTimeout();
                      ts != Status::kSuccess) {
                    cb_st = ts;
                    return;
                  }
                }
                const KeyRef k =
                    KeyOf(row, left_cols_, JoinHashIndex::KeyMode::kBytes,
                          ValueType::kInt64, &scratch, NullSafeArg());
                if (probe_survives((!k.valid && k.has_null) ? -1 : 0)) {
                  cb_st = emit_probe(PositionedRow(std::move(row), pos));
                }
              }));
          RETURN_IF_FAIL(cb_st);
        }
        continue;
      }
      std::vector<PositionedRow> right_part;
      RETURN_IF_FAIL(
          ReadPositionedRowsFromSpill(s.right.spills[p], &right_part));
      Status part_build_st = Status::kSuccess;
      const SideIndex side_index = BuildSideIndex(
          right_part, right_cols_, int_mode, NullSafeArg(), &part_build_st);
      RETURN_IF_FAIL(part_build_st);
      size_t probe_iter = 0;
      Status cb_st = Status::kSuccess;
      RETURN_IF_FAIL(
          s.left.spills[p].ForEachPositioned([&](Row& row, RowPosition pos) {
            if (cb_st != Status::kSuccess) {
              return;
            }
            if ((probe_iter++ & 4095U) == 0) {
              if (const Status ts = Transaction::CheckThreadStatementTimeout();
                  ts != Status::kSuccess) {
                cb_st = ts;
                return;
              }
            }
            const PositionedRow probe(std::move(row), pos);
            StatusOr<int> st = probe_lookup(probe, side_index, right_part);
            if (!st.HasValue()) {
              cb_st = st.GetStatus();
              return;
            }
            if (probe_survives(st.Value())) {
              cb_st = emit_probe(probe);
            }
          }));
      RETURN_IF_FAIL(cb_st);
    }
  }
  if (s.output_spill.active) {
    RETURN_IF_FAIL(s.output_spill.file.FinishWriting());
  }

  return Status::kSuccess;
}

Status HashJoin::IntakeBothSides() {
  JoinState& s = *state_;
  s.left.null_safe = NullSafeArg();
  s.right.null_safe = NullSafeArg();
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  RETURN_IF_FAIL(RunParallelTasks(2, [&](size_t side) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
    if (side == 0) {
      try {
        JoinState::Consume(right_.get(), right_cols_, &s.right);
      } catch (...) {
        s.right.child_status =
            StatusFromCurrentException("hash join right intake worker failed");
      }
    } else {
      try {
        JoinState::Consume(left_.get(), left_cols_, &s.left);
      } catch (...) {
        s.left.child_status =
            StatusFromCurrentException("hash join left intake worker failed");
      }
    }
  }));
  if (s.left.child_status != Status::kSuccess) {
    return s.left.child_status;
  }
  if (s.right.child_status != Status::kSuccess) {
    return s.right.child_status;
  }
  if (s.left.spill_error != Status::kSuccess) {
    return s.left.spill_error;
  }
  if (s.right.spill_error != Status::kSuccess) {
    return s.right.spill_error;
  }
  return Status::kSuccess;
}

Status HashJoin::BuildShards() {
  JoinState& s = *state_;
  const std::vector<PositionedRow>& rows = *s.build_rows;
  CHECK_MSG(s.build_cols != nullptr, "hash join build side is not configured");
  const std::vector<slot_t>& cols = *s.build_cols;
  if (auto uniform =
          NullSafeArg() == nullptr && s.probe_rows != nullptr &&
                  s.probe_cols != nullptr
              ? JoinIntModeType(*s.probe_rows, *s.probe_cols, rows, cols)
              : std::optional<ValueType>();
      uniform.has_value()) {
    s.key_mode = JoinHashIndex::KeyMode::kInt64;
    s.int_mode_type = *uniform;
  } else {
    s.key_mode = JoinHashIndex::KeyMode::kBytes;
  }

  const bool parallel_build =
      worker_count_ > 1 && rows.size() >= kParallelBuildMinRows;
  uint32_t bits = 0;
  if (parallel_build) {
    const size_t row_scaled = std::max<size_t>(1, (rows.size() + 8191) / 8192);
    const size_t want =
        std::min<size_t>({worker_count_, size_t{64}, row_scaled});
    while ((size_t{1} << bits) < want) {
      ++bits;
    }
  }
  s.shard_bits = bits;
  const size_t shard_count = size_t{1} << bits;

  const auto shard_of = [bits](uint64_t hash) -> size_t {
    return bits == 0 ? 0 : static_cast<size_t>(hash >> (64 - bits));
  };

  std::vector<uint64_t> hashes(rows.size());
  std::vector<size_t> counts(shard_count + 1, 0);
  std::string scratch;
  // Keep the keys produced by the partitioning pass so the fill pass never
  // re-encodes them: a bytes-mode key needs a memcomparable composition plus a
  // copy per row, and doing that twice doubled the build-side key cost.
  std::vector<int64_t> int_keys(rows.size(), 0);
  std::vector<bool> valid_keys(rows.size(), false);
  std::vector<std::pair<size_t, size_t>> byte_spans(rows.size(), {0, 0});
  std::string key_arena;
  key_arena.reserve(rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    if ((i & 4095U) == 0) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    const KeyRef k = KeyOf(rows[i].first, cols, s.key_mode, s.int_mode_type,
                           &scratch, NullSafeArg());
    hashes[i] = k.hash;
    int_keys[i] = k.int_key;
    valid_keys[i] = k.valid;
    byte_spans[i] = {key_arena.size(), k.byte_key.size()};
    key_arena.append(k.byte_key);
    ++counts[shard_of(hashes[i]) + 1];
  }
  for (size_t i = 0; i < shard_count; ++i) {
    counts[i + 1] += counts[i];
  }
  std::vector<size_t> ordered(rows.size());
  {
    std::vector<size_t> cursor(counts.begin(), counts.end() - 1);
    for (size_t i = 0; i < rows.size(); ++i) {
      if ((i & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      ordered[cursor[shard_of(hashes[i])]++] = i;
    }
  }

  s.shards.resize(shard_count);
  for (size_t k = 0; k < shard_count; ++k) {
    s.shards[k].Init(s.key_mode, counts[k + 1] - counts[k]);
  }

  const auto fill_range = [&](size_t begin, size_t end) -> Status {
    for (size_t pos = begin; pos < end; ++pos) {
      if (((pos - begin) & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      const size_t i = ordered[pos];
      // NULL (invalid) build keys must stay out of the index: their default
      // KeyRef carries int_key=0/hash=0, which a probe key of 0 would chain
      // onto as a false inner join (BuildSideIndex enforces the same
      // contract).
      if (!valid_keys[i]) {
        continue;
      }
      const std::string_view byte_key(key_arena.data() + byte_spans[i].first,
                                      byte_spans[i].second);
      s.shards[shard_of(hashes[i])].Insert(hashes[i], int_keys[i], byte_key, i);
    }
    return Status::kSuccess;
  };

  if (!parallel_build || shard_count == 1) {
    return fill_range(0, ordered.size());
  }
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  Status error{Status::kSuccess};
  std::mutex error_mutex;
  RETURN_IF_FAIL(RunParallelTasks(shard_count, [&](size_t k) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
    if (const Status ts = Transaction::CheckThreadStatementTimeout();
        ts != Status::kSuccess) {
      std::scoped_lock lock(error_mutex);
      if (error == Status::kSuccess) {
        error = ts;
      }
      return;
    }
    const size_t begin = counts[k];
    const size_t end = k + 1 < shard_count ? counts[k + 1] : ordered.size();
    if (const Status ts = fill_range(begin, end); ts != Status::kSuccess) {
      std::scoped_lock lock(error_mutex);
      if (error == Status::kSuccess) {
        error = ts;
      }
    }
  }));
  return error;
}

uint32_t HashJoin::ShardOf(uint64_t hash) const {
  if (state_->shard_bits == 0) {
    return 0;
  }
  return static_cast<uint32_t>(hash >> (64 - state_->shard_bits));
}

bool HashJoin::FetchNextProbe() {
  JoinState& s = *state_;
  if (s.probe_spills != nullptr) {
    while (s.spill_cursor >= s.spill_cache.size()) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        s.spill_error = ts;
        s.have_probe_row = false;
        return false;
      }
      s.spill_cache.clear();
      s.spill_cursor = 0;
      if (!s.spill_reader.has_value()) {
        while (s.spill_partition < s.probe_spills->size() &&
               (*s.probe_spills)[s.spill_partition].Empty()) {
          ++s.spill_partition;
        }
        if (s.spill_partition >= s.probe_spills->size()) {
          s.have_probe_row = false;
          return false;
        }
        StatusOr<SpillFile::RowReader> opened =
            (*s.probe_spills)[s.spill_partition++].OpenPositionedReader();
        if (!opened.HasValue()) {
          s.spill_error = opened.GetStatus();
          s.have_probe_row = false;
          return false;
        }
        s.spill_reader = opened.MoveValue();
      }
      Row row;
      RowPosition pos;
      bool has_row = false;
      while (s.spill_cache.size() < kDefaultVectorSize) {
        const Status st = s.spill_reader->NextPositioned(&row, &pos, &has_row);
        if (st != Status::kSuccess) {
          s.spill_error = st;
          s.spill_reader.reset();
          s.have_probe_row = false;
          return false;
        }
        if (!has_row) {
          s.spill_reader.reset();
          break;
        }
        s.spill_cache.emplace_back(std::move(row), pos);
      }
    }
    s.probe_index = s.spill_cursor++;
    s.have_probe_row = true;
    return true;
  }
  if (s.probe_cursor >= s.probe_rows->size()) {
    s.have_probe_row = false;
    return false;
  }
  s.probe_index = s.probe_cursor++;
  s.have_probe_row = true;
  return true;
}

Status HashJoin::SetupInMemoryJoin() {
  JoinState& s = *state_;
  // The dynamic filter path already chose the orientation (it had to, to know
  // which side to publish from); keep it instead of re-deciding from byte
  // sizes, which would point the filter at the wrong side.
  s.left_builds = dynamic_filter_forced_build_left_
                      ? dynamic_filter_build_left_
                      : SumRowBytes(s.left.rows) < SumRowBytes(s.right.rows);
  build_left_side_ = s.left_builds;
  if (s.left_builds) {
    s.build_rows = &s.left.rows;
    s.build_cols = &left_cols_;
    s.probe_rows = &s.right.rows;
    s.probe_cols = &right_cols_;
  } else {
    s.build_rows = &s.right.rows;
    s.build_cols = &right_cols_;
    s.probe_rows = &s.left.rows;
    s.probe_cols = &left_cols_;
  }
  memory_peak_bytes_ = SumRowBytes(*s.build_rows) + SumRowBytes(*s.probe_rows);
  spill_partition_count_ = (s.left.Spilled() ? kReactiveSpillPartitions : 0) +
                           (s.right.Spilled() ? kReactiveSpillPartitions : 0);

  // Small builds install an exact-set runtime filter and start the probe as
  // a nested loop over the build side (no hash build at all while the outer
  // stays tiny); crossing the probe threshold switches to the hash index.
  const size_t build_count = s.build_rows->size();
  runtime_filter_active_ = kind_ == JoinKind::kInner && !s.left.Spilled() &&
                           !s.right.Spilled() && build_count > 0 &&
                           build_count <= kSmallBuildThreshold;
  runtime_filter_keys_ = runtime_filter_active_ ? build_count : 0;
  s.defer_build =
      runtime_filter_active_ && s.probe_rows->size() < kParallelProbeMinRows;
  if (s.defer_build) {
    s.linear_keys.reserve(build_count);
    size_t key_iter = 0;
    for (const PositionedRow& item : *s.build_rows) {
      if ((key_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      JoinState::LinearKey key;
      key.valid = EncodeJoinKeyInto(item.first, *s.build_cols, &key.bytes,
                                    NullSafeArg());
      key.is_null = std::ranges::any_of(
          *s.build_cols, [&](slot_t col) { return item.first[col].IsNull(); });
      if (key.valid) {
        key.hash = HashBytesKey(key.bytes);
      }
      s.linear_keys.push_back(std::move(key));
    }
  } else {
    RETURN_IF_FAIL(BuildShards());
  }
  actual_build_rows_ = build_count;
  actual_probe_rows_ = s.probe_rows->size();
  // Keep s.left.charge and s.right.charge live while s.left.rows /
  // s.right.rows remain resident for EmitNextMatch(); QueryMemoryCharge
  // releases them automatically when state_ is destroyed.
  if (!s.defer_build && worker_count_ > 1 &&
      s.probe_rows->size() >= kParallelProbeMinRows) {
    RETURN_IF_FAIL(RunStripedProbe());
  }
  return Status::kSuccess;
}

Status HashJoin::SetupOneSideSpilled() {
  JoinState& s = *state_;
  s.left_builds = !s.left.Spilled();
  build_left_side_ = s.left_builds;
  if (s.left_builds) {
    s.build_rows = &s.left.rows;
    s.build_cols = &left_cols_;
    RETURN_IF_FAIL(BuildShards());
    s.probe_spills = &s.right.spills;
    s.probe_cols = &right_cols_;
    s.right.charge.ReleaseAll();
  } else {
    s.build_rows = &s.right.rows;
    s.build_cols = &right_cols_;
    RETURN_IF_FAIL(BuildShards());
    s.probe_spills = &s.left.spills;
    s.probe_cols = &left_cols_;
    s.left.charge.ReleaseAll();
  }
  return Status::kSuccess;
}

template <typename RightCont>
void HashJoin::JoinPartitionPair(const std::vector<PositionedRow>& left_part,
                                 const RightCont& right_part,
                                 std::vector<PositionedRow>* out) {
  if (const Status st = JoinPartitionPairChecked(
          left_part, right_part, left_cols_, right_cols_, NullSafeArg(), out);
      st != Status::kSuccess) {
    FailWith(st);
  }
}

Status HashJoin::SetupBothSpilled() {
  JoinState& s = *state_;
  s.part_outputs.assign(kReactiveSpillPartitions, {});
  const size_t workers = std::min(worker_count_, kReactiveSpillPartitions);
  std::atomic<size_t> next_partition{0};
  Status error{Status::kSuccess};
  // Leaf mutex: every acquisition below guards only `error` inside a single
  // disjoint scope (a catch block or an error branch), and is released before
  // the next one. It is never held while taking another mutex, so the repeated
  // scoped_locks in this function cannot form an ABBA cycle.
  std::mutex error_mutex;
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
    for (;;) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        std::scoped_lock lock(error_mutex);
        if (error == Status::kSuccess) {
          error = ts;
        }
        return;
      }
      const size_t p = next_partition.fetch_add(1);
      if (p >= kReactiveSpillPartitions) {
        break;
      }
      std::vector<PositionedRow> left_part;
      std::vector<PositionedRow> right_part;
      const Status left_st =
          ReadPositionedRowsFromSpill(s.left.spills[p], &left_part);
      const Status right_st =
          ReadPositionedRowsFromSpill(s.right.spills[p], &right_part);
      if (left_st != Status::kSuccess || right_st != Status::kSuccess) {
        std::scoped_lock lock(error_mutex);
        if (error == Status::kSuccess) {
          error = left_st != Status::kSuccess ? left_st : right_st;
        }
        return;
      }
      if (const Status join_st = JoinPartitionPairChecked(
              left_part, right_part, left_cols_, right_cols_, NullSafeArg(),
              &s.part_outputs[p]);
          join_st != Status::kSuccess) {
        std::scoped_lock lock(error_mutex);
        if (error == Status::kSuccess) {
          error = join_st;
        }
        return;
      }
    }
  }));
  if (error != Status::kSuccess) {
    return error;
  }
  size_t out_iter = 0;
  join_matches_ = 0;
  for (size_t p_idx = 0; p_idx < s.part_outputs.size(); ++p_idx) {
    auto& part = s.part_outputs[p_idx];
    join_matches_ += part.size();
    for (size_t r_idx = 0; r_idx < part.size(); ++r_idx) {
      if ((out_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      if (s.output_spill.active) {
        RETURN_IF_FAIL(
            s.output_spill.file.Append(part[r_idx].first, part[r_idx].second));
        continue;
      }
      if (!output_charge_.TryAdd(EstimateRowBytes(part[r_idx].first))) {
        s.output_spill.active = true;
        output_charge_.ReleaseAll();
        size_t flush_iter = 0;
        for (size_t prev_p = 0; prev_p <= p_idx; ++prev_p) {
          const size_t limit =
              prev_p < p_idx ? s.part_outputs[prev_p].size() : r_idx;
          for (size_t prev_i = 0; prev_i < limit; ++prev_i) {
            if ((flush_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
            }
            RETURN_IF_FAIL(s.output_spill.file.Append(
                s.part_outputs[prev_p][prev_i].first,
                s.part_outputs[prev_p][prev_i].second));
          }
          if (prev_p < p_idx) {
            std::vector<PositionedRow>{}.swap(s.part_outputs[prev_p]);
          }
        }
        RETURN_IF_FAIL(
            s.output_spill.file.Append(part[r_idx].first, part[r_idx].second));
      }
    }
    if (s.output_spill.active) {
      std::vector<PositionedRow>{}.swap(part);
    }
  }
  if (s.output_spill.active) {
    std::vector<std::vector<PositionedRow>>{}.swap(s.part_outputs);
    RETURN_IF_FAIL(s.output_spill.file.FinishWriting());
  }
  return Status::kSuccess;
}

Status HashJoin::RunStripedProbe() {
  JoinState& s = *state_;
  const size_t n = s.probe_rows->size();
  const size_t row_scaled = std::max<size_t>(1, (n + 8191) / 8192);
  const size_t workers = std::min<size_t>({worker_count_, n, row_scaled});
  const size_t chunk = (n + workers - 1) / workers;
  // Cap eager striped materialization so many-to-many or wide-row joins cannot
  // blow past RSS / operator budgets (e.g. a 300-row self-join with 6 KiB pad
  // columns expanding to 30k x 12 KiB = 360 MiB before LIMIT or Projection).
  // When the cap trips, discard partial stripes and fall back seamlessly to
  // EmitNextMatch()'s O(1)-memory lazy streaming probe.
  static constexpr size_t kMaxStripedOutputBytes = 16ULL * 1024ULL * 1024ULL;
  QueryMemoryBudget& query_budget = QueryMemoryBudget::Global();
  std::atomic<size_t> total_bytes{0};
  std::atomic<bool> budget_exceeded{false};
  std::vector<std::vector<PositionedRow>> outs(workers);
  Status error{Status::kSuccess};
  // Leaf mutex: the two scoped_locks below live in disjoint catch blocks and
  // guard only `error`. They are never nested and no other mutex is taken while
  // this one is held, so there is no lock-order inversion here.
  std::mutex error_mutex;
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  const size_t active_workers = (n + chunk - 1) / chunk;
  RETURN_IF_FAIL(RunParallelTasks(active_workers, [&](size_t worker) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
    const size_t begin = worker * chunk;
    const size_t end = std::min(n, begin + chunk);
    std::string scratch;
    size_t chain_iter = 0;
    for (size_t i = begin; i < end; ++i) {
      if ((i & 4095U) == 0) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          std::scoped_lock lock(error_mutex);
          if (error == Status::kSuccess) {
            error = ts;
          }
          return;
        }
      }
      if (budget_exceeded.load(std::memory_order_relaxed)) {
        break;
      }
      PrefetchProbeRow(*s.probe_rows, i + 8);
      const PositionedRow& probe = (*s.probe_rows)[i];
      const KeyRef k = KeyOf(probe.first, *s.probe_cols, s.key_mode,
                             s.int_mode_type, &scratch, NullSafeArg());
      if (!k.valid) {
        continue;
      }
      const size_t shard =
          s.shard_bits == 0 ? 0 : k.hash >> (64 - s.shard_bits);
      const JoinHashIndex& table = s.shards[shard];
      for (size_t e = table.Find(k.hash, k.int_key, k.byte_key);
           e != JoinHashIndex::kNil; e = table.ChainNext(e)) {
        if ((chain_iter++ & 4095U) == 0) {
          if (const Status ts = Transaction::CheckThreadStatementTimeout();
              ts != Status::kSuccess) {
            std::scoped_lock lock(error_mutex);
            if (error == Status::kSuccess) {
              error = ts;
            }
            return;
          }
        }
        const PositionedRow& b = (*s.build_rows)[table.RowIndex(e)];
        const size_t match_bytes =
            EstimateRowBytes(b.first) + EstimateRowBytes(probe.first);
        const size_t prev_total =
            total_bytes.fetch_add(match_bytes, std::memory_order_relaxed);
        const size_t next_total = prev_total + match_bytes;
        // `outs` is not yet charged to `query_budget`, so check whether
        // the accumulated uncharged output fits in remaining headroom
        // (and restore `total_bytes` on rejection).
        if (next_total > kMaxStripedOutputBytes ||
            !query_budget.CanReserve(next_total)) {
          total_bytes.fetch_sub(match_bytes, std::memory_order_relaxed);
          budget_exceeded.store(true, std::memory_order_relaxed);
          break;
        }
        if (s.left_builds) {
          outs[worker].emplace_back(b.first + probe.first, b.second);
        } else {
          outs[worker].emplace_back(probe.first + b.first, probe.second);
        }
      }
    }
  }));
  RETURN_IF_FAIL(error);
  if (budget_exceeded.load(std::memory_order_relaxed)) {
    return Status::kSuccess;
  }
  size_t output_bytes = 0;
  size_t out_iter = 0;
  for (const auto& stripe : outs) {
    for (const auto& item : stripe) {
      if ((out_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      output_bytes += EstimateRowBytes(item.first);
    }
  }
  if (!output_charge_.TryAdd(output_bytes)) {
    return Status::kSuccess;
  }
  join_matches_ = 0;
  for (const auto& stripe : outs) {
    join_matches_ += stripe.size();
  }
  s.stripe_outputs = std::move(outs);
  return Status::kSuccess;
}

Status HashJoin::MaterializeInMemory() {
  state_ = std::make_unique<JoinState>();
  if (DynamicFilterEligible()) {
    RETURN_IF_FAIL(MaterializeDynamicFilter());
  } else {
    RETURN_IF_FAIL(IntakeBothSides());
  }
  return MaterializeInMemoryTail();
}

Status HashJoin::MaterializeInMemoryTail() {
  JoinState& s = *state_;
  const bool left_spilled = s.left.Spilled();
  const bool right_spilled = s.right.Spilled();
  if (left_spilled && right_spilled) {
    RETURN_IF_FAIL(SetupBothSpilled());
  } else if (left_spilled || right_spilled) {
    RETURN_IF_FAIL(SetupOneSideSpilled());
  } else {
    RETURN_IF_FAIL(SetupInMemoryJoin());
  }

  return Status::kSuccess;
}

bool HashJoin::DynamicFilterEligible() const {
  if (!dynamic_filter_ || kind_ != JoinKind::kInner || pipelined_ ||
      state_ == nullptr || materialized_) {
    return false;
  }
  // A null-safe (IS NOT DISTINCT FROM) key matches NULL to NULL, so a filter
  // that rejects NULL probe keys would drop real matches. The build side's
  // NULL key domain would also have to be part of the filter.
  if (NullSafeArg() != nullptr) {
    return false;
  }
  if (mode_ == HashJoinMode::kHybrid) {
    return false;
  }
  // Single and composite equijoins over INT64/DATE/VARCHAR keys are eligible;
  // unsupported key types are skipped per column during filter construction.
  const std::vector<slot_t>& build_cols =
      dynamic_filter_build_left_ ? left_cols_ : right_cols_;
  const std::vector<slot_t>& probe_cols =
      dynamic_filter_build_left_ ? right_cols_ : left_cols_;
  return !build_cols.empty() && build_cols.size() == probe_cols.size();
}

Status HashJoin::MaterializeDynamicFilter() {
  JoinState& s = *state_;
  s.left.null_safe = nullptr;
  s.right.null_safe = nullptr;
  const bool build_left = dynamic_filter_build_left_;
  JoinState::Side& build = build_left ? s.left : s.right;
  JoinState::Side& probe = build_left ? s.right : s.left;
  Executor& build_child = build_left ? left_ : right_;
  Executor& probe_child = build_left ? right_ : left_;
  const std::vector<slot_t>& build_cols = build_left ? left_cols_ : right_cols_;
  const std::vector<slot_t>& probe_cols = build_left ? right_cols_ : left_cols_;

  // 1) Drain the build side first: the filter must describe its COMPLETE key
  //    domain before a single probe row is tested against it.
  JoinState::Consume(build_child.get(), build_cols, &build);
  if (build.child_status != Status::kSuccess) {
    return build.child_status;
  }
  if (build.spill_error != Status::kSuccess) {
    return build.spill_error;
  }

  // 2) Derive the filter(s). A spilled build side is an incomplete key domain,
  //    so no filter is published for it (the join still runs, just unpruned).
  std::vector<JoinState::FallbackFilter> fallback_filters;
  bool any_pushed = false;
  size_t total_keys = 0;
  std::string combined_desc;
  auto append_desc = [&](const std::string& desc) {
    if (!combined_desc.empty()) {
      combined_desc += "+";
    }
    combined_desc += desc;
  };

  if (!build.Spilled()) {
    const size_t key_count = build_cols.size();
    std::vector<ValueType> detected_types(key_count, ValueType::kNull);
    bool all_keys_tuple_compatible = (key_count >= 2);
    bool emitted_reject_all = false;

    for (size_t ki = 0; ki < key_count; ++ki) {
      const slot_t bcol = build_cols[ki];
      ValueType col_type = ValueType::kNull;
      bool col_supported = true;
      size_t detect_iter = 0;
      for (const PositionedRow& item : build.rows) {
        if ((detect_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        if (bcol >= item.first.Count()) {
          col_supported = false;
          break;
        }
        const Value& key = item.first[bcol];
        if (key.IsNull()) {
          continue;
        }
        if (key.IsUnsigned() || key.IsInterval() ||
            (key.type != ValueType::kInt64 && key.type != ValueType::kDate &&
             key.type != ValueType::kVarChar)) {
          col_supported = false;
          break;
        }
        if (col_type == ValueType::kNull) {
          col_type = key.type;
        } else if (col_type != key.type) {
          // A build column mixing types has no single comparison domain; leave
          // this key unfiltered.
          col_supported = false;
          break;
        }
      }
      if (!col_supported) {
        all_keys_tuple_compatible = false;
        continue;
      }
      detected_types[ki] = col_type;
      if (col_type == ValueType::kNull) {
        all_keys_tuple_compatible = false;
      }

      std::shared_ptr<const RuntimeFilterGroup> group;
      if (col_type == ValueType::kVarChar) {
        // Fold ASCII case so probe-side CI collation never causes false drops;
        // exact collated equality stays in the join.
        StringRuntimeFilterBuilder str_builder(/*case_insensitive=*/true);
        size_t build_iter = 0;
        for (const PositionedRow& item : build.rows) {
          if ((build_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          const Value& key = item.first[bcol];
          if (key.IsNull()) {
            str_builder.ObserveNull();
          } else {
            str_builder.Observe(key.value.varchar_value);
          }
        }
        group = str_builder.Build(/*allow_reject_all=*/true);
      } else {
        RuntimeFilterBuilder int_builder;
        int_builder.Reserve(build.rows.size());
        size_t build_iter = 0;
        for (const PositionedRow& item : build.rows) {
          if ((build_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          const Value& key = item.first[bcol];
          if (key.IsNull()) {
            int_builder.ObserveNull();
          } else {
            int_builder.Observe(key.value.int_value);
          }
        }
        // allow_reject_all: an empty or all-NULL build side makes this inner
        // equi-join empty, and a RejectAll filter lets the probe scan skip
        // everything instead of decoding rows that cannot match. Such a group
        // has no comparison domain, so it is publishable even when no build key
        // ever revealed the column's type.
        group = int_builder.Build(/*allow_reject_all=*/true);
        if (group != nullptr && !group->RejectsAll() &&
            col_type != ValueType::kInt64 && col_type != ValueType::kDate) {
          group.reset();
        }
      }

      if (group == nullptr || group->empty()) {
        continue;
      }
      const bool pushed =
          probe_child->AttachRuntimeFilter(group, probe_cols[ki], col_type);
      if (pushed) {
        any_pushed = true;
      } else {
        fallback_filters.push_back(JoinState::FallbackFilter{
            .group = group,
            .cols = {probe_cols[ki]},
            .types = {col_type},
            .is_composite = false,
            .rejects_all = group->RejectsAll(),
        });
      }
      total_keys += group->DistinctKeys();
      append_desc(group->Describe());
      if (group->RejectsAll()) {
        emitted_reject_all = true;
        break;
      }
    }

    // Tuple-level composite filter: eliminates cross-product false survivors
    // when multiple key columns are correlated (mirrors OOC pipeline engine).
    if (!emitted_reject_all && all_keys_tuple_compatible && key_count >= 2 &&
        build.rows.size() <=
            StringRuntimeFilterBuilder::kMaxTrackedStringKeys) {
      StringRuntimeFilterBuilder tuple_builder(/*case_insensitive=*/false);
      std::string tuple_buf;
      bool tuple_ok = true;
      size_t tuple_iter = 0;
      for (const PositionedRow& item : build.rows) {
        if ((tuple_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        tuple_buf.clear();
        bool any_null = false;
        for (size_t ki = 0; ki < key_count; ++ki) {
          const Value& v = item.first[build_cols[ki]];
          if (v.IsNull()) {
            any_null = true;
            break;
          }
          if (detected_types[ki] == ValueType::kInt64 ||
              detected_types[ki] == ValueType::kDate) {
            AppendTupleKeyInt64(&tuple_buf, v.value.int_value);
          } else if (detected_types[ki] == ValueType::kVarChar) {
            AppendTupleKeyString(&tuple_buf, v.value.varchar_value,
                                 /*case_insensitive=*/true);
          } else {
            tuple_ok = false;
            break;
          }
        }
        if (!tuple_ok) {
          break;
        }
        if (any_null) {
          tuple_builder.ObserveNull();
        } else {
          tuple_builder.Observe(tuple_buf);
        }
      }
      if (tuple_ok) {
        std::shared_ptr<const RuntimeFilterGroup> tuple_rf =
            tuple_builder.Build(/*allow_reject_all=*/true);
        if (tuple_rf != nullptr && !tuple_rf->empty()) {
          std::vector<bool> col_ci;
          col_ci.reserve(key_count);
          for (ValueType t : detected_types) {
            col_ci.push_back(t == ValueType::kVarChar);
          }
          const bool pushed = probe_child->AttachCompositeRuntimeFilter(
              tuple_rf, probe_cols, detected_types, col_ci);
          if (pushed) {
            any_pushed = true;
          } else {
            fallback_filters.push_back(JoinState::FallbackFilter{
                .group = tuple_rf,
                .cols = probe_cols,
                .types = detected_types,
                .is_composite = true,
                .rejects_all = tuple_rf->RejectsAll(),
            });
          }
          total_keys += tuple_rf->DistinctKeys();
          append_desc("tuple(" + tuple_rf->Describe() + ")");
        }
      }
    }
  }

  dynamic_filter_published_ = any_pushed;
  dynamic_filter_keys_ = total_keys;
  dynamic_filter_description_ = std::move(combined_desc);

  // 3) Drain the probe side, through the scan's own filter when it took one
  //    and through Consume for any unpushed fallback filters.
  JoinState::Consume(probe_child.get(), probe_cols, &probe, fallback_filters);
  dynamic_filter_forced_build_left_ = build_left;
  dynamic_filter_probe_rows_ = probe.seen_rows;
  dynamic_filter_rejected_ = probe.filtered_rows;
  dynamic_filter_null_rejected_ = probe.filtered_null_rows;
  if (probe.child_status != Status::kSuccess) {
    return probe.child_status;
  }
  if (probe.spill_error != Status::kSuccess) {
    return probe.spill_error;
  }
  return Status::kSuccess;
}

bool HashJoin::EmitNextMatch(Row* dst, RowPosition* rp) {
  JoinState& s = *state_;
  if (s.hybrid.active) {
    auto& h = s.hybrid;
    while (true) {
      if (h.match_entry != JoinHashIndex::kNil) {
        const size_t ri = h.cur_right_index.index.RowIndex(h.match_entry);
        h.match_entry = h.cur_right_index.index.ChainNext(h.match_entry);
        const PositionedRow& lp = h.cur_left[h.left_cursor - 1];
        *dst = lp.first + h.cur_right[ri];
        if (rp != nullptr) {
          *rp = lp.second;
        }
        ++join_matches_;
        return true;
      }
      if (h.left_cursor >= h.cur_left.size() && h.left_reader.has_value() &&
          !h.left_eof) {
        constexpr size_t kHybridLeftBatchRows = 64;
        h.cur_left.clear();
        h.left_cursor = 0;
        Row row;
        RowPosition pos;
        bool has_row = false;
        while (h.cur_left.size() < kHybridLeftBatchRows) {
          const Status st = h.left_reader->NextPositioned(&row, &pos, &has_row);
          if (st != Status::kSuccess) {
            s.spill_error = st;
            return false;
          }
          if (!has_row) {
            h.left_eof = true;
            h.left_reader.reset();
            break;
          }
          h.cur_left.emplace_back(std::move(row), pos);
        }
      }
      while (h.left_cursor < h.cur_left.size()) {
        if ((h.left_cursor & 4095U) == 0) {
          if (const Status ts = Transaction::CheckThreadStatementTimeout();
              ts != Status::kSuccess) {
            s.spill_error = ts;
            return false;
          }
        }
        const PositionedRow& lp = h.cur_left[h.left_cursor++];
        const KeyRef k =
            KeyOf(lp.first, left_cols_, h.cur_right_index.mode,
                  h.cur_right_index.int_type, &s.scratch, NullSafeArg());
        if (!k.valid) {
          continue;
        }
        const size_t first =
            h.cur_right_index.index.Find(k.hash, k.int_key, k.byte_key);
        if (first != JoinHashIndex::kNil) {
          h.match_entry = first;
          break;
        }
      }
      if (h.match_entry != JoinHashIndex::kNil) {
        continue;
      }
      if (h.left_reader.has_value() && !h.left_eof) {
        continue;
      }
      // Current block's left scan finished: release its memory before loading
      // the next right block of the same partition or advancing to the next
      // one.
      h.cur_left.clear();
      h.cur_left.shrink_to_fit();
      h.left_reader.reset();
      h.left_eof = false;
      h.cur_right.clear();
      h.cur_right.shrink_to_fit();
      h.cur_right_index = SideIndex{};
      h.resident_charge.ReleaseAll();
      h.left_cursor = 0;

      auto load_right_block = [&](size_t p) -> StatusOr<bool> {
        QueryMemoryCharge part_charge;
        Row r;
        size_t r_iter = 0;
        while (!h.right_eof) {
          if ((r_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          if (h.stashed_right.has_value()) {
            r = std::move(*h.stashed_right);
            h.stashed_right.reset();
          } else {
            bool has_r = false;
            RETURN_IF_FAIL(h.right_reader->Next(&r, &has_r));
            if (!has_r) {
              h.right_eof = true;
              break;
            }
          }
          if (!part_charge.TryAdd(EstimateRowBytes(r))) {
            if (h.cur_right.empty()) {
              const QueryMemoryBudget& budget = QueryMemoryBudget::Global();
              const size_t hard_limit = budget.Limit();
              const size_t used = budget.Used();
              const size_t row_bytes = EstimateRowBytes(r);
              if (hard_limit > 0 && used + row_bytes > hard_limit) {
                return StatusError(StatusCode::kMemoryLimitExceeded,
                                   "HashJoin hybrid right partition exceeds "
                                   "query memory budget");
              }
              // Single row fits within hard Limit() (inside the 80% soft
              // reserve margin): stream it as a 1-row block instead of
              // deadlocking or forcing budget over-commit.
              h.cur_right.push_back(std::move(r));
              break;
            }
            h.stashed_right = std::move(r);
            break;
          }
          h.cur_right.push_back(std::move(r));
        }
        if (h.cur_right.empty()) {
          return false;
        }
        StatusOr<SpillFile::RowReader> lr_or =
            h.left_spills[p].OpenPositionedReader();
        if (!lr_or.HasValue()) {
          h.cur_right.clear();
          return lr_or.GetStatus();
        }
        h.left_reader = lr_or.MoveValue();
        h.left_eof = false;
        h.resident_charge = std::move(part_charge);
        Status build_st = Status::kSuccess;
        h.cur_right_index = BuildSideIndex(
            h.cur_right, right_cols_, std::nullopt, NullSafeArg(), &build_st);
        if (build_st != Status::kSuccess) {
          h.cur_right.clear();
          h.left_reader.reset();
          h.resident_charge.ReleaseAll();
          return build_st;
        }
        return true;
      };

      bool loaded = false;
      if (h.right_reader.has_value() &&
          (!h.right_eof || h.stashed_right.has_value())) {
        StatusOr<bool> next_block = load_right_block(h.cur_part);
        if (!next_block.HasValue()) {
          s.spill_error = next_block.GetStatus();
          return false;
        }
        if (next_block.Value()) {
          loaded = true;
        }
      }
      while (!loaded && h.part_idx < h.left_spills.size()) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          s.spill_error = ts;
          return false;
        }
        const size_t p = h.part_idx++;
        if (h.left_spills[p].Empty() || h.right_spills[p].Empty()) {
          continue;
        }
        StatusOr<SpillFile::RowReader> rr_or =
            h.right_spills[p].OpenRowReader();
        if (!rr_or.HasValue()) {
          s.spill_error = rr_or.GetStatus();
          return false;
        }
        h.right_reader = rr_or.MoveValue();
        h.stashed_right.reset();
        h.right_eof = false;
        h.cur_part = p;
        StatusOr<bool> first_block = load_right_block(p);
        if (!first_block.HasValue()) {
          h.right_reader.reset();
          h.stashed_right.reset();
          h.right_eof = true;
          s.spill_error = first_block.GetStatus();
          return false;
        }
        if (first_block.Value()) {
          loaded = true;
          break;
        }
        h.right_reader.reset();
        h.stashed_right.reset();
        h.right_eof = true;
      }
      if (!loaded) {
        h.right_reader.reset();
        h.stashed_right.reset();
        h.right_eof = true;
        return false;
      }
    }
  }
  if (s.output_spill.active) {
    auto& osp = s.output_spill;
    if (osp.eof) {
      return false;
    }
    if (!osp.reader.has_value()) {
      StatusOr<SpillFile::RowReader> opened = osp.file.OpenPositionedReader();
      if (!opened.HasValue()) {
        s.spill_error = opened.GetStatus();
        return false;
      }
      osp.reader = opened.MoveValue();
    }
    RowPosition pos;
    bool has_row = false;
    const Status st = osp.reader->NextPositioned(dst, &pos, &has_row);
    if (st != Status::kSuccess) {
      s.spill_error = st;
      return false;
    }
    if (!has_row) {
      osp.eof = true;
      return false;
    }
    if (rp != nullptr) {
      *rp = pos;
    }
    return true;
  }
  if (!s.stripe_outputs.empty() || !s.part_outputs.empty()) {
    auto& queues = s.stripe_outputs.empty() ? s.part_outputs : s.stripe_outputs;
    while (s.queue_index < queues.size()) {
      auto& queue = queues[s.queue_index];
      if (s.queue_offset < queue.size()) {
        PositionedRow& item = queue[s.queue_offset++];
        *dst = std::move(item.first);
        if (rp != nullptr) {
          *rp = item.second;
        }
        return true;
      }
      if ((s.queue_index & 4095U) == 0) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          s.spill_error = ts;
          return false;
        }
      }
      ++s.queue_index;
      s.queue_offset = 0;
    }
    return false;
  }

  size_t probe_iter = 0;
  while (true) {
    if ((probe_iter++ & 4095U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        s.spill_error = ts;
        return false;
      }
    }
    // Nested-loop phase: stream the current probe row's linear matches over
    // the pre-encoded build keys (small build, outer still below the switch
    // threshold).
    if (s.nl_row_active) {
      while (s.nl_pos < s.linear_keys.size()) {
        if ((s.nl_pos & 4095U) == 0) {
          if (const Status ts = Transaction::CheckThreadStatementTimeout();
              ts != Status::kSuccess) {
            s.spill_error = ts;
            return false;
          }
        }
        const JoinState::LinearKey& b = s.linear_keys[s.nl_pos];
        const size_t build_index = s.nl_pos;
        ++s.nl_pos;
        if (s.nl_probe_valid && b.valid && b.hash == s.nl_probe_hash &&
            b.bytes == s.nl_probe_bytes) {
          const PositionedRow& probe = (*s.probe_rows)[s.probe_index];
          const PositionedRow& build_row = (*s.build_rows)[build_index];
          s.nl_row_matched = true;
          if (s.left_builds) {
            *dst = build_row.first + probe.first;
            if (rp != nullptr) {
              *rp = build_row.second;
            }
          } else {
            *dst = probe.first + build_row.first;
            if (rp != nullptr) {
              *rp = probe.second;
            }
          }
          ++join_matches_;
          return true;
        }
      }
      if (runtime_filter_active_ && !s.nl_row_matched) {
        ++probe_rows_rejected_;
        if (s.nl_probe_null) {
          ++probe_rows_null_rejected_;
        }
      }
      s.nl_row_active = false;
      s.have_probe_row = false;
      continue;
    }
    if (s.have_probe_row && s.cur_entry != JoinHashIndex::kNil) {
      const PositionedRow& probe = s.probe_spills != nullptr
                                       ? s.spill_cache[s.probe_index]
                                       : (*s.probe_rows)[s.probe_index];
      const PositionedRow& b =
          (*s.build_rows)[s.shards[s.cur_shard].RowIndex(s.cur_entry)];
      if (s.left_builds) {
        *dst = b.first + probe.first;
        if (rp != nullptr) {
          *rp = b.second;
        }
      } else {
        *dst = probe.first + b.first;
        if (rp != nullptr) {
          *rp = probe.second;
        }
      }
      s.cur_entry = s.shards[s.cur_shard].ChainNext(s.cur_entry);
      ++join_matches_;
      return true;
    }
    if (!FetchNextProbe()) {
      if (s.defer_build) {
        // The outer never crossed the threshold: the join completes entirely
        // in its nested-loop phase (no hash build was ever needed).
        s.defer_build = false;
        adaptive_stayed_nested_loop_ = true;
      }
      return false;
    }
    const PositionedRow& probe = s.probe_spills != nullptr
                                     ? s.spill_cache[s.probe_index]
                                     : (*s.probe_rows)[s.probe_index];
    if (s.defer_build) {
      if (++s.nl_seen > kNestedLoopProbeLimit) {
        // Adaptive switch: the outer cardinality surprise makes linear
        // probing too expensive; build the hash index and continue indexed.
        const Status build_status = BuildShards();
        if (build_status != Status::kSuccess) {
          materialize_failed_ = true;
          materialize_error_ = build_status;
          FailWith(build_status);
          return false;
        }
        s.defer_build = false;
        adaptive_switched_ = true;
      } else {
        s.nl_row_active = true;
        s.nl_row_matched = false;
        s.nl_pos = 0;
        s.nl_probe_valid = EncodeJoinKeyInto(probe.first, *s.probe_cols,
                                             &s.nl_probe_bytes, NullSafeArg());
        s.nl_probe_null = std::ranges::any_of(*s.probe_cols, [&](slot_t col) {
          return probe.first[col].IsNull();
        });
        s.nl_probe_hash = s.nl_probe_valid ? HashBytesKey(s.nl_probe_bytes) : 0;
        continue;
      }
    }
    if (s.probe_spills == nullptr) {
      PrefetchProbeRow(*s.probe_rows, s.probe_cursor + 8);
    }
    const KeyRef k = KeyOf(probe.first, *s.probe_cols, s.key_mode,
                           s.int_mode_type, &s.scratch, NullSafeArg());
    if (!k.valid) {
      if (runtime_filter_active_) {
        ++probe_rows_rejected_;
        if (std::ranges::any_of(*s.probe_cols, [&](slot_t col) {
              return probe.first[col].IsNull();
            })) {
          ++probe_rows_null_rejected_;
        }
      }
      continue;
    }
    s.cur_shard = ShardOf(k.hash);
    s.cur_entry = s.shards[s.cur_shard].Find(k.hash, k.int_key, k.byte_key);
    if (runtime_filter_active_ && s.cur_entry == JoinHashIndex::kNil) {
      ++probe_rows_rejected_;
    }
  }
}

Status HashJoin::MaterializeHybrid() {
  state_ = std::make_unique<JoinState>();
  auto& h = state_->hybrid;

  // P1824: honor the planner-wired partition count; the local constant is a
  // pure implementation detail.
  const size_t partitions = HybridPartitions();
  const auto partition_of = [partitions](std::string_view key) {
    return HashBytesKey(key) % partitions;
  };

  std::vector<Row> resident_right;
  std::vector<PositionedRow> resident_left;
  DataChunk batch;
  std::vector<SpillFile> right_spill(partitions);
  std::vector<SpillFile> left_spill(partitions);
  std::string key;

  bool resident_reserved = false;
  size_t right_total_rows = 0;
  size_t left_total_rows = 0;
  size_t hybrid_peak_bytes = 0;
  size_t right_iter = 0;
  while (right_->NextBatch(&batch) != 0) {
    if (!resident_reserved && batch.Size() > 0) {
      resident_right.reserve(std::max(batch.Size(), kDefaultVectorSize));
      resident_reserved = true;
    }
    for (size_t i = 0; i < batch.Size(); ++i) {
      if ((right_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      Row row = batch.RowAt(i);
      if (!EncodeJoinKeyInto(row, right_cols_, &key, NullSafeArg())) {
        continue;
      }
      ++right_total_rows;
      const size_t part = partition_of(key);
      const size_t bytes = EstimateRowBytes(row);
      if (part == 0 && right_spill[0].Empty() &&
          h.resident_charge.TryAdd(bytes)) {
        hybrid_peak_bytes =
            std::max(hybrid_peak_bytes, h.resident_charge.Bytes());
        resident_right.push_back(std::move(row));
      } else {
        if (Status st_sp = right_spill[part].Append(row);
            st_sp != Status::kSuccess) {
          return st_sp;
        }
      }
    }
  }
  RETURN_IF_FAIL(right_->GetStatus());

  size_t left_iter = 0;
  while (left_->NextBatch(&batch) != 0) {
    for (size_t i = 0; i < batch.Size(); ++i) {
      if ((left_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      Row row = batch.RowAt(i);
      const RowPosition position = batch.PositionAt(i);
      if (!EncodeJoinKeyInto(row, left_cols_, &key, NullSafeArg())) {
        continue;
      }
      ++left_total_rows;
      const size_t part = partition_of(key);
      const size_t bytes = EstimateRowBytes(row);
      if (part == 0 && right_spill[0].Empty() && left_spill[0].Empty() &&
          h.resident_charge.TryAdd(bytes)) {
        hybrid_peak_bytes =
            std::max(hybrid_peak_bytes, h.resident_charge.Bytes());
        resident_left.emplace_back(std::move(row), position);
      } else {
        if (Status st_sp = left_spill[part].Append(row, position);
            st_sp != Status::kSuccess) {
          return st_sp;
        }
      }
    }
  }
  RETURN_IF_FAIL(left_->GetStatus());

  // If either side of partition 0 overflowed to disk, spill the resident prefix
  // too so partition 0 is joined uniformly from disk; otherwise stream
  // partition 0 directly from memory without ever materializing `output_`.
  const bool part0_resident = right_spill[0].Empty() && left_spill[0].Empty();
  if (!part0_resident) {
    size_t spill_iter = 0;
    for (const Row& right_row : resident_right) {
      if ((spill_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      if (Status st_sp = right_spill[0].Append(right_row);
          st_sp != Status::kSuccess) {
        return st_sp;
      }
    }
    for (const PositionedRow& left_row : resident_left) {
      if ((spill_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      if (Status st_sp = left_spill[0].Append(left_row.first, left_row.second);
          st_sp != Status::kSuccess) {
        return st_sp;
      }
    }
    resident_right.clear();
    resident_right.shrink_to_fit();
    resident_left.clear();
    resident_left.shrink_to_fit();
    h.resident_charge.ReleaseAll();
  }

  size_t non_empty_spills = 0;
  for (size_t i = 0; i < partitions; ++i) {
    if ((i & 4095U) == 0) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    if (Status st_sp = left_spill[i].FinishWriting();
        st_sp != Status::kSuccess) {
      return st_sp;
    }
    if (Status st_sp = right_spill[i].FinishWriting();
        st_sp != Status::kSuccess) {
      return st_sp;
    }
    if (!left_spill[i].Empty() || !right_spill[i].Empty()) {
      ++non_empty_spills;
    }
  }
  actual_build_rows_ = right_total_rows;
  actual_probe_rows_ = left_total_rows;
  memory_peak_bytes_ = std::max(memory_peak_bytes_, hybrid_peak_bytes);
  spill_partition_count_ = non_empty_spills;

  h.left_spills = std::move(left_spill);
  h.right_spills = std::move(right_spill);
  if (part0_resident && !resident_left.empty() && !resident_right.empty()) {
    h.cur_left = std::move(resident_left);
    h.cur_right = std::move(resident_right);
    Status build_st = Status::kSuccess;
    h.cur_right_index = BuildSideIndex(h.cur_right, right_cols_, std::nullopt,
                                       NullSafeArg(), &build_st);
    RETURN_IF_FAIL(build_st);
    h.part_idx = 1;
  } else {
    resident_left.clear();
    resident_right.clear();
    h.resident_charge.ReleaseAll();
    h.part_idx = part0_resident ? 1 : 0;
  }
  h.left_cursor = 0;
  h.match_entry = JoinHashIndex::kNil;
  h.active = true;
  return Status::kSuccess;
}

void HashJoin::Dump(std::ostream& o, int indent) const {
  std::stringstream ss;
  ss << "left: {";
  for (size_t i = 0; i < left_cols_.size(); ++i) {
    if (0 < i) {
      ss << ", ";
    }
    ss << left_cols_[i];
  }
  ss << "} right: {";
  for (size_t i = 0; i < right_cols_.size(); ++i) {
    if (0 < i) {
      ss << ", ";
    }
    ss << right_cols_[i];
  }
  ss << "}";
  // Annotations that must read as part of the operator name (a multi-relation
  // EXPLAIN expects `HashJoin keys=2`, `HashJoin null_safe=true`).
  std::stringstream tags;
  if (any_null_safe_) {
    tags << " null_safe=true";
  }
  if (left_cols_.size() != 1) {
    tags << " keys=" << left_cols_.size();
  }
  std::string tail;
  if (residual_note_) {
    std::string text = residual_note_->ToString();
    if (text.size() >= 2 && text.front() == '(' && text.back() == ')') {
      text = text.substr(1, text.size() - 2);
    }
    tail = " residual: " + text;
  }
  if (kind_ == JoinKind::kSemi) {
    o << "SemiHashJoin" << tags.str() << tail << ": " << ss.str() << "\n"
      << Indent(static_cast<size_t>(indent) + 2);
  } else if (kind_ == JoinKind::kAnti) {
    o << "AntiHashJoin" << tags.str() << tail << ": " << ss.str() << "\n"
      << Indent(static_cast<size_t>(indent) + 2);
  } else if (kind_ == JoinKind::kNullAwareAnti) {
    o << "NullAwareAntiHashJoin" << tags.str() << tail << ": " << ss.str()
      << "\n"
      << Indent(static_cast<size_t>(indent) + 2);
  } else if (kind_ == JoinKind::kLeftOuter) {
    o << "LeftHashJoin" << tags.str() << tail << ": " << ss.str() << "\n"
      << Indent(static_cast<size_t>(indent) + 2);
  } else if (kind_ == JoinKind::kRightOuter) {
    o << "RightHashJoin" << tags.str() << tail << ": " << ss.str() << "\n"
      << Indent(static_cast<size_t>(indent) + 2);
  } else if (kind_ == JoinKind::kFullOuter) {
    o << "FullHashJoin" << tags.str() << tail << ": " << ss.str() << "\n"
      << Indent(static_cast<size_t>(indent) + 2);
  } else if (kind_ == JoinKind::kMark) {
    o << "MarkHashJoin" << tags.str() << tail << ": " << ss.str() << "\n"
      << Indent(static_cast<size_t>(indent) + 2);
  } else if (kind_ == JoinKind::kSingle) {
    o << "SingleHashJoin" << tags.str() << tail << ": " << ss.str() << "\n"
      << Indent(static_cast<size_t>(indent) + 2);
  } else if (mode_ == HashJoinMode::kHybrid) {
    o << "HybridHashJoin" << tags.str() << tail << " (" << worker_count_
      << " workers): " << ss.str() << "\n"
      << Indent(static_cast<size_t>(indent) + 2);
  } else if (pipelined_) {
    o << "PartitionedHashJoin" << tags.str() << tail << " (pipelined, "
      << worker_count_
      << " workers, build:" << (build_left_side_ ? "left" : "right")
      << "): " << ss.str() << "\n"
      << Indent(static_cast<size_t>(indent) + 2);
  } else {
    o << "PartitionedHashJoin" << tags.str() << tail << " (" << worker_count_
      << " workers): " << ss.str() << "\n"
      << Indent(static_cast<size_t>(indent) + 2);
  }
  left_->Dump(o, indent + 2);
  o << "\n" << Indent(static_cast<size_t>(indent) + 2);
  right_->Dump(o, indent + 2);
  if (materialized_ && semi_reduction_ &&
      (kind_ == JoinKind::kSemi || kind_ == JoinKind::kAnti ||
       kind_ == JoinKind::kNullAwareAnti)) {
    // The hash semi reduction line (Phase 2 "Hash Semi Reduction"):
    // `status` says which intake ran -- probe_key_domain, empty_probe_domain
    // or fallback=domain_cap -- and the counters say what it bought.
    o << "\n"
      << Indent(static_cast<size_t>(indent)) << "SemiReduction "
      << semi_reduction_description_
      << " probe_keys=" << semi_reduction_probe_keys_
      << " build_rows=" << semi_reduction_build_rows_
      << " build_rows_kept=" << semi_reduction_build_rows_kept_
      << " build_rows_pruned=" << SemiReductionBuildRowsPruned()
      << " duplicate_keys_pruned=" << semi_reduction_duplicate_keys_;
  }
  if (materialized_ && kind_ == JoinKind::kInner) {
    o << "\n"
      << Indent(static_cast<size_t>(indent))
      << "HashJoin actual_build_rows=" << actual_build_rows_
      << " actual_probe_rows=" << actual_probe_rows_
      << " join_matches=" << join_matches_;
    o << "\n"
      << Indent(static_cast<size_t>(indent))
      << "MemoryPeak bytes=" << memory_peak_bytes_
      << " spill_partitions=" << spill_partition_count_;
    if (runtime_filter_active_) {
      o << "\n"
        << Indent(static_cast<size_t>(indent))
        << "RuntimeFilter type=exact_set keys=" << runtime_filter_keys_ << "\n"
        << Indent(static_cast<size_t>(indent))
        << "probe_rows_rejected=" << probe_rows_rejected_ << "\n"
        << Indent(static_cast<size_t>(indent))
        << "probe_rows_null_rejected=" << probe_rows_null_rejected_;
    }
    if (dynamic_filter_published_ || dynamic_filter_rejected_ != 0) {
      // The dynamic filter is the join-published half of Phase 2
      // "Dynamic Filter Join / SIP / Bloom"; `pushdown` says whether the probe
      // scan applied it before row decode or the join applied it while
      // consuming the probe side.
      o << "\n"
        << Indent(static_cast<size_t>(indent)) << "DynamicFilter build_side="
        << (dynamic_filter_build_left_ ? "left" : "right")
        << " published=" << (dynamic_filter_published_ ? "scan" : "join") << " "
        << dynamic_filter_description_ << "\n"
        << Indent(static_cast<size_t>(indent))
        << "probe_rows_scanned=" << dynamic_filter_probe_rows_
        << " probe_rows_pruned=" << dynamic_filter_rejected_ << "\n"
        << Indent(static_cast<size_t>(indent))
        << "probe_rows_null_rejected=" << dynamic_filter_null_rejected_;
    }
    if (adaptive_switched_) {
      o << "\n"
        << Indent(static_cast<size_t>(indent))
        << "AdaptiveJoin initial=NestedLoop final=HashJoin"
        << "\n"
        << Indent(static_cast<size_t>(indent))
        << "switch_reason=outer_rows_exceeded_threshold";
    } else if (adaptive_stayed_nested_loop_) {
      o << "\n"
        << Indent(static_cast<size_t>(indent))
        << "AdaptiveJoin initial=NestedLoop final=NestedLoop"
        << "\n"
        << Indent(static_cast<size_t>(indent))
        << "switch_reason=outer_rows_below_threshold";
    }
  }
}

size_t HashJoin::MaterializedRowCount() const {
  if (!output_.empty()) {
    return output_.size();
  }
  if (state_) {
    if (state_->hybrid.active) {
      return actual_build_rows_ + actual_probe_rows_;
    }
    if (state_->build_rows != nullptr) {
      return state_->build_rows->size();
    }
    return state_->right.rows.size() + state_->left.rows.size();
  }
  return 0;
}

size_t HashJoin::MaterializedBytes() const {
  if (output_charge_.Bytes() > 0) {
    return output_charge_.Bytes();
  }
  if (state_) {
    return state_->left.charge.Bytes() + state_->right.charge.Bytes() +
           state_->hybrid.resident_charge.Bytes();
  }
  return 0;
}

}  // namespace tinylamb
