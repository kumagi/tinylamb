/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "type/collation.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <memory>
#include <mutex>
#include <new>
#include <vector>

namespace tinylamb {
namespace {

using EnumSpan = std::span<const std::pair<std::string_view, int>>;

struct EnumTable {
  std::vector<std::pair<std::string, int>> entries;
  std::string prefix, band_upper;
  size_t min_len{0}, max_len{0};
};

std::mutex& EnumMutex() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory)
  static auto* mu = new std::mutex();
  return *mu;
}

constinit std::atomic<const EnumTable*> g_active_enum{nullptr};

const EnumTable* ActiveEnumTable() noexcept {
  return UNLIKELY(HasComplianceEnumRanks())
             ? g_active_enum.load(std::memory_order_acquire)
             : nullptr;
}

void PublishEnumTable(const EnumTable* t) {
  g_active_enum.store(t, std::memory_order_release);
  Value::SetComplianceEnumOrderingEnabled(t != nullptr && !t->entries.empty());
}

const EnumTable* InstallEnumRanks(EnumSpan members) {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory)
  static auto* history = new std::vector<std::unique_ptr<const EnumTable>>();
  const std::scoped_lock<std::mutex> lock(EnumMutex());
  const EnumTable* prev = g_active_enum.load(std::memory_order_relaxed);
  const EnumTable* next = nullptr;
  if (!members.empty()) {
    auto t = std::make_unique<EnumTable>();
    t->entries.reserve(members.size());
    t->prefix.assign(members.front().first);
    t->min_len = t->max_len = t->prefix.size();
    for (const auto& [s, rank] : members) {
      t->min_len = std::min(t->min_len, s.size());
      t->max_len = std::max(t->max_len, s.size());
      size_t k = 0;
      while (k < t->prefix.size() && k < s.size() && t->prefix[k] == s[k]) {
        ++k;
      }
      t->prefix.resize(k);
      t->entries.emplace_back(std::string(s), rank);
    }
    if (const size_t p = t->prefix.find_last_not_of(static_cast<char>(0xFFU));
        p != std::string::npos) {
      t->band_upper = t->prefix.substr(0, p + 1);
      auto& back = t->band_upper.back();
      back = static_cast<char>(static_cast<unsigned char>(back) + 1U);
    }
    next = history->emplace_back(std::move(t)).get();
  }
  PublishEnumTable(next);
  return prev;
}

bool InEnumBand(const EnumTable* t, std::string_view v) noexcept {
  return t != nullptr && v.size() >= t->min_len && v.size() <= t->max_len &&
         v.starts_with(t->prefix);
}

int LookupEnumRank(const EnumTable* t, std::string_view v) noexcept {
  if (InEnumBand(t, v)) [[unlikely]] {
    for (const auto& [spelling, rank] : t->entries) {
      if (spelling == v) {
        return rank;
      }
    }
  }
  return -1;
}

template <typename T>
constexpr int Cmp3(T a, T b) noexcept {
  return static_cast<int>(a > b) - static_cast<int>(a < b);
}

int CompareAsciiCi(std::string_view left, std::string_view right) noexcept {
  const size_t n = std::min(left.size(), right.size());
  size_t i = 0;
  for (; i + 8 <= n; i += 8) {
    uint64_t lw = 0, rw = 0;
    std::memcpy(&lw, left.data() + i, sizeof(lw));
    std::memcpy(&rw, right.data() + i, sizeof(rw));
    if (AsciiToLowerWord(lw) != AsciiToLowerWord(rw)) {
      break;
    }
  }
  for (; i < n; ++i) {
    const auto lc = static_cast<unsigned char>(AsciiToLower(left[i]));
    const auto rc = static_cast<unsigned char>(AsciiToLower(right[i]));
    if (lc != rc) {
      return Cmp3(lc, rc);
    }
  }
  return Cmp3(left.size(), right.size());
}

bool IsCollatableText(const Value& v) {
  return v.type == ValueType::kVarChar && !v.IsJson();
}

Collation EffectiveSortCollation(Collation key, const Value& value) {
  const Collation tag = CollationOf(value);
  return tag != Collation::kNone   ? tag
         : key != Collation::kNone ? key
                                   : Collation::kBinary;
}

}  // namespace

void RegisterComplianceEnumRanks(EnumSpan ranked_members) {
  (void)InstallEnumRanks(ranked_members);
}
void ClearComplianceEnumRanks() { (void)InstallEnumRanks({}); }
ScopedComplianceEnumRanks::ScopedComplianceEnumRanks(EnumSpan ranked_members)
    : previous_(InstallEnumRanks(ranked_members)) {}
ScopedComplianceEnumRanks::~ScopedComplianceEnumRanks() {
  const std::scoped_lock<std::mutex> lock(EnumMutex());
  PublishEnumTable(static_cast<const EnumTable*>(previous_));
}

int EnumRank(std::string_view value) {
  return LookupEnumRank(ActiveEnumTable(), value);
}
bool MayBeComplianceEnumSpelling(std::string_view value) noexcept {
  return InEnumBand(ActiveEnumTable(), value);
}

bool VarCharBandMayContainComplianceEnum(std::string_view lower_inclusive,
                                         bool has_lower,
                                         std::string_view upper_inclusive,
                                         bool has_upper) noexcept {
  const auto* t = ActiveEnumTable();
  return t != nullptr && !t->entries.empty() &&
         (t->prefix.empty() || ((!has_upper || upper_inclusive >= t->prefix) &&
                                (!has_lower || t->band_upper.empty() ||
                                 lower_inclusive < t->band_upper)));
}

bool AppendComplianceEnumSortKey(std::string_view value, std::string* out) {
  const auto* t = ActiveEnumTable();
  const int rank = LookupEnumRank(t, value);
  if (rank < 0) {
    return false;
  }
  out->push_back(static_cast<char>(ValueType::kVarChar));
  out->append(t->prefix);
  out->push_back(static_cast<char>(static_cast<unsigned char>(rank)));
  return true;
}

std::string_view CollationName(Collation collation) {
  return collation == Collation::kBinary            ? "binary"
         : collation == Collation::kCaseInsensitive ? "und:ci"
                                                    : "";
}

Collation CollationFromName(std::string_view spec) {
  return spec.empty()
             ? Collation::kNone
             : CollationOfSpec(spec).value_or(Collation::kCaseInsensitive);
}

std::optional<Collation> CollationOfSpec(std::string_view spec) {
  return CompareAsciiCi(spec, "binary") == 0 ? std::optional(Collation::kBinary)
         : CompareAsciiCi(spec, "und:ci") == 0
             ? std::optional(Collation::kCaseInsensitive)
             : std::nullopt;
}

Collation ResolveCollation(const Value& left, const Value& right) {
  return ResolveCollation(CollationOf(left), CollationOf(right));
}
std::string FoldCaseForCollation(std::string_view s) { return AsciiToLower(s); }

Value ApplyCollation(const Value& value, Collation collation) {
  if (collation != Collation::kCaseInsensitive || !IsCollatableText(value)) {
    return value;
  }
  const uint8_t tag = value.Collation() != 0
                          ? value.Collation()
                          : static_cast<uint8_t>(Collation::kCaseInsensitive);
  return Value(AsciiToLower(value.value.varchar_value)).WithCollation(tag);
}
Value ApplyKeyCollation(const Value& value, Collation key_collation) {
  return ApplyCollation(value,
                        ResolveCollation(key_collation, CollationOf(value)));
}

namespace {

// Sets `*out` to `v` without its collation tags, or leaves it empty when `v`
// has none.
Status StripCollationsRec(  // NOLINT(misc-no-recursion)
    const Value& v, size_t depth, std::optional<Value>* out) {
  if (!v.IsArray() && !v.IsStruct()) {
    if (IsCollatableText(v) && CollationOf(v) != Collation::kNone) {
      *out = v.WithCollation(0);
    }
    return Status::kSuccess;
  }
  if (depth >= Value::kMaxArrayNestingDepth) {
    return StatusError(StatusCode::kTooBigData,
                       "container nesting depth exceeds persistence limit");
  }
  if (v.IsArray()) {
    std::optional<std::vector<Value>> elements;
    for (size_t i = 0; i < v.ArrayElements().size(); ++i) {
      std::optional<Value> part;
      RETURN_IF_FAIL(
          StripCollationsRec(v.ArrayElements()[i], depth + 1, &part));
      if (part) {
        if (!elements) {
          elements = v.ArrayElements();
        }
        (*elements)[i] = std::move(*part);
      }
    }
    if (elements) {
      *out = Value::Array(std::move(*elements), v.ArrayElementSqlType());
    }
    return Status::kSuccess;
  }
  std::optional<std::vector<std::pair<std::string, Value>>> fields;
  for (size_t i = 0; i < v.StructFields().size(); ++i) {
    std::optional<Value> part;
    RETURN_IF_FAIL(
        StripCollationsRec(v.StructFields()[i].second, depth + 1, &part));
    if (part) {
      if (!fields) {
        fields = v.StructFields();
      }
      (*fields)[i].second = std::move(*part);
    }
  }
  if (fields) {
    *out = Value::Struct(std::move(*fields));
  }
  return Status::kSuccess;
}

}  // namespace

Status StripNestedCollations(Value* value) {
  if (!value->IsArray() && !value->IsStruct()) {
    return Status::kSuccess;
  }
  std::optional<Value> stripped;
  RETURN_IF_FAIL(StripCollationsRec(*value, /*depth=*/0, &stripped));
  if (stripped) {
    *value = std::move(*stripped);
  }
  return Status::kSuccess;
}

int CompareVarCharForOrderBy(std::string_view left, std::string_view right,
                             bool case_insensitive) noexcept {
  if (case_insensitive) {
    return CompareAsciiCi(left, right);
  }
  if (const auto* t = ActiveEnumTable(); t != nullptr) [[unlikely]] {
    const int lr = LookupEnumRank(t, left), rr = LookupEnumRank(t, right);
    if (lr >= 0 && rr >= 0) {
      return Cmp3(lr, rr);
    }
    if (lr >= 0 || rr >= 0) {
      const int rank = lr >= 0 ? lr : rr;
      assert(rank >= 0 && rank <= 127);
      const std::string_view raw = lr >= 0 ? right : left, pfx = t->prefix;
      int c = Cmp3(pfx.compare(raw.substr(0, pfx.size())), 0);
      if (c == 0) {
        c = raw.size() == pfx.size()
                ? 1
                : Cmp3(static_cast<unsigned char>(rank),
                       static_cast<unsigned char>(raw[pfx.size()]));
        c = c != 0 ? c : Cmp3(pfx.size() + 1, raw.size());
      }
      return lr >= 0 ? c : -c;
    }
  }
  return Cmp3(left.compare(right), 0);
}

namespace {

// Text whose sides fold independently: compare(canonical(l), canonical(r)).
int CompareTextFolds(const Value& left, bool left_ci, const Value& right,
                     bool right_ci) noexcept {
  const std::string_view l = left.value.varchar_value;
  const std::string_view r = right.value.varchar_value;
  if (left_ci && right_ci) {
    return CompareAsciiCi(l, r);
  }
  if (HasComplianceEnumRanks()) [[unlikely]] {
    // Rank order is not byte order, so keep the two domains apart.
    return left_ci ? 1 : -1;
  }
  return Cmp3(CompareFoldedVarChar(l, left_ci, r, right_ci), 0);
}

// `lhs_coll` / `rhs_coll` are the collations each side folds under.
int CompareUnderCollationRec(const Value& left,  // NOLINT(misc-no-recursion)
                             Collation lhs_coll, const Value& right,
                             Collation rhs_coll, size_t depth) {
  if (left.IsNull() || right.IsNull()) {
    return (left.IsNull() && right.IsNull()) ? 0 : (left.IsNull() ? -1 : 1);
  }
  if (left.type == ValueType::kVarChar && right.type == ValueType::kVarChar) {
    const bool lci =
        lhs_coll == Collation::kCaseInsensitive && IsCollatableText(left);
    const bool rci =
        rhs_coll == Collation::kCaseInsensitive && IsCollatableText(right);
    if (lci || rci) {
      return CompareTextFolds(left, lci, right, rci);
    }
  }
  if ((left.type == ValueType::kStruct || left.type == ValueType::kArray) &&
      left.type == right.type && depth <= Value::kMaxArrayNestingDepth) {
    const bool is_array = left.type == ValueType::kArray;
    if (is_array && left.ArrayElementSqlType() != right.ArrayElementSqlType()) {
      const int tc =
          CompareForOrderBy(Value::Array({}, left.ArrayElementSqlType()),
                            Value::Array({}, right.ArrayElementSqlType()));
      if (tc != 0) {
        return tc;
      }
    }
    const size_t na =
        is_array ? left.ArrayElements().size() : left.StructFields().size();
    const size_t nb =
        is_array ? right.ArrayElements().size() : right.StructFields().size();
    const size_t n = std::min(na, nb);
    for (size_t i = 0; i < n; ++i) {
      const Value& l =
          is_array ? left.ArrayElements()[i] : left.StructFields()[i].second;
      const Value& r =
          is_array ? right.ArrayElements()[i] : right.StructFields()[i].second;
      // Resolving one collation per pair would not be transitive here: 'B' ~
      // ci 'b' and 'a' < ci 'b' while 'B' < 'a'.
      const int c = CompareUnderCollationRec(l, CollationOf(l), r,
                                             CollationOf(r), depth + 1);
      if (c != 0) {
        return c;
      }
    }
    return Cmp3(na, nb);
  }
  return CompareForOrderBy(left, right);
}
}  // namespace

int CompareWithCollation(const Value& left, const Value& right) {
  return CompareUnderCollation(left, right, ResolveCollation(left, right));
}
int CompareUnderCollation(const Value& left, const Value& right,
                          Collation collation) {
  return CompareUnderCollationRec(left, collation, right, collation,
                                  /*depth=*/0);
}

bool EqualUnderCollation(const Value& left, const Value& right) {
  if (left.IsNull() || right.IsNull()) {
    return left.IsNull() && right.IsNull();
  }
  if (left.type != right.type) {
    return left == right;
  }
  if (ResolveCollation(left, right) == Collation::kCaseInsensitive &&
      IsCollatableText(left) && IsCollatableText(right)) {
    const std::string_view l = left.value.varchar_value;
    const std::string_view r = right.value.varchar_value;
    return l.size() == r.size() && CompareAsciiCi(l, r) == 0;
  }
  if (left.type == ValueType::kStruct) {
    return left.StructFields().size() == right.StructFields().size() &&
           CompareWithCollation(left, right) == 0;
  }
  if (left.type == ValueType::kArray) {
    return left.ArrayElements().size() == right.ArrayElements().size() &&
           CompareWithCollation(left, right) == 0;
  }
  return left == right;
}

Status SortKeyOrder::ObserveAt(  // NOLINT(misc-no-recursion)
    const Value& value, Collation key, size_t depth, Domain* domain) {
  if (value.IsNull() || depth > Value::kMaxArrayNestingDepth) {
    return Status::kSuccess;
  }
  if (value.type == ValueType::kStruct) {
    const auto& fields = value.StructFields();
    if (domain->parts.size() < fields.size()) {
      domain->parts.resize(fields.size());
    }
    for (size_t i = 0; i < fields.size(); ++i) {
      RETURN_IF_FAIL(ObserveAt(fields[i].second, Collation::kNone, depth + 1,
                               &domain->parts[i]));
    }
    return Status::kSuccess;
  }
  if (value.type == ValueType::kArray) {
    if (domain->parts.empty()) {
      domain->parts.resize(1);
    }
    for (const Value& element : value.ArrayElements()) {
      RETURN_IF_FAIL(ObserveAt(element, Collation::kNone, depth + 1,
                               &domain->parts.front()));
    }
    return Status::kSuccess;
  }
  if (!IsCollatableText(value)) {
    return Status::kSuccess;
  }
  const Collation effective = EffectiveSortCollation(key, value);
  if ((key != Collation::kNone && effective != key) ||
      (domain->observed != Collation::kNone && domain->observed != effective)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "incompatible collations in ORDER BY key");
  }
  domain->observed = effective;
  return Status::kSuccess;
}

Status SortKeyOrder::Observe(const Value& value) try {
  return ObserveAt(value, collation_, /*depth=*/0, &domain_);
} catch (const std::bad_alloc&) {
  return StatusError(StatusCode::kMemoryLimitExceeded,
                     "out of memory observing an ORDER BY key");
}

Status SortKeyOrder::MergeDomain(  // NOLINT(misc-no-recursion)
    Collation key, size_t depth, Domain* dst, const Domain& src) {
  if (depth > Value::kMaxArrayNestingDepth) {
    return Status::kSuccess;
  }
  if (src.observed != Collation::kNone) {
    if ((key != Collation::kNone && src.observed != key) ||
        (dst->observed != Collation::kNone && dst->observed != src.observed)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "incompatible collations in ORDER BY key");
    }
    dst->observed = src.observed;
  }
  if (dst->parts.size() < src.parts.size()) {
    dst->parts.resize(src.parts.size());
  }
  for (size_t i = 0; i < src.parts.size(); ++i) {
    RETURN_IF_FAIL(
        MergeDomain(Collation::kNone, depth + 1, &dst->parts[i], src.parts[i]));
  }
  return Status::kSuccess;
}

Status SortKeyOrder::Merge(const SortKeyOrder& other) try {
  if (this == &other) {
    return Status::kSuccess;
  }
  if ((collation_ != Collation::kNone && other.collation_ != Collation::kNone &&
       collation_ != other.collation_) ||
      (other.collation_ != Collation::kNone &&
       domain_.observed != Collation::kNone &&
       domain_.observed != other.collation_)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "incompatible collations in ORDER BY key");
  }
  return MergeDomain(collation_, /*depth=*/0, &domain_, other.domain_);
} catch (const std::bad_alloc&) {
  return StatusError(StatusCode::kMemoryLimitExceeded,
                     "out of memory merging an ORDER BY key");
}

int SortKeyOrder::Compare(const Value& left, const Value& right) const {
  if (left.IsNull() || right.IsNull()) {
    return left.IsNull() == right.IsNull()
               ? 0
               : (left.IsNull() == nulls_first_ ? -1 : 1);
  }
  const Collation lhs = EffectiveSortCollation(collation_, left);
  if (left.type == ValueType::kVarChar && right.type == ValueType::kVarChar) {
    const Collation rhs = EffectiveSortCollation(collation_, right);
    if (lhs != rhs) {
      return (lhs < rhs) == ascending_ ? -1 : 1;
    }
  }
  const int cmp = CompareUnderCollation(left, right, lhs);
  return ascending_ ? cmp : -cmp;
}

}  // namespace tinylamb
