/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "table/parachute.hpp"

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>
#include <new>
#include <string>

#include "common/hash.hpp"

namespace tinylamb {
namespace {

static_assert(std::endian::native == std::endian::little,
              "PCH1 wire format assumes little-endian host");
static_assert(sizeof(slot_t) == 2, "PCH1 wire format encodes slot_t as u16");

constexpr size_t kHeaderBytes = 16;
constexpr size_t kEntryHeaderBytes = 56;
constexpr uint64_t kExactU8MaxSpan = 253U;
constexpr uint8_t kReservedMask = static_cast<uint8_t>(
    ~(kParachuteHasNonNull | kParachuteHasNull | kParachuteHasUnknown |
      kParachuteBloomValid | kParachuteHasNullFk));

[[nodiscard]] constexpr bool IsStrictCompareOp(BinaryOperation op) noexcept {
  switch (op) {
    case BinaryOperation::kEquals:
    case BinaryOperation::kNotEquals:
    case BinaryOperation::kLessThan:
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThan:
    case BinaryOperation::kGreaterThanEquals:
      return true;
    default:
      return false;
  }
}

[[nodiscard]] constexpr uint64_t OrderedU64(int64_t raw,
                                            bool is_unsigned) noexcept {
  const auto bits = static_cast<uint64_t>(raw);
  return is_unsigned ? bits : (bits ^ (uint64_t{1} << 63U));
}

[[nodiscard]] constexpr uint8_t EncodeOrderBin(uint64_t off,
                                               uint64_t span) noexcept {
  const __uint128_t num = static_cast<__uint128_t>(off) * 254U;
  const __uint128_t den = static_cast<__uint128_t>(span) + 1U;
  return static_cast<uint8_t>(num / den);
}

[[nodiscard]] constexpr uint64_t BloomBit(int64_t raw) noexcept {
  return uint64_t{1} << (SplitMix64Finalizer(static_cast<uint64_t>(raw)) & 63U);
}

void AppendLe(std::vector<uint8_t>* out, const void* ptr, size_t n) {
  const auto* p = static_cast<const uint8_t*>(ptr);
  out->insert(out->end(), p, p + n);
}

template <typename T>
void AppendPodLe(std::vector<uint8_t>* out, T v) {
  static_assert(std::is_trivially_copyable_v<T>);
  std::array<uint8_t, sizeof(T)> buf{};
  std::memcpy(buf.data(), &v, sizeof(T));
  AppendLe(out, buf.data(), sizeof(T));
}

template <typename T>
bool ReadPodLe(std::span<const uint8_t> src, size_t* pos, T* out) noexcept {
  static_assert(std::is_trivially_copyable_v<T>);
  if (*pos > src.size() || src.size() - *pos < sizeof(T)) {
    return false;
  }
  std::memcpy(out, src.data() + *pos, sizeof(T));
  *pos += sizeof(T);
  return true;
}

bool CheckedMul(uint64_t a, uint64_t b, uint64_t* out) noexcept {
  if (a != 0 && b > std::numeric_limits<uint64_t>::max() / a) {
    return false;
  }
  *out = a * b;
  return true;
}

bool CheckedAdd(uint64_t a, uint64_t b, uint64_t* out) noexcept {
  if (b > std::numeric_limits<uint64_t>::max() - a) {
    return false;
  }
  *out = a + b;
  return true;
}

void ClearMaskBit(std::array<uint64_t, 4>* mask, uint8_t code) noexcept {
  (*mask)[code >> 6U] &= ~(uint64_t{1} << (code & 63U));
}

void SetAllNonNullBits(std::array<uint64_t, 4>* mask, bool keep) noexcept {
  if (keep) return;
  (*mask)[0] = 0;
  (*mask)[1] = 0;
  (*mask)[2] = 0;
  (*mask)[3] &= ~((uint64_t{1} << 62U) - 1U);  // keep bits 254, 255
}

void ApplyRangeToMask(std::array<uint64_t, 4>* mask, uint8_t lo,
                      uint8_t hi) noexcept {
  for (uint32_t c = 0; c <= 253U; ++c) {
    if (c < lo || c > hi) {
      ClearMaskBit(mask, static_cast<uint8_t>(c));
    }
  }
}

Status Err(StatusCode code, std::string msg) {
  return StatusError(code, std::move(msg));
}

Status ValidateEntryInvariants(const ParachuteEntry& e, uint32_t block_count,
                               bool check_row_codes,
                               std::optional<uint64_t> expected_total_rows) {
  const auto enc_raw = static_cast<uint8_t>(e.encoding);
  if (enc_raw > 1U || (e.global_flags & kReservedMask) != 0U ||
      e.parent_first_pid == 0 || e.parent_layout_generation == 0) {
    return Err(StatusCode::kCorrupt, "parachute invalid entry metadata");
  }
  const bool g_has_nn = (e.global_flags & kParachuteHasNonNull) != 0U;
  const uint64_t gmin = OrderedU64(e.global_min, e.is_unsigned);
  const uint64_t gmax = OrderedU64(e.global_max, e.is_unsigned);
  if (g_has_nn && (gmin > gmax || (e.encoding == ParachuteEncoding::kExactU8 &&
                                   gmax - gmin > kExactU8MaxSpan))) {
    return Err(StatusCode::kCorrupt, "parachute invalid global range");
  }
  if (e.block_min.size() != block_count || e.block_max.size() != block_count ||
      e.block_flags.size() != block_count ||
      e.block_bloom64.size() != block_count) {
    return Err(StatusCode::kInvalidArgument,
               "parachute block array size mismatch");
  }
  for (uint32_t b = 0; b < block_count; ++b) {
    const uint8_t bf = e.block_flags[b];
    if ((bf & kReservedMask) != 0U) {
      return Err(StatusCode::kCorrupt, "parachute invalid block flags");
    }
    const bool b_has_nn = (bf & kParachuteHasNonNull) != 0U;
    const bool b_has_unk = (bf & kParachuteHasUnknown) != 0U;
    if ((bf & kParachuteBloomValid) != 0U && (b_has_unk || !b_has_nn)) {
      return Err(StatusCode::kCorrupt, "parachute invalid bloom flag");
    }
    if (b_has_nn) {
      const uint64_t bmin = OrderedU64(e.block_min[b], e.is_unsigned);
      const uint64_t bmax = OrderedU64(e.block_max[b], e.is_unsigned);
      if (!g_has_nn || bmin > bmax || bmin < gmin || bmax > gmax) {
        return Err(StatusCode::kCorrupt, "parachute invalid block range");
      }
    }
  }
  if (check_row_codes) {
    if (e.has_row_codes) {
      if (expected_total_rows.has_value() &&
          e.total_rows != *expected_total_rows) {
        return Err(StatusCode::kCorrupt, "parachute row count mismatch");
      }
      if (e.row_codes.size() != e.total_rows) {
        return Err(StatusCode::kInvalidArgument,
                   "parachute row code array size mismatch");
      }
    } else if (e.total_rows != 0) {
      return Err(StatusCode::kCorrupt, "parachute unexpected row count");
    }
  }
  return Status::kSuccess;
}

StatusOr<std::vector<uint8_t>> EncodeParachuteEntries(
    uint32_t block_count, std::span<const ParachuteEntry* const> entries,
    bool allow_row_codes, uint64_t row_count_override, bool charge_columnar) {
  if (entries.size() > kMaxParachuteEntries) {
    return Err(StatusCode::kInvalidArgument, "parachute too many entries");
  }
  uint64_t total_bytes = kHeaderBytes;
  for (const ParachuteEntry* ep : entries) {
    if (ep == nullptr) {
      return Err(StatusCode::kInvalidArgument, "parachute null entry");
    }
    const bool use_rc = allow_row_codes && ep->has_row_codes;
    RETURN_IF_FAIL(ValidateEntryInvariants(
        *ep, block_count, /*check_row_codes=*/use_rc,
        use_rc ? std::optional<uint64_t>(row_count_override) : std::nullopt));
    uint64_t block_bytes = 0;
    const uint64_t rc_bytes = use_rc ? row_count_override : uint64_t{0};
    if (!CheckedMul(block_count, 25U, &block_bytes) ||
        !CheckedAdd(total_bytes, kEntryHeaderBytes, &total_bytes) ||
        !CheckedAdd(total_bytes, block_bytes, &total_bytes) ||
        !CheckedAdd(total_bytes, rc_bytes, &total_bytes) ||
        total_bytes > kMaxParachutePayloadBytes) {
      return Err(StatusCode::kTooBigData, "parachute payload exceeds 64 MiB");
    }
  }
  ProcessMemoryCharge out_charge(MemoryPoolKind::kColumnar);
  if (charge_columnar && !out_charge.TryAdd(static_cast<size_t>(total_bytes))) {
    return Err(StatusCode::kMemoryLimitExceeded,
               "parachute encode budget exceeded");
  }
  try {
    std::vector<uint8_t> out;
    out.reserve(static_cast<size_t>(total_bytes));
    AppendPodLe(&out, kParachuteMagic);
    AppendPodLe(&out, kParachuteVersion);
    AppendPodLe(&out, block_count);
    AppendPodLe(&out, static_cast<uint32_t>(entries.size()));
    for (const ParachuteEntry* ep : entries) {
      const ParachuteEntry& e = *ep;
      const bool use_rc = allow_row_codes && e.has_row_codes;
      AppendPodLe(&out, e.child_fk_col);
      AppendPodLe(&out, e.parent_pk_col);
      AppendPodLe(&out, e.parent_attr_col);
      AppendPodLe(&out, static_cast<uint8_t>(e.encoding));
      AppendPodLe(&out, static_cast<uint8_t>(e.is_unsigned ? 1U : 0U));
      AppendPodLe(&out, static_cast<uint64_t>(e.parent_first_pid));
      AppendPodLe(&out, e.parent_layout_generation);
      AppendPodLe(&out, e.global_min);
      AppendPodLe(&out, e.global_max);
      AppendPodLe(&out, e.global_flags);
      AppendPodLe(&out, static_cast<uint8_t>(use_rc ? 1U : 0U));
      AppendPodLe(&out, static_cast<uint8_t>(e.fk_is_unsigned ? 1U : 0U));
      const std::array<uint8_t, 5> pad{};
      AppendLe(&out, pad.data(), pad.size());
      AppendPodLe(&out, use_rc ? row_count_override : uint64_t{0});
      if (block_count > 0) {
        const size_t i64_bytes =
            static_cast<size_t>(block_count) * sizeof(int64_t);
        AppendLe(&out, e.block_min.data(), i64_bytes);
        AppendLe(&out, e.block_max.data(), i64_bytes);
        AppendLe(&out, e.block_flags.data(), block_count);
        AppendLe(&out, e.block_bloom64.data(), i64_bytes);
      }
      if (use_rc && row_count_override > 0) {
        AppendLe(&out, e.row_codes.data(),
                 static_cast<size_t>(row_count_override));
      }
    }
    return out;
  } catch (const std::bad_alloc&) {
    return Err(StatusCode::kMemoryLimitExceeded,
               "parachute encode allocation failed");
  }
}

}  // namespace

bool IsParachuteSupportedType(ValueType type) noexcept {
  return type == ValueType::kInt64 || type == ValueType::kDate ||
         type == ValueType::kTime;
}

bool ParachuteFkGroup::AddParentRow(
    int64_t pk_raw, std::span<const ParachuteAttrValue> values) noexcept {
  if (attrs.empty() || values.size() != attrs.size()) {
    return false;
  }
  const size_t row_count = attr_rows.size() / attrs.size();
  if (row_count >= std::numeric_limits<uint32_t>::max()) {
    return false;
  }
  bool inserted = false;
  decltype(pk_to_row.begin()) it{};
  try {
    const auto res =
        pk_to_row.emplace(pk_raw, static_cast<uint32_t>(row_count));
    it = res.first;
    inserted = res.second;
    if (!inserted) {
      return false;
    }
    attr_rows.insert(attr_rows.end(), values.begin(), values.end());
    return true;
  } catch (...) {
    if (inserted) {
      pk_to_row.erase(it);
    }
    return false;
  }
}

uint8_t ParachuteEntry::EncodeValue(int64_t raw) const noexcept {
  if ((global_flags & kParachuteHasNonNull) == 0U) {
    return kParachuteCodeUnknown;
  }
  const uint64_t v = OrderedU64(raw, is_unsigned);
  const uint64_t gmin = OrderedU64(global_min, is_unsigned);
  const uint64_t gmax = OrderedU64(global_max, is_unsigned);
  if (v < gmin || v > gmax) {
    return kParachuteCodeUnknown;
  }
  const uint64_t off = v - gmin;
  if (encoding == ParachuteEncoding::kExactU8) {
    return static_cast<uint8_t>(off);
  }
  return EncodeOrderBin(off, gmax - gmin);
}

uint8_t ParachuteEntry::EncodeNullable(int64_t raw,
                                       bool is_null) const noexcept {
  return is_null ? kParachuteCodeNull : EncodeValue(raw);
}

ParachuteCompiledFilter ParachuteCompiledFilter::Compile(
    const ParachuteEntry& entry,
    std::span<const ParachutePredicate> preds) noexcept {
  ParachuteCompiledFilter out;
  try {
    out.predicates.assign(preds.begin(), preds.end());
  } catch (const std::bad_alloc&) {
    return ParachuteCompiledFilter{};
  }
  const bool has_nonnull = (entry.global_flags & kParachuteHasNonNull) != 0U;
  const uint64_t gmin = OrderedU64(entry.global_min, entry.is_unsigned);
  const uint64_t gmax = OrderedU64(entry.global_max, entry.is_unsigned);
  const uint64_t span = has_nonnull ? (gmax - gmin) : 0U;

  for (const auto& p : preds) {
    switch (p.kind) {
      case ParachutePredKind::kIsNull:
        SetAllNonNullBits(&out.allow_codes, false);
        break;
      case ParachutePredKind::kIsNotNull:
        ClearMaskBit(&out.allow_codes, kParachuteCodeNull);
        break;
      case ParachutePredKind::kCompare: {
        // Non-strict ops (kIsDistinctFrom/kIsNotDistinctFrom) and signedness
        // mismatches fail closed without rejecting NULL or non-NULL rows.
        if (!IsStrictCompareOp(p.op) || p.is_unsigned != entry.is_unsigned) {
          break;
        }
        ClearMaskBit(&out.allow_codes, kParachuteCodeNull);
        if (!has_nonnull) {
          SetAllNonNullBits(&out.allow_codes, false);
          break;
        }
        const uint64_t target = OrderedU64(p.value, entry.is_unsigned);
        const bool exact = entry.encoding == ParachuteEncoding::kExactU8;
        switch (p.op) {
          case BinaryOperation::kEquals:
            if (target < gmin || target > gmax) {
              SetAllNonNullBits(&out.allow_codes, false);
            } else {
              const uint8_t b = exact ? static_cast<uint8_t>(target - gmin)
                                      : EncodeOrderBin(target - gmin, span);
              ApplyRangeToMask(&out.allow_codes, b, b);
            }
            break;
          case BinaryOperation::kNotEquals:
            if (exact && target >= gmin && target <= gmax) {
              ClearMaskBit(&out.allow_codes,
                           static_cast<uint8_t>(target - gmin));
            }
            break;
          case BinaryOperation::kLessThan:
            if (target <= gmin) {
              SetAllNonNullBits(&out.allow_codes, false);
            } else if (target <= gmax) {
              const uint8_t b = exact ? static_cast<uint8_t>(target - gmin - 1U)
                                      : EncodeOrderBin(target - gmin, span);
              ApplyRangeToMask(&out.allow_codes, 0U, b);
            }
            break;
          case BinaryOperation::kLessThanEquals:
            if (target < gmin) {
              SetAllNonNullBits(&out.allow_codes, false);
            } else if (target < gmax) {
              const uint8_t b = exact ? static_cast<uint8_t>(target - gmin)
                                      : EncodeOrderBin(target - gmin, span);
              ApplyRangeToMask(&out.allow_codes, 0U, b);
            }
            break;
          case BinaryOperation::kGreaterThan:
            if (target >= gmax) {
              SetAllNonNullBits(&out.allow_codes, false);
            } else if (target >= gmin) {
              const uint8_t b = exact ? static_cast<uint8_t>(target - gmin + 1U)
                                      : EncodeOrderBin(target - gmin, span);
              ApplyRangeToMask(&out.allow_codes, b, 253U);
            }
            break;
          case BinaryOperation::kGreaterThanEquals:
            if (target > gmax) {
              SetAllNonNullBits(&out.allow_codes, false);
            } else if (target > gmin) {
              const uint8_t b = exact ? static_cast<uint8_t>(target - gmin)
                                      : EncodeOrderBin(target - gmin, span);
              ApplyRangeToMask(&out.allow_codes, b, 253U);
            }
            break;
          default:
            break;
        }
        break;
      }
    }
  }
  out.allow_codes[3] |=
      (uint64_t{1} << 63U);  // bit 255 (UNKNOWN) always passes
  out.impossible = (out.allow_codes[0] == 0U && out.allow_codes[1] == 0U &&
                    out.allow_codes[2] == 0U &&
                    (out.allow_codes[3] & ~(uint64_t{1} << 63U)) == 0U);
  return out;
}

bool ParachuteCompiledFilter::MayMatchBlock(const ParachuteEntry& entry,
                                            uint32_t block_idx) const noexcept {
  if (block_idx >= entry.block_flags.size() ||
      block_idx >= entry.block_min.size() ||
      block_idx >= entry.block_max.size() ||
      block_idx >= entry.block_bloom64.size()) {
    return true;
  }
  const uint8_t flags = entry.block_flags[block_idx];
  if ((flags & kParachuteHasUnknown) != 0U) {
    return true;
  }
  if (impossible) {
    return false;
  }
  const bool has_nonnull = (flags & kParachuteHasNonNull) != 0U;
  const bool has_null = (flags & kParachuteHasNull) != 0U;
  if (!has_nonnull && !has_null) {
    return false;
  }
  const uint64_t bmin =
      OrderedU64(entry.block_min[block_idx], entry.is_unsigned);
  const uint64_t bmax =
      OrderedU64(entry.block_max[block_idx], entry.is_unsigned);
  const bool bloom_ok = (flags & kParachuteBloomValid) != 0U;
  const uint64_t bloom = entry.block_bloom64[block_idx];

  for (const auto& p : predicates) {
    switch (p.kind) {
      case ParachutePredKind::kIsNull:
        if (!has_null) return false;
        break;
      case ParachutePredKind::kIsNotNull:
        if (!has_nonnull) return false;
        break;
      case ParachutePredKind::kCompare: {
        if (!IsStrictCompareOp(p.op) || p.is_unsigned != entry.is_unsigned) {
          break;
        }
        if (!has_nonnull) {
          return false;
        }
        const uint64_t target = OrderedU64(p.value, entry.is_unsigned);
        switch (p.op) {
          case BinaryOperation::kEquals:
            if (target < bmin || target > bmax) return false;
            if (bloom_ok && (bloom & BloomBit(p.value)) == 0U) return false;
            break;
          case BinaryOperation::kNotEquals:
            if (bmin == bmax && bmin == target) return false;
            break;
          case BinaryOperation::kLessThan:
            if (bmin >= target) return false;
            break;
          case BinaryOperation::kLessThanEquals:
            if (bmin > target) return false;
            break;
          case BinaryOperation::kGreaterThan:
            if (bmax <= target) return false;
            break;
          case BinaryOperation::kGreaterThanEquals:
            if (bmax < target) return false;
            break;
          default:
            break;
        }
        break;
      }
    }
  }
  return true;
}

const ParachuteEntry* ParachuteIndex::FindEntry(
    slot_t child_fk_col, page_id_t parent_first_pid, slot_t parent_pk_col,
    slot_t parent_attr_col) const noexcept {
  for (const auto& e : entries) {
    if (e.child_fk_col == child_fk_col &&
        e.parent_first_pid == parent_first_pid &&
        e.parent_pk_col == parent_pk_col &&
        e.parent_attr_col == parent_attr_col) {
      return &e;
    }
  }
  return nullptr;
}

ParachuteCollector::ParachuteCollector(uint64_t estimated_rows)
    : estimated_rows_(estimated_rows) {}

void ParachuteCollector::DropRowCodes() noexcept {
  keep_row_codes_ = false;
  for (auto& st : entries_) {
    std::vector<uint8_t>().swap(st.entry.row_codes);
    st.entry.has_row_codes = false;
  }
  row_codes_charge_.ReleaseAll();
}

bool ParachuteCollector::AddFkGroup(ParachuteFkGroup group) {
  if (in_block_ || block_count_ > 0 || failed_ || group.attrs.empty() ||
      group.attrs.size() > kMaxParachuteAttrsPerFk ||
      group.parent_first_pid == 0 || group.parent_layout_generation == 0 ||
      group.fk_is_unsigned != group.pk_is_unsigned ||
      entries_.size() + group.attrs.size() > kMaxParachuteEntries) {
    return false;
  }
  const size_t n_attrs = group.attrs.size();
  uint64_t expected_attr_rows = 0;
  if (!CheckedMul(group.pk_to_row.size(), n_attrs, &expected_attr_rows) ||
      group.attr_rows.size() != expected_attr_rows) {
    return false;
  }
  for (size_t a = 0; a < n_attrs; ++a) {
    const slot_t attr_col = group.attrs[a].parent_attr_col;
    for (size_t prev = 0; prev < a; ++prev) {
      if (group.attrs[prev].parent_attr_col == attr_col) {
        return false;
      }
    }
    for (const auto& existing : entries_) {
      if (existing.entry.child_fk_col == group.child_fk_col &&
          existing.entry.parent_first_pid == group.parent_first_pid &&
          existing.entry.parent_pk_col == group.parent_pk_col &&
          existing.entry.parent_attr_col == attr_col) {
        return false;
      }
    }
  }
  const size_t gidx = groups_.size();
  std::vector<EntryState> added;
  added.reserve(n_attrs);
  for (size_t a = 0; a < n_attrs; ++a) {
    EntryState st;
    st.group_idx = gidx;
    st.attr_idx = a;
    st.entry.child_fk_col = group.child_fk_col;
    st.entry.parent_pk_col = group.parent_pk_col;
    st.entry.parent_attr_col = group.attrs[a].parent_attr_col;
    st.entry.is_unsigned = group.attrs[a].is_unsigned;
    st.entry.fk_is_unsigned = group.fk_is_unsigned;
    st.entry.parent_first_pid = group.parent_first_pid;
    st.entry.parent_layout_generation = group.parent_layout_generation;
    bool has_nn = false;
    bool has_null = false;
    uint64_t gmin_o = std::numeric_limits<uint64_t>::max();
    uint64_t gmax_o = 0;
    int64_t gmin_r = 0;
    int64_t gmax_r = 0;
    for (size_t r = 0; r < group.pk_to_row.size(); ++r) {
      const ParachuteAttrValue& v = group.attr_rows[r * n_attrs + a];
      if (v.is_null) {
        has_null = true;
      } else {
        const uint64_t ov = OrderedU64(v.value, st.entry.is_unsigned);
        if (!has_nn || ov < gmin_o) {
          gmin_o = ov;
          gmin_r = v.value;
        }
        if (!has_nn || ov > gmax_o) {
          gmax_o = ov;
          gmax_r = v.value;
        }
        has_nn = true;
      }
    }
    if (has_nn) {
      st.entry.global_min = gmin_r;
      st.entry.global_max = gmax_r;
      st.entry.global_flags |= kParachuteHasNonNull;
      const uint64_t span = gmax_o - gmin_o;
      st.entry.encoding = span <= kExactU8MaxSpan
                              ? ParachuteEncoding::kExactU8
                              : ParachuteEncoding::kOrderBinU8;
    } else {
      st.entry.encoding = ParachuteEncoding::kExactU8;
    }
    if (has_null) {
      st.entry.global_flags |= kParachuteHasNull;
    }
    added.push_back(std::move(st));
  }
  groups_.push_back(std::move(group));
  for (auto& st : added) {
    entries_.push_back(std::move(st));
  }
  uint64_t row_budget = 0;
  if (!CheckedMul(estimated_rows_, entries_.size(), &row_budget) ||
      row_budget > kMaxParachutePayloadBytes / 2U) {
    DropRowCodes();
  }
  return true;
}

bool ParachuteCollector::NeedsChildColumn(slot_t col) const noexcept {
  return std::any_of(
      groups_.begin(), groups_.end(),
      [col](const ParachuteFkGroup& g) { return g.child_fk_col == col; });
}

void ParachuteCollector::BeginBlock(uint32_t row_count) noexcept {
  if (failed_) {
    return;
  }
  in_block_ = true;
  cur_block_rows_ = row_count;
  for (auto& st : entries_) {
    st.cur_observed = false;
    st.cur_flags = 0;
    st.cur_min = 0;
    st.cur_max = 0;
    st.cur_bloom = 0;
    st.cur_ndv_count = 0;
    st.cur_ndv_overflow = false;
  }
  if (keep_row_codes_ && row_count > 0 && !entries_.empty()) {
    uint64_t next_rows = 0;
    uint64_t next_bytes = 0;
    uint64_t add_bytes = 0;
    if (!CheckedAdd(total_rows_, row_count, &next_rows) ||
        !CheckedMul(next_rows, entries_.size(), &next_bytes) ||
        next_bytes > kMaxParachutePayloadBytes / 2U ||
        !CheckedMul(row_count, entries_.size(), &add_bytes) ||
        !row_codes_charge_.TryAdd(static_cast<size_t>(add_bytes))) {
      DropRowCodes();
    }
  }
}

void ParachuteCollector::ObserveBlockColumn(slot_t child_fk_col,
                                            std::span<const int64_t> vals,
                                            std::span<const uint8_t> nulls,
                                            uint32_t row_count) noexcept {
  if (failed_ || !in_block_ || row_count != cur_block_rows_) {
    return;
  }
  const bool have_vals = vals.size() >= row_count;
  const bool truncated_nulls = !nulls.empty() && nulls.size() < row_count;
  const bool have_nulls = !nulls.empty() && !truncated_nulls;
  for (auto& st : entries_) {
    const ParachuteFkGroup& g = groups_[st.group_idx];
    if (g.child_fk_col != child_fk_col) {
      continue;
    }
    if (st.cur_observed) {
      // Duplicate call for the same FK column in one block: fail closed on
      // the already-observed slice without appending twice.
      st.cur_flags |= kParachuteHasUnknown;
      if (keep_row_codes_ && st.entry.row_codes.size() >= row_count) {
        std::fill(st.entry.row_codes.end() - row_count,
                  st.entry.row_codes.end(), kParachuteCodeUnknown);
      }
      continue;
    }
    st.cur_observed = true;
    const size_t n_attrs = g.attrs.size();
    size_t base_size = 0;
    if (keep_row_codes_) {
      try {
        base_size = st.entry.row_codes.size();
        st.entry.row_codes.resize(base_size + row_count, kParachuteCodeUnknown);
      } catch (const std::bad_alloc&) {
        DropRowCodes();
      }
    }
    for (uint32_t r = 0; r < row_count; ++r) {
      if (!have_vals || truncated_nulls) {
        st.cur_flags |= kParachuteHasUnknown;
        continue;
      }
      if (have_nulls && nulls[r] != 0) {
        // NULL child FKs never match non-null-safe INNER/SEMI joins, so keep
        // them distinct from kParachuteHasUnknown (missing parent / invalid)
        // while leaving row_codes[r] = kParachuteCodeUnknown (fail-closed).
        st.cur_flags |= kParachuteHasNullFk;
        continue;
      }
      const auto it = g.pk_to_row.find(vals[r]);
      if (it == g.pk_to_row.end()) {
        st.cur_flags |= kParachuteHasUnknown;
        continue;
      }
      const ParachuteAttrValue& av =
          g.attr_rows[static_cast<size_t>(it->second) * n_attrs + st.attr_idx];
      if (av.is_null) {
        st.cur_flags |= kParachuteHasNull;
        if (keep_row_codes_) {
          st.entry.row_codes[base_size + r] = kParachuteCodeNull;
        }
      } else {
        const uint64_t ov = OrderedU64(av.value, st.entry.is_unsigned);
        if ((st.cur_flags & kParachuteHasNonNull) == 0U) {
          st.cur_min = av.value;
          st.cur_max = av.value;
        } else {
          if (ov < OrderedU64(st.cur_min, st.entry.is_unsigned)) {
            st.cur_min = av.value;
          }
          if (ov > OrderedU64(st.cur_max, st.entry.is_unsigned)) {
            st.cur_max = av.value;
          }
        }
        st.cur_flags |= kParachuteHasNonNull;
        if (!st.cur_ndv_overflow) {
          bool found = false;
          for (size_t i = 0; i < st.cur_ndv_count; ++i) {
            if (st.cur_ndv_vals[i] == av.value) {
              found = true;
              break;
            }
          }
          if (!found) {
            if (st.cur_ndv_count < kParachuteBlockBloomMaxNdv) {
              st.cur_ndv_vals[st.cur_ndv_count++] = av.value;
              st.cur_bloom |= BloomBit(av.value);
            } else {
              st.cur_ndv_overflow = true;
              st.cur_bloom = UINT64_MAX;
            }
          }
        }
        if (keep_row_codes_) {
          st.entry.row_codes[base_size + r] = st.entry.EncodeValue(av.value);
        }
      }
    }
  }
}

void ParachuteCollector::EndBlock() noexcept {
  if (failed_ || !in_block_) {
    return;
  }
  uint64_t next_total_rows = 0;
  if (block_count_ == std::numeric_limits<uint32_t>::max() ||
      !CheckedAdd(total_rows_, cur_block_rows_, &next_total_rows)) {
    failed_ = true;
    in_block_ = false;
    DropRowCodes();
    return;
  }
  for (auto& st : entries_) {
    if (!st.cur_observed) {
      if (cur_block_rows_ > 0) {
        st.cur_flags |= kParachuteHasUnknown;
      }
      if (keep_row_codes_) {
        try {
          st.entry.row_codes.resize(st.entry.row_codes.size() + cur_block_rows_,
                                    kParachuteCodeUnknown);
        } catch (const std::bad_alloc&) {
          DropRowCodes();
        }
      }
    }
    if ((st.cur_flags & kParachuteHasUnknown) != 0U) {
      st.entry.global_flags |= kParachuteHasUnknown;
    }
    if ((st.cur_flags & kParachuteHasNullFk) != 0U) {
      st.entry.global_flags |= kParachuteHasNullFk;
    }
    const bool bloom_valid = (st.cur_flags & kParachuteHasUnknown) == 0U &&
                             (st.cur_flags & kParachuteHasNonNull) != 0U &&
                             !st.cur_ndv_overflow;
    if (bloom_valid) {
      st.cur_flags |= kParachuteBloomValid;
    } else {
      st.cur_bloom = UINT64_MAX;
    }
    try {
      st.entry.block_min.push_back(st.cur_min);
      st.entry.block_max.push_back(st.cur_max);
      st.entry.block_flags.push_back(st.cur_flags);
      st.entry.block_bloom64.push_back(st.cur_bloom);
    } catch (const std::bad_alloc&) {
      failed_ = true;
      in_block_ = false;
      DropRowCodes();
      return;
    }
  }
  total_rows_ = next_total_rows;
  ++block_count_;
  cur_block_rows_ = 0;
  in_block_ = false;
}

std::optional<std::vector<uint8_t>> ParachuteCollector::Finish()
    const noexcept {
  if (failed_ || entries_.empty() || in_block_) {
    return std::nullopt;
  }
  try {
    std::vector<const ParachuteEntry*> ptrs;
    ptrs.reserve(entries_.size());
    bool all_have_rc = keep_row_codes_ && total_rows_ > 0;
    for (const auto& st : entries_) {
      if (st.entry.row_codes.size() != total_rows_) {
        all_have_rc = false;
      }
      ptrs.push_back(&st.entry);
    }
    if (all_have_rc) {
      uint64_t total_bytes = kHeaderBytes;
      bool fits = true;
      for (size_t i = 0; i < entries_.size(); ++i) {
        uint64_t block_bytes = 0;
        if (!CheckedMul(block_count_, 25U, &block_bytes) ||
            !CheckedAdd(total_bytes, kEntryHeaderBytes, &total_bytes) ||
            !CheckedAdd(total_bytes, block_bytes, &total_bytes) ||
            !CheckedAdd(total_bytes, total_rows_, &total_bytes) ||
            total_bytes > kMaxParachutePayloadBytes) {
          fits = false;
          break;
        }
      }
      if (fits) {
        ProcessMemoryCharge out_charge(MemoryPoolKind::kColumnar);
        if (out_charge.TryAdd(static_cast<size_t>(total_bytes))) {
          std::vector<uint8_t> out;
          out.reserve(static_cast<size_t>(total_bytes));
          AppendPodLe(&out, kParachuteMagic);
          AppendPodLe(&out, kParachuteVersion);
          AppendPodLe(&out, block_count_);
          AppendPodLe(&out, static_cast<uint32_t>(entries_.size()));
          bool valid = true;
          for (const auto& st : entries_) {
            const ParachuteEntry& e = st.entry;
            if (!ValidateEntryInvariants(e, block_count_,
                                         /*check_row_codes=*/false,
                                         std::nullopt)
                     .ok()) {
              valid = false;
              break;
            }
            AppendPodLe(&out, e.child_fk_col);
            AppendPodLe(&out, e.parent_pk_col);
            AppendPodLe(&out, e.parent_attr_col);
            AppendPodLe(&out, static_cast<uint8_t>(e.encoding));
            AppendPodLe(&out, static_cast<uint8_t>(e.is_unsigned ? 1U : 0U));
            AppendPodLe(&out, static_cast<uint64_t>(e.parent_first_pid));
            AppendPodLe(&out, e.parent_layout_generation);
            AppendPodLe(&out, e.global_min);
            AppendPodLe(&out, e.global_max);
            AppendPodLe(&out, e.global_flags);
            AppendPodLe(&out, uint8_t{1});
            AppendPodLe(&out, static_cast<uint8_t>(e.fk_is_unsigned ? 1U : 0U));
            const std::array<uint8_t, 5> pad{};
            AppendLe(&out, pad.data(), pad.size());
            AppendPodLe(&out, total_rows_);
            if (block_count_ > 0) {
              const size_t i64_bytes =
                  static_cast<size_t>(block_count_) * sizeof(int64_t);
              AppendLe(&out, e.block_min.data(), i64_bytes);
              AppendLe(&out, e.block_max.data(), i64_bytes);
              AppendLe(&out, e.block_flags.data(), block_count_);
              AppendLe(&out, e.block_bloom64.data(), i64_bytes);
            }
            AppendLe(&out, e.row_codes.data(),
                     static_cast<size_t>(total_rows_));
          }
          if (valid) {
            return out;
          }
        }
      }
    }
    // Retry with block summaries only (zero row_codes copy).
    StatusOr<std::vector<uint8_t>> encoded =
        EncodeParachuteEntries(block_count_, ptrs, /*allow_row_codes=*/false,
                               /*row_count_override=*/0,
                               /*charge_columnar=*/true);
    if (!encoded.HasValue()) {
      return std::nullopt;
    }
    return std::move(encoded.Value());
  } catch (const std::bad_alloc&) {
    return std::nullopt;
  }
}

StatusOr<std::vector<uint8_t>> EncodeParachuteIndex(
    const ParachuteIndex& index) {
  try {
    std::vector<const ParachuteEntry*> ptrs;
    ptrs.reserve(index.entries.size());
    uint64_t rc_override = 0;
    bool first_rc = true;
    for (const auto& e : index.entries) {
      if (e.has_row_codes) {
        if (first_rc) {
          rc_override = e.total_rows;
          first_rc = false;
        } else if (e.total_rows != rc_override) {
          return Err(StatusCode::kCorrupt, "parachute row count mismatch");
        }
      }
      ptrs.push_back(&e);
    }
    return EncodeParachuteEntries(index.block_count, ptrs,
                                  /*allow_row_codes=*/true, rc_override,
                                  /*charge_columnar=*/false);
  } catch (const std::bad_alloc&) {
    return Err(StatusCode::kMemoryLimitExceeded,
               "parachute encode allocation failed");
  }
}

StatusOr<ParachuteIndex> DecodeParachuteIndex(std::span<const uint8_t> bytes,
                                              uint32_t expected_block_count,
                                              uint64_t expected_total_rows) {
  if (bytes.size() > kMaxParachutePayloadBytes || bytes.size() < kHeaderBytes) {
    return Err(StatusCode::kCorrupt, "parachute invalid payload size");
  }
  size_t pos = 0;
  uint32_t magic = 0, version = 0, block_count = 0, entry_count = 0;
  if (!ReadPodLe(bytes, &pos, &magic) || !ReadPodLe(bytes, &pos, &version) ||
      !ReadPodLe(bytes, &pos, &block_count) ||
      !ReadPodLe(bytes, &pos, &entry_count)) {
    return Err(StatusCode::kCorrupt, "parachute truncated header");
  }
  if (magic != kParachuteMagic || version != kParachuteVersion ||
      block_count != expected_block_count ||
      entry_count > kMaxParachuteEntries) {
    return Err(StatusCode::kCorrupt, "parachute invalid header");
  }
  try {
    ParachuteIndex out;
    out.block_count = block_count;
    out.entries.reserve(entry_count);
    for (uint32_t i = 0; i < entry_count; ++i) {
      ParachuteEntry e;
      uint8_t enc_raw = 0, uns_raw = 0, has_rc_raw = 0, fk_uns_raw = 0;
      uint64_t parent_pid_raw = 0;
      std::array<uint8_t, 5> pad{};
      if (!ReadPodLe(bytes, &pos, &e.child_fk_col) ||
          !ReadPodLe(bytes, &pos, &e.parent_pk_col) ||
          !ReadPodLe(bytes, &pos, &e.parent_attr_col) ||
          !ReadPodLe(bytes, &pos, &enc_raw) ||
          !ReadPodLe(bytes, &pos, &uns_raw) ||
          !ReadPodLe(bytes, &pos, &parent_pid_raw) ||
          !ReadPodLe(bytes, &pos, &e.parent_layout_generation) ||
          !ReadPodLe(bytes, &pos, &e.global_min) ||
          !ReadPodLe(bytes, &pos, &e.global_max) ||
          !ReadPodLe(bytes, &pos, &e.global_flags) ||
          !ReadPodLe(bytes, &pos, &has_rc_raw) ||
          !ReadPodLe(bytes, &pos, &fk_uns_raw) ||
          !ReadPodLe(bytes, &pos, &pad) ||
          !ReadPodLe(bytes, &pos, &e.total_rows)) {
        return Err(StatusCode::kCorrupt, "parachute truncated entry");
      }
      if (enc_raw > 1U || uns_raw > 1U || has_rc_raw > 1U || fk_uns_raw > 1U ||
          std::any_of(pad.begin(), pad.end(),
                      [](uint8_t b) { return b != 0U; }) ||
          parent_pid_raw == 0 ||
          parent_pid_raw > std::numeric_limits<page_id_t>::max()) {
        return Err(StatusCode::kCorrupt, "parachute invalid entry metadata");
      }
      e.encoding = static_cast<ParachuteEncoding>(enc_raw);
      e.is_unsigned = uns_raw == 1U;
      e.has_row_codes = has_rc_raw == 1U;
      e.fk_is_unsigned = fk_uns_raw == 1U;
      e.parent_first_pid = static_cast<page_id_t>(parent_pid_raw);
      uint64_t block_bytes = 0, need_bytes = 0;
      const uint64_t rc_bytes = e.has_row_codes ? e.total_rows : uint64_t{0};
      if (e.has_row_codes && e.total_rows != expected_total_rows) {
        return Err(StatusCode::kCorrupt, "parachute row count mismatch");
      }
      if (!e.has_row_codes && e.total_rows != 0) {
        return Err(StatusCode::kCorrupt, "parachute unexpected row count");
      }
      if (!CheckedMul(block_count, 25U, &block_bytes) ||
          !CheckedAdd(block_bytes, rc_bytes, &need_bytes) ||
          pos > bytes.size() || bytes.size() - pos < need_bytes) {
        return Err(StatusCode::kCorrupt, "parachute truncated entry arrays");
      }
      e.block_min.resize(block_count);
      e.block_max.resize(block_count);
      e.block_flags.resize(block_count);
      e.block_bloom64.resize(block_count);
      if (block_count > 0) {
        const size_t i64_bytes =
            static_cast<size_t>(block_count) * sizeof(int64_t);
        std::memcpy(e.block_min.data(), bytes.data() + pos, i64_bytes);
        pos += i64_bytes;
        std::memcpy(e.block_max.data(), bytes.data() + pos, i64_bytes);
        pos += i64_bytes;
        std::memcpy(e.block_flags.data(), bytes.data() + pos, block_count);
        pos += block_count;
        std::memcpy(e.block_bloom64.data(), bytes.data() + pos, i64_bytes);
        pos += i64_bytes;
      }
      if (e.has_row_codes && e.total_rows > 0) {
        e.row_codes.assign(
            bytes.data() + pos,
            bytes.data() + pos + static_cast<size_t>(e.total_rows));
        pos += static_cast<size_t>(e.total_rows);
      }
      RETURN_IF_FAIL(ValidateEntryInvariants(e, block_count,
                                             /*check_row_codes=*/true,
                                             expected_total_rows));
      out.entries.push_back(std::move(e));
    }
    if (pos != bytes.size()) {
      return Err(StatusCode::kCorrupt, "parachute trailing payload bytes");
    }
    return out;
  } catch (const std::bad_alloc&) {
    return Err(StatusCode::kMemoryLimitExceeded,
               "parachute decode allocation failed");
  }
}

bool FilterParachuteBlockRows(
    std::span<
        const std::pair<const ParachuteEntry*, const ParachuteCompiledFilter*>>
        filters,
    uint64_t row_offset, uint32_t row_count, std::vector<uint32_t>* out_keep) {
  if (out_keep == nullptr) {
    return false;
  }
  for (const auto& [entry, filter] : filters) {
    if (entry == nullptr || filter == nullptr || !entry->has_row_codes ||
        row_offset > entry->row_codes.size() ||
        entry->row_codes.size() - row_offset < row_count) {
      return false;
    }
  }
  try {
    out_keep->clear();
    out_keep->reserve(row_count);
    for (uint32_t r = 0; r < row_count; ++r) {
      bool keep = true;
      for (const auto& [entry, filter] : filters) {
        if (!filter->MayMatchCode(entry->row_codes[row_offset + r])) {
          keep = false;
          break;
        }
      }
      if (keep) {
        out_keep->push_back(r);
      }
    }
    return true;
  } catch (const std::bad_alloc&) {
    out_keep->clear();
    return false;
  }
}

}  // namespace tinylamb
