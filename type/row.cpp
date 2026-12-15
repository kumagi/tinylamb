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

#include "type/row.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <functional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>

#if (defined(__x86_64__) || defined(__i386__)) && \
    (defined(__GNUC__) || defined(__clang__))
#include <immintrin.h>
#define TINYLAMB_ROW_BSWAP_X86 1
#endif

#include "common/constants.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/log_message.hpp"
#include "common/serdes.hpp"
#include "type/date.hpp"
#include "type/schema.hpp"

namespace tinylamb {
namespace {

using SC = StatusCode;
using VT = ValueType;
using OolRef = OutOfLineRef;
using OolRes = OutOfLineResolver;
constexpr size_t kNoSlot = RowDecodePlan::kNoSlot;
enum class Mode { kFull, kProj, kSparse, kPlan };
using enum Mode;

Status Corrupt(const char* m) { return StatusError(SC::kCorrupt, m); }
Status InvArg(const char* m) { return StatusError(SC::kInvalidArgument, m); }
Status Need(size_t avail, size_t n, const char* m) {
  return avail < n ? Corrupt(m) : Status::kSuccess;
}
void ThrowIfFail(const Status& st) {
  if (st != Status::kSuccess) {
    throw std::runtime_error(st.GetMessage());
  }
}
slot_t ReadSlot(const char* p) noexcept {
  slot_t v = 0;
  DeserializeSlot(p, &v);
  return v;
}
size_t NullBmpBytes(const std::vector<Value>& vs) {
  return std::ranges::any_of(vs, &Value::IsNull) ? (vs.size() + 7) / 8 : 0;
}

size_t WriteRowHdr(const std::vector<Value>& vs, char* dst, bool check_ext) {
  const size_t bn = NullBmpBytes(vs);
  const auto cnt = static_cast<slot_t>(vs.size());
  const auto enc =
      static_cast<slot_t>(bn != 0 ? cnt | kRowNullBitmapFlag : cnt);
  if (check_ext && enc == kRowExtHeaderSentinel) {
    LOG(FATAL) << "inline row header collided with extended-row sentinel";
  }
  const size_t n = SerializeSlot(dst, enc);
  if (bn == 0) {
    return n;
  }
  auto* bmp = reinterpret_cast<uint8_t*>(dst + n);
  std::memset(bmp, 0, bn);
  for (size_t i = 0; i < cnt; ++i) {
    if (vs[i].IsNull()) {
      bmp[i / 8] |= static_cast<uint8_t>(1U << (i % 8));
    }
  }
  return n + bn;
}

inline bool IsNullBit(const char* bmp, size_t col) noexcept {
  return (bmp[col / 8] & static_cast<char>(1U << (col % 8))) != 0;
}

inline void ClearSlot(Value& v) {
  if (!v.IsNull()) {
    v = Value{};
  }
}

template <Mode M, bool IsOol = false>
inline void ApplyMeta(const Column* cols, const RowDecodePlan* p, size_t i,
                      size_t s, Value& dst) {
  constexpr bool kP = M == kPlan;
  const bool u = !IsOol && (kP ? p->has_unsigned && p->slot_unsigned[s] != 0
                               : cols[i].IsUnsigned());
  const bool iv = !IsOol && (kP ? p->has_interval && p->slot_interval[s] != 0
                                : cols[i].IsInterval());
  const uint8_t coll = kP ? (p->has_collation ? p->slot_collation[s] : 0)
                          : cols[i].GetCollation();
  const bool vec =
      kP ? p->has_vector && s < p->slot_vector.size() && p->slot_vector[s] != 0
         : cols[i].IsVector();
  if (u && dst.type == VT::kInt64) {
    dst.SetUnsigned();
  }
  if (iv && !dst.IsNull()) {
    dst.SetInterval();
  }
  if (coll != 0 && dst.type == VT::kVarChar) {
    dst.SetCollation(coll);
  } else if (vec && dst.type == VT::kBytes) {
    dst.SetVector();
  }
}

Status ValidateProj(const std::vector<slot_t>& cols, slot_t n) {
  for (size_t k = 0; k < cols.size(); ++k) {
    if (cols[k] >= n || (k != 0 && cols[k - 1] >= cols[k])) {
      return InvArg("projection column out of range or not strictly ascending");
    }
  }
  return Status::kSuccess;
}

Status ValidatePlan(const RowDecodePlan& p) {
  if (p.stored_types.size() < p.stored_count ||
      p.stored_slot.size() < p.stored_count ||
      (p.has_unsigned && p.slot_unsigned.size() < p.kept_count) ||
      (p.has_interval && p.slot_interval.size() < p.kept_count) ||
      (p.has_collation && p.slot_collation.size() < p.kept_count)) {
    return InvArg("decode plan vector too short");
  }
  for (slot_t i = 0; i < p.stored_count; ++i) {
    if (p.stored_slot[i] != kNoSlot && p.stored_slot[i] >= p.kept_count) {
      return InvArg("plan slot out of range");
    }
  }
  return Status::kSuccess;
}

inline bool AssignFixed(Value& dst, VT t, uint64_t bits) {
  if (t == VT::kDouble) {
    dst.value.double_value = std::bit_cast<double>(bits);
  } else {
    const auto v = static_cast<int64_t>(bits);
    if (t == VT::kDate && (v < kDateMinDays || v > kDateMaxDays)) [[unlikely]] {
      return false;
    }
    dst.value.int_value = v;
  }
  dst.type = t;
  dst.SetCollation(0);
  return true;
}

inline Status DecodeFixed(const char* p, VT t, Value& dst) {
  uint64_t bits = 0;
  DeserializeU64(p, &bits);
  return AssignFixed(dst, t, bits)
             ? Status::kSuccess
             : Corrupt("corrupt date: day count out of range");
}

inline Status SkipCell(const char*& src, VT type, Status& err) {
  if (const size_t fixed = FixedSerializedSize(type); fixed != 0) [[likely]] {
    src += fixed;
  } else if (type == VT::kVarChar || type == VT::kBytes) [[likely]] {
    bin_size_t len = 0;
    DeserializeU16(src, &len);
    src += sizeof(len) + len;
  } else {
    src += Value::SkipSerializedInto(src, type, &err);
    return err;
  }
  return Status::kSuccess;
}

#ifdef TINYLAMB_ROW_BSWAP_X86
__attribute__((target("avx2"))) slot_t DecodeFixedAvx2(const char* src,
                                                       slot_t count,
                                                       const VT* types,
                                                       Value* out) {
  const __m256i swap64 =
      _mm256_setr_epi8(7, 6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8, 7,
                       6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8);
  slot_t i = 0;
  const auto vec_end = static_cast<slot_t>(count & ~slot_t{3});
  for (; i < vec_end; i = static_cast<slot_t>(i + 4)) {
    const __m256i raw = _mm256_loadu_si256(
        reinterpret_cast<const __m256i*>(src + (i * sizeof(uint64_t))));
    alignas(32) std::array<uint64_t, 4> lanes{};
    _mm256_store_si256(reinterpret_cast<__m256i*>(lanes.data()),
                       _mm256_shuffle_epi8(raw, swap64));
    for (slot_t k = 0; k < 4; ++k) {
      if (!AssignFixed(out[i + k], types[i + k], lanes[k])) [[unlikely]] {
        return i + k;
      }
    }
  }
  return i;
}
#endif

bool IsOolEligible(VT vt, bool is_iv) noexcept {
  return vt == VT::kBytes || (vt == VT::kVarChar && !is_iv);
}

Status CheckSer(const std::vector<Value>& vs, const Schema* sc) {
  if (vs.size() > kRowColumnCountMask) {
    return StatusError(SC::kTooBigData, "too many columns to serialize a row");
  }
  for (size_t i = 0; i < vs.size(); ++i) {
    const Value& v = vs[i];
    const bool ool =
        sc != nullptr && i < sc->ColumnCount() &&
        v.type == sc->GetColumn(i).Type() &&
        IsOolEligible(v.type, sc->GetColumn(i).IsInterval() || v.IsInterval());
    RETURN_IF_FAIL(ool ? v.CheckLogicalSerializable() : v.CheckSerializable());
  }
  return Status::kSuccess;
}

template <typename Fn>
void EachInline(const std::vector<Value>& vs, const std::vector<OolRef>& refs,
                Fn&& fn) {
  size_t ri = 0;
  for (size_t i = 0; i < vs.size(); ++i) {
    if (ri < refs.size() && refs[ri].column == i) {
      ++ri;
    } else if (!vs[i].IsNull()) {
      fn(vs[i]);
    }
  }
}

struct RowHdr {
  const char* bmp{nullptr};
  size_t off{0};
  std::vector<OutOfLineRef> refs;
};

Status ParseBoundedHdr(std::string_view sv, const Schema* sc,
                       const RowDecodePlan* p, RowHdr* h) {
  const char* src = sv.data();
  const size_t len = sv.size();
  RETURN_IF_FAIL(Need(len, sizeof(slot_t), "truncated row header"));
  slot_t enc = ReadSlot(src);
  size_t off = sizeof(slot_t);
  const bool is_ext = enc == kRowExtHeaderSentinel;
  if (is_ext) {
    RETURN_IF_FAIL(Need(len - off, 1 + (2 * sizeof(slot_t)), "trunc ext hdr"));
    if (static_cast<uint8_t>(src[off++]) != kRowOutOfLineFormatVersion) {
      return Corrupt("unsupported out-of-line row extension version");
    }
    off += DeserializeSlot(src + off, &enc);
  }
  const slot_t cols = sc != nullptr ? sc->ColumnCount() : p->stored_count;
  if ((enc & kRowColumnCountMask) != cols) {
    return Corrupt("row image column count mismatch");
  }
  if ((enc & kRowNullBitmapFlag) != 0) {
    const size_t bn = (size_t{cols} + 7) / 8;
    RETURN_IF_FAIL(Need(len - off, bn, "truncated row nullmap"));
    h->bmp = src + off;
    off += bn;
  }
  if (!is_ext) {
    h->off = off;
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(Need(len - off, sizeof(slot_t), "truncated ref count"));
  slot_t rc = 0;
  off += DeserializeSlot(src + off, &rc);
  if (rc == 0 || rc > cols) {
    return Corrupt("invalid out-of-line reference count");
  }
  RETURN_IF_FAIL(Need(len - off, size_t{rc} * OolRef::kWireBytes, "trunc ref"));
  h->refs.reserve(rc);
  for (slot_t i = 0; i < rc; ++i) {
    OolRef r;
    off += DeserializeSlot(src + off, &r.column);
    std::memcpy(r.id.bytes.data(), src + off, OutOfLineValueId::kByteSize);
    off += OutOfLineValueId::kByteSize;
    off += DeserializeU64(src + off, &r.logical_length);
    const size_t c = r.column;
    if (c >= cols || (i != 0 && c <= h->refs.back().column) ||
        (h->bmp != nullptr && IsNullBit(h->bmp, c)) || r.id.IsZero() ||
        r.logical_length == 0) {
      return Corrupt("invalid out-of-line reference entry");
    }
    const VT vt = sc != nullptr ? sc->GetColumn(c).Type() : p->stored_types[c];
    const size_t ks = sc != nullptr ? 0 : p->stored_slot[c];
    const bool iv = sc != nullptr ? sc->GetColumn(c).IsInterval()
                    : c < p->column_is_interval.size()
                        ? p->column_is_interval[c] != 0
                        : ks != kNoSlot && ks < p->slot_interval.size() &&
                              p->slot_interval[ks] != 0;
    if (!IsOolEligible(vt, iv)) {
      return Corrupt("out-of-line reference on non-eligible column");
    }
    h->refs.push_back(r);
  }
  h->off = off;
  return Status::kSuccess;
}

Status ResolveOol(const OolRef& ref, VT vt, const OolRes* r, Value& dst) {
  if (r == nullptr) {
    return Corrupt("out-of-line column requires an OutOfLineResolver");
  }
  ASSIGN_OR_RETURN(std::string, data, r->ReadFull(ref.id, ref.logical_length));
  if (data.size() != ref.logical_length) {
    return Corrupt("out-of-line payload length mismatch");
  }
  dst.CopyFromStringView(data);
  dst.type = vt;
  return Status::kSuccess;
}

Status SkipLen16(const char* src, size_t max_len, size_t& off) {
  RETURN_IF_FAIL(Need(max_len - off, sizeof(bin_size_t), "truncated len16"));
  bin_size_t len = 0;
  off += DeserializeSlot(src + off, &len);
  RETURN_IF_FAIL(Need(max_len - off, len, "truncated body"));
  off += len;
  return Status::kSuccess;
}

Status PeekVal(const char* s, size_t max, size_t& off, VT vt, size_t d = 0) {
  RETURN_IF_FAIL(Need(max, off, "row exceeds available bytes"));
  if (const size_t n = vt == VT::kNumeric ? Numeric128::kSerializedSize
                                          : FixedSerializedSize(vt);
      n != 0) {
    RETURN_IF_FAIL(Need(max - off, n, "row exceeds available bytes"));
    off += n;
    return Status::kSuccess;
  }
  if (vt == VT::kVarChar || vt == VT::kBytes) {
    return SkipLen16(s, max, off);
  }
  if ((vt != VT::kArray && vt != VT::kStruct) ||
      d >= Value::kMaxArrayNestingDepth) {
    return Corrupt("invalid or overly nested container");
  }
  const bool is_arr = vt == VT::kArray;
  RETURN_IF_FAIL(Need(max - off, sizeof(uint32_t), "trunc container hdr"));
  uint32_t count = 0;
  off += DeserializeU32(s + off, &count);
  RETURN_IF_FAIL(Need(1U << 20, count, "corrupt container element count"));
  if (is_arr) {
    RETURN_IF_FAIL(SkipLen16(s, max, off));
  }
  RETURN_IF_FAIL(Need(max - off, count, "truncated container element"));
  for (uint32_t i = 0; i < count; ++i) {
    if (!is_arr) {
      RETURN_IF_FAIL(SkipLen16(s, max, off));
    }
    RETURN_IF_FAIL(Need(max - off, 1, "truncated presence byte"));
    if (s[off++] == 0) {
      continue;
    }
    RETURN_IF_FAIL(Need(max - off, 1, "truncated type byte"));
    const auto enc = static_cast<uint8_t>(s[off++]);
    const auto rvt = static_cast<uint8_t>((enc & 7U) | ((enc & 0x40U) >> 3));
    if ((enc & 0x80U) != 0U || ((enc >> 3U) & 7U) > 5 ||
        rvt > static_cast<uint8_t>(VT::kNumeric)) {
      return Corrupt("invalid container element tag");
    }
    RETURN_IF_FAIL(PeekVal(s, max, off, static_cast<VT>(rvt), d + 1));
  }
  return Status::kSuccess;
}

Status DecodeFixedPlanned(const char*& src, const char* bmp,
                          const RowDecodePlan& p, Value* out) {
  const slot_t count = p.stored_count;
  const VT* const types = p.stored_types.data();
  const size_t* const slots = p.stored_slot.data();
  if (bmp == nullptr) [[likely]] {
    if (p.kept_count == count) {
      slot_t i = 0;
#ifdef TINYLAMB_ROW_BSWAP_X86
      static const bool has_avx2 = __builtin_cpu_supports("avx2");
      if (count >= 4 && has_avx2) {
        i = DecodeFixedAvx2(src, count, types, out);
        src += size_t{i} * sizeof(uint64_t);
      }
#endif
      for (; i < count; ++i, src += sizeof(uint64_t)) {
        RETURN_IF_FAIL(DecodeFixed(src, types[i], out[i]));
      }
    } else {
      for (slot_t i = 0; i < count; ++i, src += sizeof(uint64_t)) {
        if (const size_t s = slots[i]; s != kNoSlot) [[unlikely]] {
          RETURN_IF_FAIL(DecodeFixed(src, types[i], out[s]));
        }
      }
    }
    return Status::kSuccess;
  }
  for (slot_t i = 0; i < count; ++i) {
    const size_t s = slots[i];
    const bool is_null = IsNullBit(bmp, i);
    if (s != kNoSlot) {
      if (is_null) {
        out[s] = Value{};
      } else {
        RETURN_IF_FAIL(DecodeFixed(src, types[i], out[s]));
      }
    }
    src += is_null ? 0 : sizeof(uint64_t);
  }
  return Status::kSuccess;
}

template <Mode M, bool IsExt = false>
StatusOr<size_t> DecRow(
    const char* base, size_t max_len, std::vector<Value>& vs, const Schema* sc,
    const RowDecodePlan* p = nullptr,
    [[maybe_unused]] const std::vector<slot_t>* columns = nullptr,
    [[maybe_unused]] const OolRes* r = nullptr) {
  const slot_t count = p != nullptr ? p->stored_count : sc->ColumnCount();
  const slot_t* kept = nullptr;
  size_t kept_n = 0;
  if constexpr (M == kProj || M == kSparse) {
    RETURN_IF_FAIL(ValidateProj(*columns, count));
    kept = columns->data();
    kept_n = columns->size();
  } else if constexpr (M == kPlan) {
    RETURN_IF_FAIL(ValidatePlan(*p));
  }
  const char* src = base;
  const char* bmp = nullptr;
  RowHdr h;
  if constexpr (IsExt) {
    RETURN_IF_FAIL(ParseBoundedHdr({base, max_len}, sc, p, &h));
    bmp = h.bmp;
    src += h.off;
  } else {
    slot_t enc = 0;
    src += DeserializeSlot(src, &enc);
    if (enc == kRowExtHeaderSentinel) {
      return InvArg("out-of-line row requires an OutOfLineResolver");
    }
    if ((enc & kRowColumnCountMask) != count) {
      return Corrupt("row image column count mismatch");
    }
    if ((enc & kRowNullBitmapFlag) != 0) {
      bmp = src;
      src += (count + 7) / 8;
    }
  }
  [[maybe_unused]] const size_t prev = vs.size();
  const size_t target = M == kProj   ? kept_n
                        : M == kPlan ? p->kept_count
                                     : count;
  vs.reserve(target);
  vs.resize(target);
  if (M == kPlan && !IsExt && p->all_fixed && !p->has_unsigned) {
    RETURN_IF_FAIL(DecodeFixedPlanned(src, bmp, *p, vs.data()));
    return static_cast<size_t>(src - base);
  }
  const Column* const cols =
      (M != kPlan && count != 0) ? &sc->GetColumn(0) : nullptr;
  const VT* const types = M == kPlan ? p->stored_types.data() : nullptr;
  [[maybe_unused]] const size_t* const slots =
      M == kPlan ? p->stored_slot.data() : nullptr;
  const size_t limit =
      (count == 0 || (M == kSparse && kept_n == 0))
          ? 0
          : (M == kSparse ? size_t{kept[kept_n - 1]} + 1 : count);
  auto run = [&]<bool HN>() -> Status {
    [[maybe_unused]] size_t proj = 0, ri = 0;
    Status err = Status::kSuccess;
    for (size_t i = 0; i < limit; ++i) {
      size_t slot = i;
      bool keep = true;
      if constexpr (M == kProj || M == kSparse) {
        keep = proj < kept_n && kept[proj] == i;
        slot = M == kProj ? proj : i;
        proj += keep ? 1 : 0;
      } else if constexpr (M == kPlan) {
        slot = slots[i];
        keep = slot != kNoSlot;
      }
      if (M == kSparse && !keep) {
        ClearSlot(vs[i]);
      }
      if (HN && IsNullBit(bmp, i)) {
        if (keep) {
          vs[slot] = Value{};
        }
        continue;
      }
      const VT vt = M == kPlan ? types[i] : cols[i].Type();
      if constexpr (IsExt) {
        if (ri < h.refs.size() && h.refs[ri].column == i) {
          if (keep) {
            RETURN_IF_FAIL(ResolveOol(h.refs[ri], vt, r, vs[slot]));
            ApplyMeta<M, true>(cols, p, i, slot, vs[slot]);
          }
          ++ri;
          continue;
        }
        auto off = static_cast<size_t>(src - base);
        RETURN_IF_FAIL(PeekVal(base, max_len, off, vt));
      }
      if (!keep) {
        RETURN_IF_FAIL(SkipCell(src, vt, err));
        continue;
      }
      Value& val = vs[slot];
      if (const size_t fixed = FixedSerializedSize(vt); fixed != 0) [[likely]] {
        RETURN_IF_FAIL(DecodeFixed(src, vt, val));
        src += fixed;
      } else {
        src += val.DeserializeInto(src, vt, &err);
        if (err != Status::kSuccess) [[unlikely]] {
          return err;
        }
      }
      ApplyMeta<M>(cols, p, i, slot, val);
    }
    return Status::kSuccess;
  };
  RETURN_IF_FAIL(bmp != nullptr ? run.template operator()<true>()
                                : run.template operator()<false>());
  if constexpr (M == kSparse) {
    for (size_t j = limit, end = std::min<size_t>(prev, count); j < end; ++j) {
      ClearSlot(vs[j]);
    }
  }
  const auto total = static_cast<size_t>(src - base);
  if (IsExt && total > max_len) {
    return Corrupt("out-of-line row image truncated");
  }
  return total;
}

template <Mode M>
StatusOr<size_t> DecRes(std::string_view sv, std::vector<Value>& vs,
                        const Schema* sc, const RowDecodePlan* p,
                        const std::vector<slot_t>* cols, const OolRes* r) {
  RETURN_IF_FAIL(Need(sv.size(), sizeof(slot_t), "truncated row header"));
  return Row::HasOutOfLineRefs(sv)
             ? DecRow<M, true>(sv.data(), sv.size(), vs, sc, p, cols, r)
             : DecRow<M, false>(sv.data(), sv.size(), vs, sc, p, cols, r);
}

}  // namespace

StatusOr<RowDecodePlan> RowDecodePlan::Build(const Schema& schema,
                                             const std::vector<slot_t>& kept) {
  const slot_t n = schema.ColumnCount();
  RETURN_IF_FAIL(ValidateProj(kept, n));
  RowDecodePlan p;
  p.stored_count = n;
  p.kept_count = kept.size();
  p.stored_types.reserve(n);
  p.stored_slot.assign(n, kNoSlot);
  p.column_is_interval.resize(n, 0);
  p.all_fixed = true;
  for (slot_t i = 0; i < n; ++i) {
    const Column& col = schema.GetColumn(i);
    p.stored_types.push_back(col.Type());
    p.column_is_interval[i] = col.IsInterval() ? 1 : 0;
    p.all_fixed = p.all_fixed && FixedSerializedSize(col.Type()) != 0;
  }
  p.slot_unsigned.resize(kept.size(), 0);
  p.slot_interval.resize(kept.size(), 0);
  p.slot_collation.resize(kept.size(), 0);
  p.slot_vector.resize(kept.size(), 0);
  auto tag = [](bool c, auto& v, size_t k, bool& f, uint8_t val = 1) {
    v[k] = c ? val : 0;
    f = f || c;
  };
  for (size_t k = 0; k < kept.size(); ++k) {
    const Column& c = schema.GetColumn(kept[k]);
    p.stored_slot[kept[k]] = k;
    tag(c.IsUnsigned() && c.Type() == VT::kInt64, p.slot_unsigned, k,
        p.has_unsigned);
    tag(c.IsInterval(), p.slot_interval, k, p.has_interval);
    tag(c.GetCollation() != 0 && c.Type() == VT::kVarChar, p.slot_collation, k,
        p.has_collation, c.GetCollation());
    tag(c.IsVector() && c.Type() == VT::kBytes, p.slot_vector, k, p.has_vector);
  }
  return p;
}

size_t Row::Serialize(char* dst) const {
  CHECK_MSG(values_.size() <= kRowColumnCountMask,
            "too many columns to serialize a row");
  const char* const start = dst;
  dst += WriteRowHdr(values_, dst, true);
  for (const Value& v : values_) {
    if (!v.IsNull()) {
      dst += v.Serialize(dst);
    }
  }
  return static_cast<size_t>(dst - start);
}

Status Row::CheckSerializable() const { return CheckSer(values_, nullptr); }
Status Row::CheckLogicalSerializable(const Schema& sc) const {
  return CheckSer(values_, &sc);
}

bool Row::HasOutOfLineRefs(std::string_view image) noexcept {
  const char* p = image.data();
  return image.size() >= sizeof(slot_t) && ReadSlot(p) == kRowExtHeaderSentinel;
}

StatusOr<std::vector<OutOfLineRef>> Row::ExtractOutOfLineRefs(
    std::string_view image, const Schema& sc) {
  RowHdr h;
  RETURN_IF_FAIL(ParseBoundedHdr(image, &sc, nullptr, &h));
  return std::move(h.refs);
}

size_t Row::SizeWithOutOfLine(const std::vector<OutOfLineRef>& refs) const {
  if (refs.empty()) {
    return Size();
  }
  size_t total = (3 * sizeof(slot_t)) + 1 + NullBmpBytes(values_) +
                 (refs.size() * OolRef::kWireBytes);
  EachInline(values_, refs, [&](const Value& v) { total += v.Size(); });
  return total;
}

size_t Row::SerializeWithOutOfLine(const std::vector<OutOfLineRef>& refs,
                                   char* dst) const {
  if (refs.empty()) {
    return Serialize(dst);
  }
  if (values_.empty() || values_.size() > kRowColumnCountMask) {
    LOG(FATAL) << "invalid column count to serialize an extended row";
  }
  const char* const start = dst;
  dst += SerializeSlot(dst, kRowExtHeaderSentinel);
  *dst++ = static_cast<char>(kRowOutOfLineFormatVersion);
  dst += WriteRowHdr(values_, dst, false);
  dst += SerializeSlot(dst, static_cast<slot_t>(refs.size()));
  for (const OutOfLineRef& ref : refs) {
    dst += SerializeSlot(dst, ref.column);
    std::memcpy(dst, ref.id.bytes.data(), OutOfLineValueId::kByteSize);
    dst += OutOfLineValueId::kByteSize;
    dst += SerializeU64(dst, ref.logical_length);
  }
  EachInline(values_, refs, [&](const Value& v) { dst += v.Serialize(dst); });
  return static_cast<size_t>(dst - start);
}

StatusOr<size_t> Row::TryDeserializeWithResolver(
    std::string_view src, const Schema& sc, const OutOfLineResolver* resolver) {
  return DecRes<kFull>(src, values_, &sc, nullptr, nullptr, resolver);
}

StatusOr<size_t> Row::TryDeserializeProjectedWithResolver(
    std::string_view src, const Schema& sc, const std::vector<slot_t>& columns,
    const OutOfLineResolver* resolver) {
  return DecRes<kProj>(src, values_, &sc, nullptr, &columns, resolver);
}

StatusOr<size_t> Row::TryDeserializeSparseWithResolver(
    std::string_view src, const Schema& sc, const std::vector<slot_t>& columns,
    const OutOfLineResolver* resolver) {
  return DecRes<kSparse>(src, values_, &sc, nullptr, &columns, resolver);
}

StatusOr<size_t> Row::TryDeserializePlannedWithResolver(
    std::string_view src, const RowDecodePlan& plan,
    const OutOfLineResolver* resolver) {
  return DecRes<kPlan>(src, values_, nullptr, &plan, nullptr, resolver);
}

StatusOr<size_t> Row::TryDeserialize(const char* src, const Schema& sc) {
  return DecRow<kFull>(src, 0, values_, &sc);
}

StatusOr<size_t> Row::TryDeserializeProjected(
    const char* src, const Schema& sc, const std::vector<slot_t>& columns) {
  return DecRow<kProj>(src, 0, values_, &sc, nullptr, &columns);
}

StatusOr<size_t> Row::TryDeserializeSparse(const char* src, const Schema& sc,
                                           const std::vector<slot_t>& columns) {
  return DecRow<kSparse>(src, 0, values_, &sc, nullptr, &columns);
}

StatusOr<size_t> Row::TryDeserializePlanned(const char* src,
                                            const RowDecodePlan& plan) {
  return DecRow<kPlan>(src, 0, values_, nullptr, &plan);
}

StatusOr<std::optional<int64_t>> Row::TryPeekInteger(const char* src,
                                                     const Schema& sc,
                                                     slot_t column) {
  slot_t raw = 0;
  src += DeserializeSlot(src, &raw);
  const bool is_ext = raw == kRowExtHeaderSentinel;
  if (is_ext) {
    if (static_cast<uint8_t>(*src++) != kRowOutOfLineFormatVersion) {
      return Status::kCorrupt;
    }
    src += DeserializeSlot(src, &raw);
  }
  const bool has_null = (raw & kRowNullBitmapFlag) != 0;
  const auto count = static_cast<slot_t>(raw & kRowColumnCountMask);
  if (count != sc.ColumnCount()) {
    return Status::kCorrupt;
  }
  if (column >= count) {
    return Status::kInvalidArgument;
  }
  const char* bmp = has_null ? src : nullptr;
  src += has_null ? (count + 7) / 8 : 0;
  slot_t ref_rem = 0;
  if (is_ext) {
    src += DeserializeSlot(src, &ref_rem);
    if (ref_rem == 0 || ref_rem > count) {
      return Status::kCorrupt;
    }
  }
  const char* ool_ptr = src;
  src += size_t{ref_rem} * OutOfLineRef::kWireBytes;
  Status err = Status::kSuccess;
  for (size_t i = 0; i <= column; ++i) {
    bool skip = has_null && IsNullBit(bmp, i);
    if (ref_rem > 0 && ReadSlot(ool_ptr) == i) {
      skip = true;
      ool_ptr += OolRef::kWireBytes;
      --ref_rem;
    }
    if (i == column && skip) {
      return std::nullopt;
    }
    if (i < column && !skip) {
      RETURN_IF_FAIL(SkipCell(src, sc.GetColumn(i).Type(), err));
    }
  }
  const VT vt = sc.GetColumn(column).Type();
  if (vt != VT::kInt64 && vt != VT::kDate) {
    return std::nullopt;
  }
  Value tmp;
  RETURN_IF_FAIL(DecodeFixed(src, vt, tmp));
  return tmp.value.int_value;
}

size_t Row::Size() const {
  size_t ret = sizeof(uint16_t) + NullBmpBytes(values_);
  for (const auto& v : values_) {
    ret += v.IsNull() ? 0 : v.Size();
  }
  return ret;
}

std::string Row::ToString() const {
  std::ostringstream output;
  output << *this;
  return output.str();
}

StatusOr<std::string> Row::TryEncodeMemcomparableFormat() const {
  std::string encoded;
  for (const auto& v : values_) {
    ASSIGN_OR_RETURN(std::string, part, v.TryEncodeMemcomparableFormat());
    encoded += part;
  }
  return encoded;
}

std::string Row::EncodeKeyMemcomparableFormat(const Schema& sc) const {
  if (values_.empty() || sc.KeyColumnIndex() >= values_.size()) {
    throw std::runtime_error(values_.empty() ? "cannot encode key of empty row"
                                             : "key column index out of range");
  }
  return values_[sc.KeyColumnIndex()].EncodeMemcomparableFormat();
}

size_t Row::PeekSerializedSize(const char* src, size_t max_len,
                               const Schema& sc) {
  RowHdr h;
  ThrowIfFail(ParseBoundedHdr({src, max_len}, &sc, nullptr, &h));
  size_t ri = 0;
  for (slot_t i = 0; i < sc.ColumnCount(); ++i) {
    if (h.bmp != nullptr && IsNullBit(h.bmp, i)) {
      continue;
    }
    if (ri < h.refs.size() && h.refs[ri].column == i) {
      ++ri;
      continue;
    }
    ThrowIfFail(PeekVal(src, max_len, h.off, sc.GetColumn(i).Type()));
  }
  return h.off;
}

size_t Row::DeserializeBounded(const char* src, size_t max_len,
                               const Schema& sc) {
  const size_t need = PeekSerializedSize(src, max_len, sc);
  if (HasOutOfLineRefs({src, need})) {
    throw std::invalid_argument("out-of-line row requires OutOfLineResolver");
  }
  ThrowIfFail(TryDeserialize(src, sc).GetStatus());
  return need;
}

Status Row::TryDecodeMemcomparableFormat(std::string_view src) {
  values_.clear();
  while (!src.empty()) {
    Value v;
    ASSIGN_OR_RETURN(size_t, advanced, v.TryDecodeMemcomparableFormat(src));
    src.remove_prefix(advanced);
    values_.push_back(std::move(v));
  }
  return Status::kSuccess;
}

StatusOr<Row> Row::TryExtract(const std::vector<slot_t>& elms) const {
  std::vector<Value> extracted;
  extracted.reserve(elms.size());
  for (size_t offset : elms) {
    if (values_.size() <= offset) {
      return InvArg("row projection column is out of range");
    }
    extracted.push_back(values_[offset]);
  }
  return Row(std::move(extracted));
}

Row Row::operator+(const Row& rhs) const {
  std::vector<Value> v;
  v.reserve(values_.size() + rhs.values_.size());
  v.insert(v.end(), values_.begin(), values_.end());
  v.insert(v.end(), rhs.values_.begin(), rhs.values_.end());
  return Row(std::move(v));
}

std::ostream& operator<<(std::ostream& o, const Row& r) {
  o << "[";
  for (size_t i = 0; i < r.values_.size(); ++i) {
    o << (i > 0 ? ", " : "") << r.values_[i];
  }
  return o << "]";
}

Encoder& operator<<(Encoder& e, const Row& r) { return e << r.values_; }
Decoder& operator>>(Decoder& d, Row& r) { return d >> r.values_; }
}  // namespace tinylamb

uint64_t std::hash<tinylamb::Row>::operator()(const tinylamb::Row& row) const {
  uint64_t ret = 0x9e3779b97f4a7c15ULL;
  for (const auto& v : row.values_) {
    ret = (std::rotl(ret, 7) ^ std::hash<tinylamb::Value>()(v)) *
          0x100000001b3ULL;
  }
  return ret;
}
