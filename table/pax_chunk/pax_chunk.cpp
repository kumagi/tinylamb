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

#include "table/pax_chunk/pax_chunk.hpp"

#include <algorithm>

#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb {

// ---------------------------------------------------------------------------
// Varchar predicate pushdown over CONST/PLAIN/DICT/FSST supports equality,
// inequality, ordered comparisons, prefix matching and half-open ranges.
// Comparison domain is the DECODED value: NULL cells
// are the empty string, exactly like ReadColumnValue/ReadRow report them.
// ---------------------------------------------------------------------------
namespace {

// Shared predicate state for one count call.
struct StrPredicate {
  StrScanOp op{StrScanOp::kEq};
  bool range{false};  // true = evaluate MatchesRange, else Matches
  std::string needle;
  std::string lo, hi;
  bool has_lo{false}, has_hi{false};

  [[nodiscard]] bool Matches(std::string_view v) const {
    switch (op) {
      case StrScanOp::kEq:
        return v == needle;
      case StrScanOp::kNe:
        return v != needle;
      case StrScanOp::kLt:
        return v < needle;
      case StrScanOp::kLe:
        return v <= needle;
      case StrScanOp::kGt:
        return v > needle;
      case StrScanOp::kGe:
        return v >= needle;
      case StrScanOp::kPrefix:
        return v.size() >= needle.size() && v.starts_with(needle);
    }
    return false;
  }
  // Half-open [lo, hi) with either side unbounded.
  [[nodiscard]] bool MatchesRange(std::string_view v) const {
    // Defensive self-check: internal callers that build StrPredicate directly
    // (e.g. dictionary range windows) must not rely on the public API having
    // rejected an empty interval first.
    if (has_lo && has_hi && std::string_view(lo) >= std::string_view(hi)) {
      return false;
    }
    if (has_lo && !(v >= std::string_view(lo))) {
      return false;
    }
    if (has_hi && !(v < std::string_view(hi))) {
      return false;
    }
    return true;
  }
  [[nodiscard]] bool Eval(std::string_view v) const {
    return range ? MatchesRange(v) : Matches(v);
  }
};

// The exclusive upper bound of a prefix set, in lexicographic (unsigned
// byte) order: the needle with its last non-0xFF byte incremented and the
// rest dropped. "abc" -> "abd", "ab\xff" -> "ac". Returns false when the
// needle is all 0xFF -- then the prefix set runs to the end of the order
// and has no finite upper bound.
// Lean proof: lean/TinylambOpt/ResearchProofs/DictPrefixMonotonicRange.lean
//   (sound)
bool PrefixUpperBound(const std::string& needle, std::string* out) {
  size_t i = needle.size();
  while (i > 0 && static_cast<uint8_t>(needle[i - 1]) == 0xFFU) {
    --i;
  }
  if (i == 0) {
    return false;
  }
  out->assign(needle, 0, i);
  (*out)[i - 1] = static_cast<char>(static_cast<uint8_t>((*out)[i - 1]) + 1U);
  return true;
}

// One region's match count. nullopt = the fast path hit a structural
// surprise (hostile/truncated extent); the caller re-runs the row through
// the bounds-checked generic decoder instead of trusting the walk.
std::optional<uint64_t> VarcharRegionMatchCount(const char* r, Scheme s,
                                                uint32_t /*param*/, uint32_t n,
                                                const char* region_end,
                                                const StrPredicate& p) {
  if (n == 0) {
    return uint64_t{0};
  }
  if (region_end == nullptr || region_end <= r) {
    return std::nullopt;
  }
  switch (s) {
    case Scheme::kConst: {
      if (r + 4 > region_end) {
        return std::nullopt;
      }
      const uint32_t len = ReadBE32(r);
      if (r + 4 + len > region_end) {
        return std::nullopt;
      }
      return p.Eval(std::string_view(r + 4, len)) ? uint64_t{n} : uint64_t{0};
    }
    case Scheme::kPlain: {
      const char* q = r;
      uint64_t cnt = 0;
      for (uint32_t i = 0; i < n; ++i) {
        if (q + 4 > region_end) {
          return std::nullopt;
        }
        const uint32_t len = ReadBE32(q);
        if (q + 4 + len > region_end) {
          return std::nullopt;
        }
        if (p.Eval(std::string_view(q + 4, len))) {
          ++cnt;
        }
        q += 4 + len;
      }
      return cnt;
    }
    case Scheme::kDict: {
      // The 2-byte code-count header must be inside the region BEFORE the
      // read (the kConst arm above / kFsst arm below and every sibling kDict
      // decoder gate the same way; a 1-byte cell at the data-area end would
      // otherwise read its ncodes from the footer's first byte).
      if (r + 2 > region_end) {
        return std::nullopt;
      }
      const uint16_t ncodes = ReadBE16(r);
      const int cw = BitsNeeded(ncodes > 0 ? ncodes - 1 : 0);
      const size_t dict_base =
          2 + ((static_cast<size_t>(n) * static_cast<size_t>(cw) + 7) / 8);
      if (r + dict_base > region_end) {
        return std::nullopt;
      }
      if (ncodes == 0) {
        // Every code decodes to "" (matches VarcharRegionAt's clamp).
        return p.Eval(std::string_view()) ? uint64_t{n} : uint64_t{0};
      }
      const char* dict = r + dict_base;
      std::vector<uint8_t> code_pass(static_cast<size_t>(ncodes) + 1, 0);
      const char* d = dict;
      for (uint16_t c = 0; c < ncodes; ++c) {
        if (d + 4 > region_end) {
          return std::nullopt;
        }
        const uint32_t len = ReadBE32(d);
        if (d + 4 + len > region_end) {
          return std::nullopt;
        }
        code_pass[c] = p.Eval(std::string_view(d + 4, len)) ? 1 : 0;
        d += 4 + len;
      }
      // Codes >= ncodes decode to "" (clamp bucket), same as the decoder.
      code_pass[ncodes] = p.Eval(std::string_view()) ? 1 : 0;
      WordBitReader br(r + 2, r + dict_base);
      uint64_t cnt = 0;
      for (uint32_t i = 0; i < n; ++i) {
        const uint64_t code = br.get(cw);
        cnt += code_pass[code < ncodes ? code : ncodes];
      }
      return cnt;
    }
    case Scheme::kOpDict: {
      // Sorted dictionary: the predicate maps to a contiguous rank window.
      // One linear walk materializes the entry views (pointer arithmetic
      // only -- the comparisons the kDict pass table spends above happen as
      // 2 x log2(d) binary-search steps instead), then the rows scan as a
      // branch-free window test. Gates mirror the kDict arm above.
      if (r + 2 > region_end) {
        return std::nullopt;
      }
      const uint16_t ncodes = ReadBE16(r);
      const int cw = BitsNeeded(ncodes > 0 ? ncodes - 1 : 0);
      const size_t dict_base =
          2 + ((static_cast<size_t>(n) * static_cast<size_t>(cw) + 7) / 8);
      if (r + dict_base > region_end) {
        return std::nullopt;
      }
      if (ncodes == 0) {
        // Every code decodes to "" (matches VarcharRegionAt's clamp).
        return p.Eval(std::string_view()) ? uint64_t{n} : uint64_t{0};
      }
      std::vector<std::string_view> entries;
      entries.reserve(ncodes);
      const char* d = r + dict_base;
      for (uint16_t c = 0; c < ncodes; ++c) {
        if (d + 4 > region_end) {
          return std::nullopt;
        }
        const uint32_t len = ReadBE32(d);
        if (d + 4 + len > region_end) {
          return std::nullopt;
        }
        entries.emplace_back(d + 4, len);
        d += 4 + len;
      }
      // lb/ub over the ascending entries (char_traits compares unsigned
      // bytes, the same order StrPredicate and the encoder sort in).
      auto lb = [&](std::string_view key) {
        uint16_t a = 0, b = ncodes;
        while (a < b) {
          const auto m = static_cast<uint16_t>(a + ((b - a) / 2));
          if (entries[m] < key) {
            a = static_cast<uint16_t>(m + 1);
          } else {
            b = m;
          }
        }
        return a;
      };
      auto ub = [&](std::string_view key) {
        uint16_t a = 0, b = ncodes;
        while (a < b) {
          const auto m = static_cast<uint16_t>(a + ((b - a) / 2));
          if (!(key < entries[m])) {
            a = static_cast<uint16_t>(m + 1);
          } else {
            b = m;
          }
        }
        return a;
      };
      uint64_t wlo = 0, whi = ncodes;
      if (p.range) {
        // Half-open [lo, hi): codes of values >= lo start at lb(lo); values
        // < hi end at lb(hi).
        if (p.has_lo) {
          wlo = lb(p.lo);
        }
        if (p.has_hi) {
          whi = lb(p.hi);
        }
      } else if (p.op == StrScanOp::kNe) {
        // Complement of equality: count the rows equal to the needle and
        // subtract. A row equals needle when its code is the needle's rank
        // (present in the dict) or when it is a clamp code decoding to ""
        // and the needle is "".
        const uint16_t c = lb(p.needle);
        const bool has_eq_code = c < ncodes && entries[c] == p.needle;
        const bool clamp_eq = p.needle.empty();
        uint64_t eq = 0;
        WordBitReader br(r + 2, r + dict_base);
        for (uint32_t i = 0; i < n; ++i) {
          const uint64_t code = br.get(cw);
          eq += (has_eq_code && code == c) || (clamp_eq && code >= ncodes) ? 1
                                                                           : 0;
        }
        return static_cast<uint64_t>(n) - eq;
      } else {
        switch (p.op) {
          case StrScanOp::kEq: {
            const uint16_t c = lb(p.needle);
            wlo = c;
            whi = (c < ncodes && entries[c] == p.needle)
                      ? static_cast<uint16_t>(c + 1)
                      : c;
            break;
          }
          case StrScanOp::kLt:
            whi = lb(p.needle);
            break;
          case StrScanOp::kLe:
            whi = ub(p.needle);
            break;
          case StrScanOp::kGe:
            wlo = lb(p.needle);
            break;
          case StrScanOp::kGt:
            wlo = ub(p.needle);
            break;
          case StrScanOp::kNe:
            break;  // handled above
          case StrScanOp::kPrefix: {
            // The sorted dictionary turns a prefix into a contiguous rank
            // window: the entries in [needle, upper) are the ones that start
            // with the needle.
            wlo = lb(p.needle);
            std::string upper;
            whi = PrefixUpperBound(p.needle, &upper) ? lb(upper) : ncodes;
            break;
          }
        }
      }
      // A clamp decodes to "", even if "" is absent from the dictionary.
      // Its insertion rank can coincide with a different matching value.
      const bool clamp_pass = p.Eval(std::string_view());
      const bool exact_width = (1ULL << cw) == ncodes;
      WordBitReader br(r + 2, r + dict_base);
      uint64_t cnt = 0;
      for (uint32_t i = 0; i < n; ++i) {
        const uint64_t code = br.get(cw);
        // Nested ternary form tripped readability-avoid-nested-conditional-
        // operator; the folded form is equivalent: an exact code space has
        // no clamp bucket, and in-window codes satisfy the predicate.
        const bool pass_window = exact_width || code < ncodes;
        const bool in_window = code - wlo < whi - wlo;
        const bool ok = pass_window ? in_window : clamp_pass;
        cnt += ok ? 1 : 0;
      }
      return cnt;
    }
    case Scheme::kFsst: {
      if (r + 6 > region_end) {
        return std::nullopt;
      }
      const uint16_t nsym = ReadBE16(r);
      // Same cap as VarcharRegionAt (which fails closed to "" above this):
      // accepting bigger symbol tables here would make the pushdown count
      // rows the decode path reports as "".
      if (nsym > 256) {
        return std::nullopt;
      }
      const char* sp = r + 2;
      const uint32_t tsl = ReadBE32(sp);
      sp += 4;
      std::vector<std::string_view> sym(nsym);
      for (uint16_t c = 0; c < nsym; ++c) {
        if (sp + 1 > region_end) {
          return std::nullopt;
        }
        const auto sl = static_cast<uint8_t>(*sp++);
        if (sp + sl > region_end) {
          return std::nullopt;
        }
        sym[c] = std::string_view(sp, sl);
        sp += sl;
      }
      const char* otable = sp;
      if (otable + (static_cast<size_t>(n) * 4) > region_end) {
        return std::nullopt;
      }
      const char* stream = otable + (static_cast<size_t>(n) * 4);
      if (stream + tsl > region_end) {
        return std::nullopt;
      }
      std::string scratch;
      uint64_t cnt = 0;
      for (uint32_t i = 0; i < n; ++i) {
        const uint32_t code_off =
            ReadBE32(otable + (static_cast<size_t>(i) * 4));
        const uint32_t next_off =
            (i + 1 < n) ? ReadBE32(otable + ((static_cast<size_t>(i) + 1) * 4))
                        : tsl;
        if (code_off > next_off || next_off > tsl) {
          return std::nullopt;
        }
        scratch.clear();
        const auto* cp = reinterpret_cast<const uint8_t*>(stream + code_off);
        const auto* cend = reinterpret_cast<const uint8_t*>(stream + next_off);
        while (cp < cend) {
          const uint8_t code = *cp++;
          if (code == 0) {
            if (cp >= cend) {
              break;
            }
            scratch.push_back(static_cast<char>(*cp++));
          } else if (code <= nsym) {
            scratch.append(sym[code - 1]);
          }
        }
        if (p.Eval(scratch)) {
          ++cnt;
        }
      }
      return cnt;
    }
    default:
      return std::nullopt;  // generic decode path below
  }
}

uint64_t VarcharRegionMatchCountGeneric(const char* r, Scheme s, uint32_t param,
                                        uint32_t n, const char* region_end,
                                        const StrPredicate& p) {
  uint64_t cnt = 0;
  for (uint32_t i = 0; i < n; ++i) {
    const Value v = VarcharRegionAt(r, s, param, n, i, region_end);
    if (v.IsNull()) {
      if (p.Eval(std::string_view())) {
        ++cnt;
      }
    } else if (p.Eval(v.AsStringView())) {
      ++cnt;
    }
  }
  return cnt;
}

// The row indices (LOCAL to the region) that satisfy the predicate.
//
// Returns false when the fast path hit a structural surprise (a hostile or
// truncated extent); the caller then re-runs the region through the
// bounds-checked generic walk.
bool VarcharRegionMatchRows(const char* r, Scheme s, uint32_t param, uint32_t n,
                            const char* region_end, const StrPredicate& p,
                            std::vector<uint32_t>* out) {
  if (n == 0) {
    return true;
  }
  if (region_end == nullptr || region_end <= r) {
    return false;
  }
  // The generic walk: decode every row and evaluate. The decode is the
  // same bounds-checked one the count path uses.
  for (uint32_t i = 0; i < n; ++i) {
    const Value v = VarcharRegionAt(r, s, param, n, i, region_end);
    const bool hit =
        v.IsNull() ? p.Eval(std::string_view()) : p.Eval(v.AsStringView());
    if (hit) {
      out->push_back(i);
    }
  }
  return true;
}

uint64_t VarcharCountWith(const PaxChunk& chunk, slot_t col,
                          const StrPredicate& p) {
  const PaxChunk::Footer& f = chunk.GetFooter();
  if (col >= f.column_count) {
    return 0;
  }
  // Hand-built-footer guard, same contract as ReduceColumn/TopKColumn.
  if (f.row_counts.size() < f.row_group_count ||
      f.column_offsets.size() <
          static_cast<size_t>(f.row_group_count) * f.column_count ||
      f.encodings.size() < f.column_offsets.size() ||
      f.params.size() < f.column_offsets.size()) {
    return 0;
  }
  uint64_t total = 0;
  for (uint32_t g = 0; g < f.row_group_count; ++g) {
    const uint16_t rc = f.row_counts[g];
    if (rc == 0) {
      continue;
    }
    const uint32_t off = (g * f.column_count) + col;
    // Offset-VALUE validation, same contract as every sibling consumer
    // (ReadRow / PointLookup / ReduceColumn / VectorizedScanColumn): the
    // raw `off > data.size()` gate this used to apply admitted offsets
    // pointing into the footer bytes, forming a wild pointer that only the
    // differently-scoped reg_end check below caught. RegionStartAt rejects
    // anything past the data-area end so the pointer is never formed.
    const char* region = RegionStartAt(f, g, col, chunk.Data(), 0);
    if (region == nullptr) {
      continue;
    }
    const char* reg_end = RegionEndAt(f, g, col, chunk.Data());
    // An unboundable region cannot be walked safely in any path; skip it
    // (contributes 0) rather than handing the generic decoder an unbounded
    // extent.
    if (reg_end == nullptr || reg_end <= region) {
      continue;
    }
    const auto s = static_cast<Scheme>(f.encodings[off]);
    const uint32_t prm = f.params[off];
    std::optional<uint64_t> c =
        VarcharRegionMatchCount(region, s, prm, rc, reg_end, p);
    if (!c.has_value()) {
      c = VarcharRegionMatchCountGeneric(region, s, prm, rc, reg_end, p);
    }
    total += *c;
  }
  return total;
}

uint64_t VarcharGateAndRecord(const PaxChunk& chunk, slot_t col,
                              const Schema* sc) {
  if (col >= chunk.GetFooter().column_count) {
    return 0;
  }
  if (sc != nullptr && (col >= sc->ColumnCount() ||
                        sc->GetColumn(col).Type() != ValueType::kVarChar)) {
    return 0;  // predicate pushdown is a varchar-column surface
  }
  return 1;  // gate passed
}

}  // namespace

uint64_t VarcharFilterCount(const PaxChunk& chunk, slot_t col, StrScanOp op,
                            std::string_view needle, const Schema* sc) {
  if (VarcharGateAndRecord(chunk, col, sc) == 0U) {
    return 0;
  }
  StrPredicate p;
  p.op = op;
  p.needle = std::string(needle);
  return VarcharCountWith(chunk, col, p);
}

uint64_t VarcharRangeCount(const PaxChunk& chunk, slot_t col,
                           std::optional<std::string_view> lo,
                           std::optional<std::string_view> hi,
                           const Schema* sc) {
  if (VarcharGateAndRecord(chunk, col, sc) == 0U) {
    return 0;
  }
  if (lo.has_value() && hi.has_value() && *lo >= *hi) {
    return 0;
  }
  StrPredicate p;
  p.range = true;
  if (lo.has_value()) {
    p.has_lo = true;
    p.lo = std::string(*lo);
  }
  if (hi.has_value()) {
    p.has_hi = true;
    p.hi = std::string(*hi);
  }
  return VarcharCountWith(chunk, col, p);
}

namespace {

// The chunk-level selection: the same region walk the count path uses, but
// the matching rows are collected instead of counted.
PaxSelectionVector VarcharSelectionWith(const PaxChunk& chunk, slot_t col,
                                        const StrPredicate& p) {
  PaxSelectionVector sv;
  const PaxChunk::Footer& f = chunk.GetFooter();
  if (col >= f.column_count) {
    return sv;
  }
  // Hand-built-footer guard, same contract as the count path.
  if (f.row_counts.size() < f.row_group_count ||
      f.column_offsets.size() <
          static_cast<size_t>(f.row_group_count) * f.column_count ||
      f.encodings.size() < f.column_offsets.size() ||
      f.params.size() < f.column_offsets.size()) {
    return sv;
  }
  const size_t total_rows = chunk.TotalRowCount();
  sv.bits.assign((total_rows + 63) / 64, 0);
  uint64_t base = 0;
  std::vector<uint32_t> local;
  for (uint32_t g = 0; g < f.row_group_count; ++g) {
    const uint16_t rc = f.row_counts[g];
    if (rc == 0) {
      continue;
    }
    const uint32_t off = (g * f.column_count) + col;
    const char* region = RegionStartAt(f, g, col, chunk.Data(), 0);
    if (region == nullptr) {
      base += rc;
      continue;
    }
    const char* reg_end = RegionEndAt(f, g, col, chunk.Data());
    if (reg_end == nullptr || reg_end <= region) {
      base += rc;
      continue;
    }
    const auto s = static_cast<Scheme>(f.encodings[off]);
    const uint32_t prm = f.params[off];
    local.clear();
    if (!VarcharRegionMatchRows(region, s, prm, rc, reg_end, p, &local)) {
      // A structural surprise in the fast path: re-run the region through
      // the bounds-checked generic walk.
      local.clear();
      for (uint32_t i = 0; i < rc; ++i) {
        const Value v = VarcharRegionAt(region, s, prm, rc, i, reg_end);
        const bool hit =
            v.IsNull() ? p.Eval(std::string_view()) : p.Eval(v.AsStringView());
        if (hit) {
          local.push_back(i);
        }
      }
    }
    for (uint32_t i : local) {
      const uint64_t global = base + i;
      sv.bits[global >> 6] |= (uint64_t{1} << (global & 63));
      ++sv.count;
    }
    base += rc;
  }
  return sv;
}

}  // namespace

PaxSelectionVector VarcharFilterSelection(const PaxChunk& chunk, slot_t col,
                                          StrScanOp op, std::string_view needle,
                                          const Schema* sc) {
  if (VarcharGateAndRecord(chunk, col, sc) == 0U) {
    return {};
  }
  StrPredicate p;
  p.op = op;
  p.needle = std::string(needle);
  return VarcharSelectionWith(chunk, col, p);
}

PaxSelectionVector VarcharRangeSelection(const PaxChunk& chunk, slot_t col,
                                         std::optional<std::string_view> lo,
                                         std::optional<std::string_view> hi,
                                         const Schema* sc) {
  if (VarcharGateAndRecord(chunk, col, sc) == 0U) {
    return {};
  }
  if (lo.has_value() && hi.has_value() && *lo >= *hi) {
    return {};
  }
  StrPredicate p;
  p.range = true;
  if (lo.has_value()) {
    p.has_lo = true;
    p.lo = std::string(*lo);
  }
  if (hi.has_value()) {
    p.has_hi = true;
    p.hi = std::string(*hi);
  }
  return VarcharSelectionWith(chunk, col, p);
}

std::vector<uint32_t> SelectionRows(const PaxSelectionVector& sv) {
  std::vector<uint32_t> rows;
  rows.reserve(static_cast<size_t>(sv.count));
  const size_t words = sv.bits.size();
  for (size_t w = 0; w < words; ++w) {
    uint64_t word = sv.bits[w];
    while (word != 0) {
      const uint64_t bit = word & (~word + 1);  // the lowest set bit
      rows.push_back(static_cast<uint32_t>(
          (w * 64) + static_cast<size_t>(__builtin_ctzll(bit))));
      word ^= bit;
    }
  }
  return rows;
}

}  // namespace tinylamb
