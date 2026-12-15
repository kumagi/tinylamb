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
    case Scheme::kDict:
    case Scheme::kOpDict: {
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
        return p.Eval(std::string_view()) ? uint64_t{n} : uint64_t{0};
      }
      const char* d = r + dict_base;
      std::vector<std::string_view> entries;
      entries.reserve(ncodes);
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
      if (s == Scheme::kDict) {
        std::vector<uint8_t> code_pass(static_cast<size_t>(ncodes) + 1, 0);
        for (uint16_t c = 0; c < ncodes; ++c) {
          code_pass[c] = p.Eval(entries[c]) ? 1 : 0;
        }
        code_pass[ncodes] = p.Eval(std::string_view()) ? 1 : 0;
        WordBitReader br(r + 2, r + dict_base);
        uint64_t cnt = 0;
        for (uint32_t i = 0; i < n; ++i) {
          const uint64_t code = br.get(cw);
          cnt += code_pass[code < ncodes ? code : ncodes];
        }
        return cnt;
      }
      auto lb = [&](std::string_view key) {
        return static_cast<uint16_t>(
            std::lower_bound(entries.begin(), entries.end(), key) -
            entries.begin());
      };
      auto ub = [&](std::string_view key) {
        return static_cast<uint16_t>(
            std::upper_bound(entries.begin(), entries.end(), key) -
            entries.begin());
      };
      uint64_t wlo = 0, whi = ncodes;
      if (p.range) {
        if (p.has_lo) {
          wlo = lb(p.lo);
        }
        if (p.has_hi) {
          whi = lb(p.hi);
        }
      } else if (p.op == StrScanOp::kNe) {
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
            break;
          case StrScanOp::kPrefix: {
            wlo = lb(p.needle);
            std::string upper;
            whi = PrefixUpperBound(p.needle, &upper) ? lb(upper) : ncodes;
            break;
          }
        }
      }
      const bool clamp_pass = p.Eval(std::string_view());
      const bool exact_width = (1ULL << cw) == ncodes;
      WordBitReader br(r + 2, r + dict_base);
      uint64_t cnt = 0;
      for (uint32_t i = 0; i < n; ++i) {
        const uint64_t code = br.get(cw);
        const bool pass_window = exact_width || code < ncodes;
        const bool in_window = code - wlo < whi - wlo;
        cnt += (pass_window ? in_window : clamp_pass) ? 1 : 0;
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

bool ResolveVarcharCellBounds(const PaxChunk::Footer& f, slot_t col, uint32_t g,
                              const std::vector<char>& data,
                              const char** region, const char** reg_end,
                              Scheme* scheme, uint32_t* prm) {
  const uint32_t off = (g * f.column_count) + col;
  *region = RegionStartAt(f, g, col, data, 0);
  if (*region == nullptr) {
    return false;
  }
  *reg_end = RegionEndAt(f, g, col, data);
  if (*reg_end == nullptr || *reg_end <= *region) {
    return false;
  }
  *scheme = static_cast<Scheme>(f.encodings[off]);
  *prm = f.params[off];
  return true;
}

bool ValidVarcharFooter(const PaxChunk::Footer& f, slot_t col) {
  return col < f.column_count && f.row_counts.size() >= f.row_group_count &&
         f.column_offsets.size() >=
             static_cast<size_t>(f.row_group_count) * f.column_count &&
         f.encodings.size() >= f.column_offsets.size() &&
         f.params.size() >= f.column_offsets.size();
}

bool BuildRangePredicate(std::optional<std::string_view> lo,
                         std::optional<std::string_view> hi,
                         StrPredicate* out) {
  if (lo.has_value() && hi.has_value() && *lo >= *hi) {
    return false;
  }
  out->range = true;
  if (lo.has_value()) {
    out->has_lo = true;
    out->lo = std::string(*lo);
  }
  if (hi.has_value()) {
    out->has_hi = true;
    out->hi = std::string(*hi);
  }
  return true;
}

uint64_t VarcharCountWith(const PaxChunk& chunk, slot_t col,
                          const StrPredicate& p) {
  const PaxChunk::Footer& f = chunk.GetFooter();
  if (!ValidVarcharFooter(f, col)) {
    return 0;
  }
  uint64_t total = 0;
  for (uint32_t g = 0; g < f.row_group_count; ++g) {
    const uint16_t rc = f.row_counts[g];
    if (rc == 0) {
      continue;
    }
    const char* region = nullptr;
    const char* reg_end = nullptr;
    Scheme s = Scheme::kPlain;
    uint32_t prm = 0;
    if (!ResolveVarcharCellBounds(f, col, g, chunk.Data(), &region, &reg_end,
                                  &s, &prm)) {
      continue;
    }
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
  StrPredicate p;
  if (VarcharGateAndRecord(chunk, col, sc) == 0U ||
      !BuildRangePredicate(lo, hi, &p)) {
    return 0;
  }
  return VarcharCountWith(chunk, col, p);
}

namespace {

PaxSelectionVector VarcharSelectionWith(const PaxChunk& chunk, slot_t col,
                                        const StrPredicate& p) {
  PaxSelectionVector sv;
  const PaxChunk::Footer& f = chunk.GetFooter();
  if (!ValidVarcharFooter(f, col)) {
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
    const char* region = nullptr;
    const char* reg_end = nullptr;
    Scheme s = Scheme::kPlain;
    uint32_t prm = 0;
    if (!ResolveVarcharCellBounds(f, col, g, chunk.Data(), &region, &reg_end,
                                  &s, &prm)) {
      base += rc;
      continue;
    }
    local.clear();
    if (!VarcharRegionMatchRows(region, s, prm, rc, reg_end, p, &local)) {
      local.clear();
      for (uint32_t i = 0; i < rc; ++i) {
        const Value v = VarcharRegionAt(region, s, prm, rc, i, reg_end);
        if (p.Eval(v.IsNull() ? std::string_view() : v.AsStringView())) {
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
  StrPredicate p;
  if (VarcharGateAndRecord(chunk, col, sc) == 0U ||
      !BuildRangePredicate(lo, hi, &p)) {
    return {};
  }
  return VarcharSelectionWith(chunk, col, p);
}

}  // namespace tinylamb
