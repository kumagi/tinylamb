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

namespace {

struct StrPredicate {
  StrScanOp op = StrScanOp::kEq;
  bool range = false;
  std::string_view needle;
  std::optional<std::string_view> lo, hi;

  [[nodiscard]] bool Eval(std::string_view v) const {
    if (range) {
      return (!lo || *lo <= v) && (!hi || v < *hi) && (!lo || !hi || *lo < *hi);
    }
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
        return v.starts_with(needle);
    }
    return false;
  }
};

bool ReadLenPrefixed(const char** q, const char* end, std::string_view* out) {
  if (*q + 4 > end) {
    return false;
  }
  const uint32_t len = ReadBE32(*q);
  if (static_cast<size_t>(end - (*q + 4)) < len) {
    return false;
  }
  *out = std::string_view(*q + 4, len);
  *q += 4 + len;
  return true;
}

// Lean proof: lean/TinylambOpt/ResearchProofs/DictPrefixMonotonicRange.lean
//   (sound)
bool PrefixUpperBound(std::string_view needle, std::string* out) {
  size_t i = needle.size();
  while (i > 0 && static_cast<uint8_t>(needle[i - 1]) == 0xFFU) {
    --i;
  }
  if (i == 0) {
    return false;
  }
  out->assign(needle.substr(0, i));
  (*out)[i - 1] = static_cast<char>(static_cast<uint8_t>((*out)[i - 1]) + 1U);
  return true;
}

std::optional<uint64_t> VarcharRegionMatchCount(const char* r, Scheme s,
                                                uint32_t n, const char* end,
                                                const StrPredicate& p) {
  if (n == 0) {
    return uint64_t{0};
  }
  if (end == nullptr || end <= r) {
    return std::nullopt;
  }
  if (s == Scheme::kConst || s == Scheme::kPlain) {
    const char* q = r;
    std::string_view sv;
    if (s == Scheme::kConst) {
      return ReadLenPrefixed(&q, end, &sv)
                 ? std::optional<uint64_t>(p.Eval(sv) ? n : 0)
                 : std::nullopt;
    }
    uint64_t cnt = 0;
    for (uint32_t i = 0; i < n; ++i) {
      if (!ReadLenPrefixed(&q, end, &sv)) {
        return std::nullopt;
      }
      cnt += static_cast<uint64_t>(p.Eval(sv));
    }
    return cnt;
  }
  if (s == Scheme::kDict || s == Scheme::kOpDict) {
    if (r + 2 > end) {
      return std::nullopt;
    }
    if (ReadBE16(r) == 0) {
      return p.Eval({}) ? uint64_t{n} : uint64_t{0};
    }
    ParsedDictHeader d;
    std::vector<std::string_view> entries;
    if (!ParseDictHeader(r, end, n, 0, &d) ||
        !ReadVarcharDictEntries(d.dict, end, d.ncodes, &entries)) {
      return std::nullopt;
    }
    WordBitReader br(d.codes, d.dict);
    uint64_t cnt = 0;
    if (s == Scheme::kDict) {
      std::vector<uint8_t> pass(static_cast<size_t>(d.ncodes) + 1, 0);
      for (uint16_t c = 0; c < d.ncodes; ++c) {
        pass[c] = p.Eval(entries[c]) ? 1 : 0;
      }
      pass[d.ncodes] = p.Eval({}) ? 1 : 0;
      for (uint32_t i = 0; i < n; ++i) {
        const uint64_t code = br.get(d.cw);
        cnt += pass[code < d.ncodes ? code : d.ncodes];
      }
      return cnt;
    }
    auto bnd = [&](std::string_view k, bool upper) {
      const auto it = upper
                          ? std::upper_bound(entries.begin(), entries.end(), k)
                          : std::lower_bound(entries.begin(), entries.end(), k);
      return static_cast<uint64_t>(it - entries.begin());
    };
    const bool invert = !p.range && p.op == StrScanOp::kNe;
    uint64_t wlo = 0, whi = d.ncodes;
    if (p.range) {
      wlo = p.lo ? bnd(*p.lo, false) : 0;
      whi = p.hi ? bnd(*p.hi, false) : d.ncodes;
    } else if (p.op == StrScanOp::kEq || p.op == StrScanOp::kNe) {
      wlo = bnd(p.needle, false);
      whi = (wlo < d.ncodes && entries[wlo] == p.needle) ? wlo + 1 : wlo;
    } else if (p.op == StrScanOp::kPrefix) {
      wlo = bnd(p.needle, false);
      std::string upper;
      whi = PrefixUpperBound(p.needle, &upper) ? bnd(upper, false) : d.ncodes;
    } else if (p.op == StrScanOp::kLt || p.op == StrScanOp::kLe) {
      whi = bnd(p.needle, p.op == StrScanOp::kLe);
    } else {
      wlo = bnd(p.needle, p.op == StrScanOp::kGt);
    }
    const bool clamp = invert ? p.needle.empty() : p.Eval({});
    const bool exact = (1ULL << d.cw) == d.ncodes;
    for (uint32_t i = 0; i < n; ++i) {
      const uint64_t code = br.get(d.cw);
      cnt += static_cast<uint64_t>(
          (exact || code < d.ncodes) ? (code - wlo < whi - wlo) : clamp);
    }
    return invert ? static_cast<uint64_t>(n) - cnt : cnt;
  }
  if (s == Scheme::kFsst) {
    ParsedFsstRegion fsst;
    if (!ParseFsstRegionHeader(r, end, n, 256, &fsst)) {
      return std::nullopt;
    }
    std::string scratch;
    uint64_t cnt = 0;
    for (uint32_t i = 0; i < n; ++i) {
      uint32_t off = 0, next = 0;
      if (!ReadFsstRowSpan(fsst.offsets, fsst.stream_len, n, i, &off, &next)) {
        return std::nullopt;
      }
      DecodeFsstStreamSlice(fsst.stream, off, next, fsst.symbol_count,
                            fsst.symbols, SIZE_MAX, false, false, &scratch);
      cnt += static_cast<uint64_t>(p.Eval(scratch));
    }
    return cnt;
  }
  return std::nullopt;
}

uint64_t EvalVarcharCol(const PaxChunk& chunk, slot_t col, const Schema* sc,
                        const StrPredicate& p, PaxSelectionVector* sv) {
  const auto& f = chunk.GetFooter();
  if (col >= f.column_count || !FooterArraysValid(f) ||
      (sc != nullptr && (col >= sc->ColumnCount() ||
                         sc->GetColumn(col).Type() != ValueType::kVarChar)) ||
      (p.range && p.lo && p.hi && *p.lo >= *p.hi)) {
    return 0;
  }
  if (sv != nullptr) {
    sv->bits.assign((chunk.TotalRowCount() + 63) / 64, 0);
  }
  const size_t data_end = ChunkDataEnd(f, chunk.Data());
  uint64_t base = 0, total = 0;
  for (uint32_t g = 0; g < f.row_group_count; ++g) {
    const uint16_t rc = f.row_counts[g];
    const size_t oi = (static_cast<size_t>(g) * f.column_count) + col;
    const char* reg = nullptr;
    const char* end = nullptr;
    if (rc != 0 &&
        ResolveCellRegionSpan(f, oi, data_end, chunk.Data(), &reg, &end) &&
        end > reg) {
      const auto s = static_cast<Scheme>(f.encodings[oi]);
      if (sv == nullptr) {
        if (auto c = VarcharRegionMatchCount(reg, s, rc, end, p)) {
          total += *c;
          base += rc;
          continue;
        }
      }
      for (uint32_t i = 0; i < rc; ++i) {
        const Value v = VarcharRegionAt(reg, s, f.params[oi], rc, i, end);
        if (p.Eval(v.IsNull() ? std::string_view() : v.AsStringView())) {
          if (sv != nullptr) {
            const uint64_t idx = base + i;
            sv->bits[idx >> 6] |= uint64_t{1} << (idx & 63);
            ++sv->count;
          } else {
            ++total;
          }
        }
      }
    }
    base += rc;
  }
  return total;
}

}  // namespace

uint64_t VarcharFilterCount(const PaxChunk& chunk, slot_t col, StrScanOp op,
                            std::string_view needle, const Schema* sc) {
  return EvalVarcharCol(
      chunk, col, sc,
      {.op = op, .range = false, .needle = needle, .lo = {}, .hi = {}},
      nullptr);
}

uint64_t VarcharRangeCount(const PaxChunk& chunk, slot_t col,
                           std::optional<std::string_view> lo,
                           std::optional<std::string_view> hi,
                           const Schema* sc) {
  return EvalVarcharCol(
      chunk, col, sc,
      {.op = StrScanOp::kEq, .range = true, .needle = {}, .lo = lo, .hi = hi},
      nullptr);
}

PaxSelectionVector VarcharFilterSelection(const PaxChunk& chunk, slot_t col,
                                          StrScanOp op, std::string_view needle,
                                          const Schema* sc) {
  PaxSelectionVector sv;
  EvalVarcharCol(
      chunk, col, sc,
      {.op = op, .range = false, .needle = needle, .lo = {}, .hi = {}}, &sv);
  return sv;
}

PaxSelectionVector VarcharRangeSelection(const PaxChunk& chunk, slot_t col,
                                         std::optional<std::string_view> lo,
                                         std::optional<std::string_view> hi,
                                         const Schema* sc) {
  PaxSelectionVector sv;
  EvalVarcharCol(
      chunk, col, sc,
      {.op = StrScanOp::kEq, .range = true, .needle = {}, .lo = lo, .hi = hi},
      &sv);
  return sv;
}

}  // namespace tinylamb
