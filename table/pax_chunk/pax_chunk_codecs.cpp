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

#include <algorithm>
#include <array>
#include <cmath>
#include <utility>

#include "table/pax_chunk/pax_chunk.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb::pax_detail {

bool ParseRleBpRegion(const char* r, uint32_t n, uint32_t param,
                      const char* end, RleBpRegion* out) {
  if (r == nullptr || end == nullptr || end < r || n == 0 ||
      static_cast<size_t>(end - r) < 14) {
    return false;
  }
  const uint32_t value_width = static_cast<uint8_t>(r[8]);
  const uint32_t length_width = static_cast<uint8_t>(r[9]);
  const uint32_t runs = ReadBE32(r + 10);
  if (value_width == 0 || value_width > 64 || length_width == 0 ||
      length_width > 32 || runs == 0 || runs != param || runs > n) {
    return false;
  }
  const uint64_t value_bits = static_cast<uint64_t>(runs) * value_width;
  const uint64_t length_bits = static_cast<uint64_t>(runs) * length_width;
  const size_t value_bytes =
      (value_bits / 8) + static_cast<size_t>(value_bits % 8 != 0);
  const size_t length_bytes =
      (length_bits / 8) + static_cast<size_t>(length_bits % 8 != 0);
  if (value_bytes > static_cast<size_t>(end - r) - 14 ||
      length_bytes > static_cast<size_t>(end - r) - 14 - value_bytes) {
    return false;
  }
  RleBpRegion p;
  p.values = r + 14;
  p.lengths = p.values + value_bytes;
  p.n = n;
  p.runs = runs;
  p.value_width = value_width;
  p.length_width = length_width;
  p.base = static_cast<int64_t>(ReadBE64(r));
  uint64_t covered = 0;
  for (uint32_t i = 0; i < runs; ++i) {
    const auto length = static_cast<uint32_t>(
        UnpackBitAt(p.lengths, static_cast<uint64_t>(i) * length_width,
                    static_cast<int>(length_width)));
    if (length == 0 || static_cast<uint64_t>(length) > n - covered) {
      return false;
    }
    covered += length;
  }
  if (covered != n) {
    return false;
  }
  *out = p;
  return true;
}

int64_t RleBpValueAt(const RleBpRegion& p, uint32_t run) {
  if (run >= p.runs) {
    return 0;
  }
  const uint64_t offset =
      UnpackBitAt(p.values, static_cast<uint64_t>(run) * p.value_width,
                  static_cast<int>(p.value_width));
  return static_cast<int64_t>(static_cast<uint64_t>(p.base) + offset);
}

uint32_t RleBpLengthAt(const RleBpRegion& p, uint32_t run) {
  if (run >= p.runs) {
    return 0;
  }
  return static_cast<uint32_t>(
      UnpackBitAt(p.lengths, static_cast<uint64_t>(run) * p.length_width,
                  static_cast<int>(p.length_width)));
}

// ---------------------------------------------------------------------------
// kRleIdx (scheme 49): monotone run-length with a 16-run restart index.
//
//   [runs u32 BE][nidx u32 BE]
//   [values:  FOR-BA, runs entries: base 8B BE, bpv u8, runs*bpv LE offsets]
//   [lengths: FOR-BA, runs entries: base 8B BE, bpv u8, runs*bpv LE offsets]
//   [restart: nidx x u32 BE]  nidx == ceil(runs/16); entry e is the row index
//                             of run 16*e.
//
// Both payload streams reuse the byte-aligned FOR-BA layout (scheme 3) exactly,
// so the native/WASM decoders, the inner-extent arithmetic in ValidateWalk and
// the FOR-BA offset decoding are shared with the existing scheme instead of
// being re-derived here.
//
// The encoder gates on NON-DECREASING input, so the run values are themselves
// sorted and the restart table turns row -> run into a binary search plus a
// <= 15-run walk. That is what the read paths below rely on; the sortedness
// invariant itself is enforced by EncRleIdxI64 and re-checked by ValidateWalk
// (the same split Elias-Fano makes for its own binary-searchable arm), so the
// read-side parse stays O(nidx) -- nidx <= 64 for a 1,024-row region -- instead
// of re-walking every run.

// Byte-aligned FOR-BA offset load. `bpv` is already capped to [1,8] by the
// parser and the caller bounds `p` against the region, so the assembly loop is
// shift-safe by construction.
uint64_t RleIdxForBaOff(const char* p, uint32_t bpv) {
  uint64_t off = 0;
  for (uint32_t b = 0; b < bpv; ++b) {
    off |= static_cast<uint64_t>(static_cast<unsigned char>(p[b])) << (b * 8U);
  }
  return off;
}

bool ParseRleIdxRegion(const char* r, uint32_t n, uint32_t param,
                       const char* end, RleIdxRegion* out) {
  if (r == nullptr || end == nullptr || end < r || out == nullptr || n == 0 ||
      n > PaxChunk::kRowGroupSize || param == 0) {
    return false;
  }
  if (static_cast<size_t>(end - r) < 8) {
    return false;
  }
  const uint32_t runs = ReadBE32(r);
  const uint32_t nidx = ReadBE32(r + 4);
  if (runs == 0 || runs > n || runs != param || nidx == 0) {
    return false;
  }
  if (nidx != (runs + kRleIdxRestartStride - 1) / kRleIdxRestartStride) {
    return false;
  }
  // Both FOR-BA headers live at fixed offsets: values at +8, lengths right
  // after the value stream, whose extent is a function of `runs` and `bpv`.
  const char* vhead = r + 8;
  if (vhead + 9 > end) {
    return false;
  }
  const uint32_t value_bpv = static_cast<uint8_t>(vhead[8]);
  if (value_bpv == 0 || value_bpv > 8) {
    return false;
  }
  const size_t value_bytes = static_cast<size_t>(runs) * value_bpv;
  const char* lhead = vhead + 9 + value_bytes;
  if (lhead + 9 > end) {
    return false;
  }
  const uint32_t length_bpv = static_cast<uint8_t>(lhead[8]);
  if (length_bpv == 0 || length_bpv > 8) {
    return false;
  }
  const size_t length_bytes = static_cast<size_t>(runs) * length_bpv;
  const char* restart = lhead + 9 + length_bytes;
  if (restart + (static_cast<size_t>(nidx) * 4) > end) {
    return false;
  }

  RleIdxRegion p;
  p.values = vhead;
  p.lengths = lhead;
  p.restart = restart;
  p.n = n;
  p.runs = runs;
  p.nidx = nidx;
  p.value_bpv = value_bpv;
  p.length_bpv = length_bpv;
  p.value_base = static_cast<int64_t>(ReadBE64(vhead));
  p.length_base = static_cast<int64_t>(ReadBE64(lhead));
  // Restart-table integrity: entry 0 is row 0, entries are non-decreasing and
  // inside the region. This is the table every bounded walk below anchors on,
  // so a hostile value here must not be able to move a walk's start.
  uint32_t previous = 0;
  for (uint32_t e = 0; e < nidx; ++e) {
    const uint32_t row = ReadBE32(restart + (static_cast<size_t>(e) * 4));
    if (row < previous || row > n) {
      return false;
    }
    previous = row;
  }
  if (ReadBE32(restart) != 0) {
    return false;
  }
  *out = p;
  return true;
}

int64_t RleIdxValueAt(const RleIdxRegion& p, uint32_t run) {
  if (run >= p.runs) {
    return 0;
  }
  // FOR-BA payload starts one byte past the header (base 8B + bpv 1B).
  const uint64_t offset = RleIdxForBaOff(
      p.values + 9 + (static_cast<size_t>(run) * p.value_bpv), p.value_bpv);
  return static_cast<int64_t>(static_cast<uint64_t>(p.value_base) + offset);
}

uint32_t RleIdxLengthAt(const RleIdxRegion& p, uint32_t run) {
  if (run >= p.runs) {
    return 0;
  }
  const uint64_t offset = RleIdxForBaOff(
      p.lengths + 9 + (static_cast<size_t>(run) * p.length_bpv), p.length_bpv);
  return static_cast<uint32_t>(static_cast<uint64_t>(p.length_base) + offset);
}

// Row index at which run `run` starts. O(1) from the restart table plus a walk
// of at most kRleIdxRestartStride - 1 lengths; the walk is clamped at n so a
// malformed stream degrades to "no such run" instead of reading past n.
uint32_t RleIdxRowBefore(const RleIdxRegion& p, uint32_t run) {
  if (run == 0) {
    return 0;
  }
  if (run >= p.runs) {
    return p.n;
  }
  const uint32_t entry = run / kRleIdxRestartStride;
  uint64_t row = ReadBE32(p.restart + (static_cast<size_t>(entry) * 4));
  for (uint32_t i = entry * kRleIdxRestartStride; i < run; ++i) {
    row += RleIdxLengthAt(p, i);
  }
  return static_cast<uint32_t>(row > p.n ? p.n : row);
}

// Run holding `row`: binary search over the restart table (O(log nidx)) plus a
// bounded walk. Returns `runs` when the row falls past every run.
uint32_t RleIdxRunAt(const RleIdxRegion& p, uint32_t row) {
  if (row >= p.n) {
    return p.runs;
  }
  uint32_t lo = 0;
  uint32_t hi = p.nidx;  // first entry whose row > `row`
  while (lo < hi) {
    const uint32_t mid = lo + ((hi - lo) / 2);
    if (ReadBE32(p.restart + (static_cast<size_t>(mid) * 4)) <= row) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  if (lo == 0) {
    return 0;
  }
  uint32_t run = (lo - 1) * kRleIdxRestartStride;
  uint64_t at = ReadBE32(p.restart + (static_cast<size_t>(lo - 1) * 4));
  while (run < p.runs && at <= row) {
    at += RleIdxLengthAt(p, run);
    if (at > row) {
      break;
    }
    ++run;
  }
  return run;
}

// First run whose value is >= `key` (std::lower_bound over the sorted run
// values). Relies on the monotone-input invariant (encoder + ValidateWalk),
// exactly like the Elias-Fano arm: a hand-built footer that bypasses
// ValidateWalk can only make this return a valid run index, never an
// out-of-region read.
uint32_t RleIdxLowerBound(const RleIdxRegion& p, int64_t key) {
  uint32_t lo = 0;
  uint32_t hi = p.runs;
  while (lo < hi) {
    const uint32_t mid = lo + ((hi - lo) / 2);
    if (RleIdxValueAt(p, mid) < key) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

// First run whose value is > `key` (std::upper_bound).
uint32_t RleIdxUpperBound(const RleIdxRegion& p, int64_t key) {
  uint32_t lo = 0;
  uint32_t hi = p.runs;
  while (lo < hi) {
    const uint32_t mid = lo + ((hi - lo) / 2);
    if (RleIdxValueAt(p, mid) <= key) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

// The passing runs form ONE contiguous run window for every CompareOp, because
// the run values are sorted: each comparison's truth set is an interval in the
// run index, and the interval's endpoints are exactly the two value bounds
// around `lit`. EQ is the degenerate case [lower_bound, upper_bound) -- with a
// run-length encoding the run values are strictly increasing, so that window
// holds at most one run, but the two-bound form is used anyway because it stays
// correct if a future encoder ever emits equal adjacent run values.
//
// (Bisecting on `passes(mid)` directly would be wrong for EQ: the truth set
// true,false,false,... is not monotone increasing, so that bisection would
// converge past the matching run.)
bool RleIdxPassingWindow(const RleIdxRegion& p, PaxChunk::CompareOp op,
                         int64_t lit, uint32_t* first, uint32_t* last) {
  uint32_t f = 0;
  uint32_t l = p.runs;
  switch (op) {
    case PaxChunk::CompareOp::kLe:
      l = RleIdxUpperBound(p, lit);
      break;
    case PaxChunk::CompareOp::kLt:
      l = RleIdxLowerBound(p, lit);
      break;
    case PaxChunk::CompareOp::kGe:
      f = RleIdxLowerBound(p, lit);
      break;
    case PaxChunk::CompareOp::kGt:
      f = RleIdxUpperBound(p, lit);
      break;
    case PaxChunk::CompareOp::kEq:
      f = RleIdxLowerBound(p, lit);
      l = RleIdxUpperBound(p, lit);
      break;
    default:
      return false;
  }
  *first = f;
  *last = l;
  return true;
}

// ---------------------------------------------------------------------------
// kStreamVByte (scheme 50): byte-aligned variable-byte ("group varint") with a
// separate control plane and a block index.
//
//   [stream_len u32 BE][nblk u16 BE][block_off: nblk x u16 BE]
//   [ctrl: ceil(n/4) bytes][payload: stream_len bytes]
//
// ctrl byte c holds the 2-bit width selectors of values 4c..4c+3, MSB-first
// (selector s => the value occupies s+1 bytes). The payload is those values
// back to back, each little-endian in its own width, holding the value's
// ZIGZAG encoding truncated to that width. block_off[b] is the payload offset
// of value b*kStreamVByteBlock, so a probe is that one lookup plus a walk of at
// most kStreamVByteBlock-1 widths inside the block.
//
// Two properties the rest of the engine does not have:
//
//  * BYTE-ADDRESSABLE VALUES. Every other 2-4-byte int codec bit-packs, so a
//    value straddles byte boundaries and a reader must reproduce this engine's
//    exact bit order (the reason the ValidateWalk / WASM parse_footer cases
//    have to stay in lockstep). Here a value is whole bytes: one unaligned
//    load plus `u>>1 ^ -(u&1)`.
//  * A BOUNDED, INDEXED PROBE. The control plane alone cannot place value i
//    (its payload offset is the prefix sum of ALL preceding widths, so reading
//    it is O(n)); the block index is what turns that into O(<=15) -- the same
//    trick kRleIdx's 16-run restart, kDeltaFor's 128-row checkpoints and
//    kXorForC's seek table play, at 2 bytes per 16 values (0.125 B/row).
//    That is the difference from kSimple8b, the nearest rival in size, whose
//    probe replays up to 240 rows of words from the region head.
//
// stream_len is the exact cell extent (a function of n and the walked width
// sum), so ValidateWalk pins the header AND every block_off against the walk,
// and the WASM parse_footer derives the identical number. The width sum is at
// most 4n <= 4096, which is why the block offsets fit in u16. A hand-built
// footer can therefore only make the parse fail closed, never over-read: every
// extent below is checked against `end` before a single load.

// Zigzag: maps int64 onto uint64 order-preservingly, so a truncated low word
// still decodes exactly (the encoder bails above 4 bytes, so nothing is lost).
uint64_t StreamVByteZigZag(int64_t v) {
  return (static_cast<uint64_t>(v) << 1) ^ static_cast<uint64_t>(v >> 63);
}
int64_t StreamVByteUnZigZag(uint64_t z) {
  return static_cast<int64_t>((z >> 1) ^ (~(z & 1) + 1));
}

// Width in bytes of value `i` (1..4). `i < n` is a caller contract; the
// control plane is ctrl_len = ceil(n/4) bytes, validated once by the parse.
uint32_t StreamVByteWidth(const StreamVByteRegion& v, uint32_t i) {
  const uint32_t c = v.ctrl[i / kStreamVBytePerCtrl];
  return ((c >> (6 - 2 * (i % kStreamVBytePerCtrl))) & 0x3) + 1;
}

// Assemble the little-endian zigzag word of value `off` in the payload.
int64_t StreamVByteLoad(const StreamVByteRegion& v, uint32_t off, uint32_t w) {
  uint32_t raw = 0;
  for (uint32_t b = 0; b < w; ++b) {
    raw |= static_cast<uint32_t>(v.payload[off + b]) << (8 * b);
  }
  return StreamVByteUnZigZag(static_cast<uint64_t>(raw));
}

// Payload offset of value `i`: the block index gives the base, then at most
// kStreamVByteBlock-1 width adds place the value inside its own block.
uint32_t StreamVByteOffset(const StreamVByteRegion& v, uint32_t i) {
  const size_t block = i / kStreamVByteBlock;
  const uint32_t first = static_cast<uint32_t>(block) * kStreamVByteBlock;
  uint32_t off = (static_cast<uint32_t>(v.block_off[block * 2]) << 8) |
                 static_cast<uint32_t>(v.block_off[(block * 2) + 1]);
  for (uint32_t j = first; j < i; ++j) {
    off += StreamVByteWidth(v, j);
  }
  return off;
}

int64_t StreamVByteValueAt(const StreamVByteRegion& v, uint32_t i) {
  const uint32_t w = StreamVByteWidth(v, i);
  const uint32_t off = StreamVByteOffset(v, i);
  if (off + w > v.stream_len) {
    return 0;  // fail closed
  }
  return StreamVByteLoad(v, off, w);
}

// Bounds-checked header parse. Mirrors ValidateWalk's case 50 and the WASM
// stream-vbyte decoder field for field: the header must echo the
// footer's stream_len, nblk must equal ceil(n/16), the control plane is exactly
// ceil(n/4) bytes, every block_off must equal the walked prefix sum at its
// block boundary, and the total must land on stream_len. `end` is the cell's
// successor offset, so a region that only *looks* big enough fails here rather
// than in a decoder.
bool ParseStreamVByteRegion(const char* r, uint32_t n, uint32_t param,
                            const char* end, StreamVByteRegion* out) {
  if (r == nullptr || out == nullptr || end == nullptr || end < r || n == 0 ||
      n > PaxChunk::kRowGroupSize) {
    return false;
  }
  if (end - r < 6) {
    return false;
  }
  const uint32_t stream_len = ReadBE32(r);
  if (stream_len != param) {
    return false;
  }
  // Selector 3 is the widest value, so the payload can never exceed 4n.
  if (stream_len == 0 || stream_len > n * kStreamVByteMaxWidth) {
    return false;
  }
  const uint32_t nblk = (n + kStreamVByteBlock - 1) / kStreamVByteBlock;
  const uint32_t ctrl_len = (n + kStreamVBytePerCtrl - 1) / kStreamVBytePerCtrl;
  const uint64_t need =
      6ULL + (2ULL * nblk) + static_cast<uint64_t>(ctrl_len) + stream_len;
  if (std::cmp_greater(need, end - r)) {
    return false;
  }
  const auto* base = reinterpret_cast<const uint8_t*>(r);
  const uint8_t* block_off = base + 6;
  if (ReadBE16(r + 4) != nblk) {
    return false;
  }
  const uint8_t* ctrl = block_off + (2ULL * nblk);
  const uint8_t* payload = ctrl + ctrl_len;
  // One width walk validates three things at once: every block_off equals the
  // walked prefix at its boundary, the total equals stream_len, and no value
  // can run past the payload (so every per-value offset the readers compute
  // from the index stays inside the cell).
  uint64_t sum = 0;
  for (uint32_t i = 0; i < n; ++i) {
    if (i % kStreamVByteBlock == 0) {
      const size_t b = i / kStreamVByteBlock;
      const uint32_t stored = (static_cast<uint32_t>(block_off[b * 2]) << 8) |
                              static_cast<uint32_t>(block_off[(b * 2) + 1]);
      if (stored != sum) {
        return false;
      }
    }
    sum += ((static_cast<unsigned>(ctrl[i / kStreamVBytePerCtrl]) >>
             (6 - 2 * (i % kStreamVBytePerCtrl))) &
            0x3U) +
           1U;
    if (sum > stream_len) {
      return false;
    }
  }
  if (sum != stream_len) {
    return false;
  }
  out->block_off = block_off;
  out->ctrl = ctrl;
  out->payload = payload;
  out->n = n;
  out->stream_len = stream_len;
  out->nblk = nblk;
  out->ctrl_len = ctrl_len;
  return true;
}

// Whole-cell decode: one forward pass, so the block index is not consulted
// (its whole job is the random probe). Rows the width walk could not place
// (only reachable from a hand-built footer that bypassed ValidateWalk) decode
// as raw 0, the same zero-participation rule the kRle / kRleBp / kRleIdx arms
// use.
void DecodeStreamVByteAll(const StreamVByteRegion& v, int64_t* out) {
  uint32_t off = 0;
  for (uint32_t i = 0; i < v.n; ++i) {
    const uint32_t w = StreamVByteWidth(v, i);
    if (off + w > v.stream_len) {
      std::fill(out + i, out + v.n, 0);
      return;
    }
    out[i] = StreamVByteLoad(v, off, w);
    off += w;
  }
}

// Values are stored in row order with no ordering structure, so a lower bound
// is a plain binary search whose probe cost is the indexed StreamVByteValueAt.
uint32_t StreamVByteLowerBound(const StreamVByteRegion& v, int64_t key) {
  uint32_t lo = 0;
  uint32_t hi = v.n;
  while (lo < hi) {
    const uint32_t mid = lo + ((hi - lo) / 2);
    if (StreamVByteValueAt(v, mid) < key) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

namespace {
bool PaxHasBmi2() noexcept {
#ifdef __BMI2__
#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
  static const bool kHas = __builtin_cpu_supports("bmi2");
  return kHas;
#else
  return true;
#endif
#else
  return false;
#endif
}
}  // namespace

uint64_t EncodeZigZag64(uint64_t value) {
  return (value << 1) ^ (0ULL - (value >> 63));
}

uint64_t DecodeZigZag64(uint64_t value) {
  return (value >> 1) ^ (0ULL - (value & 1ULL));
}

bool ParseRleDeltaRegion(const char* r, uint32_t n, uint32_t param,
                         const char* end, RleDeltaRegion* out) {
  if (r == nullptr || end == nullptr || out == nullptr || end < r || n == 0 ||
      n > PaxChunk::kRowGroupSize || param == 0 || param > n ||
      static_cast<size_t>(end - r) < 14) {
    return false;
  }
  const uint32_t value_width = static_cast<uint8_t>(r[8]);
  const uint32_t length_width = static_cast<uint8_t>(r[9]);
  const uint32_t runs = ReadBE32(r + 10);
  if (value_width == 0 || value_width > 64 || length_width == 0 ||
      length_width > 32 || runs != param || runs > n) {
    return false;
  }
  const uint64_t value_bits = static_cast<uint64_t>(runs - 1) * value_width;
  const uint64_t length_bits = static_cast<uint64_t>(runs) * length_width;
  const uint64_t value_bytes = (value_bits + 7) / 8;
  const uint64_t length_bytes = (length_bits + 7) / 8;
  const uint64_t expected = 14 + value_bytes + length_bytes;
  if (std::cmp_not_equal(end - r, expected)) {
    return false;
  }

  RleDeltaRegion& parsed = *out;
  parsed.n = n;
  parsed.run_count = runs;
  parsed.value_width = value_width;
  parsed.length_width = length_width;
  const char* values = r + 14;
  const char* lengths = values + static_cast<size_t>(value_bytes);
  uint64_t value = ReadBE64(r);
  uint32_t covered = 0;
  for (uint32_t run = 0; run < runs; ++run) {
    const auto length = static_cast<uint32_t>(
        UnpackBitAt(lengths, static_cast<uint64_t>(run) * length_width,
                    static_cast<int>(length_width)));
    if (length == 0 || length > n - covered) {
      return false;
    }
    if (run != 0) {
      const uint64_t delta =
          UnpackBitAt(values, static_cast<uint64_t>(run - 1) * value_width,
                      static_cast<int>(value_width));
      value += DecodeZigZag64(delta);
    }
    parsed.runs[run] = RleDeltaRun{.start = covered,
                                   .length = length,
                                   .value = static_cast<int64_t>(value)};
    covered += length;
  }
  return covered == n;
}

int64_t RleDeltaValueAt(const RleDeltaRegion& region, uint32_t index) {
  if (index >= region.n) {
    return 0;
  }
  uint32_t low = 0;
  uint32_t high = region.run_count;
  while (low < high) {
    const uint32_t middle = low + ((high - low) / 2);
    if (region.runs[middle].start <= index) {
      low = middle + 1;
    } else {
      high = middle;
    }
  }
  if (low == 0) {
    return 0;
  }
  return region.runs[low - 1].value;
}

bool DecodeRleDeltaAll(const char* r, uint32_t n, uint32_t param,
                       const char* end, int64_t* out) {
  RleDeltaRegion parsed;
  if (!ParseRleDeltaRegion(r, n, param, end, &parsed)) {
    return false;
  }
  for (uint32_t run = 0; run < parsed.run_count; ++run) {
    const RleDeltaRun& item = parsed.runs[run];
    std::fill(out + item.start, out + item.start + item.length, item.value);
  }
  return true;
}

uint8_t ReverseByte(uint8_t value) {
  value =
      static_cast<uint8_t>(((value & 0x55U) << 1U) | ((value & 0xAAU) >> 1U));
  value =
      static_cast<uint8_t>(((value & 0x33U) << 2U) | ((value & 0xCCU) >> 2U));
  return static_cast<uint8_t>((value << 4U) | (value >> 4U));
}

// Max Rice quotient the DdRice encoder emits (and every decoder scans).
// Bounds the unary run so hostile streams always terminate; columns needing
// more are better served by another scheme (the candidate is declined).

// Bound for the chunk-global per-column frequency maps feeding mode +
// histogram finalization (exact for low-cardinality columns; rare values
// beyond the cap are not histogrammed).

// Cap for the inverted-index candidate maps: cells reaching this many
// distinct values fall back to the Xor pre-filter instead.

// Exact 64-bit remainder by Barrett reduction. With M = floor((2^64-1)/m),
// q = high64(M * n) lands on floor(n/m) or one below it, so a single
// conditional subtract turns n - q*m into n % m. The Xor8 prefilter reduces
// three rotated hashes of every key modulo its table size, and the compiler
// emitted three hardware `divq` instructions for it -- 64-bit division is
// neither cheap nor pipelined, and it was the single hottest line in the
// chunk-build profile. Two multiplies replace them and produce bit-identical
// positions, so the emitted prefilter table is unchanged.

// Open-addressed int64 -> uint64 map for the encoder hot paths (dict code
// assignment, distinct counting, xor-set membership, key indexing). One flat
// table replaces the per-entry heap node of std::unordered_map; the
// constructor's 2x capacity cap keeps linear probing at load factor <= 1/2,
// so Find/InsertNew never rehash and never probe a full table.

// Adaptive-selector byte budget. The selector minimises
// bytes * decode_cost * hint_mult, so from the running best cost it can derive
// the largest region a candidate could still have and still win. `budget` is
// exactly that ceiling: an encoder that is already provably past it returns
// an empty region ("infeasible") instead of finishing a buffer it cannot win
// with. Because the cut is `size * m >= best_cost` -- the same strict
// inequality the selector's `<` applies -- the surviving candidate, and hence
// the emitted chunk, is bit-identical to encoding every candidate in full.

// Number of maximal equal-value runs in a value array. Used to price the RLE
// family (12 B/run) before building the run table, so a run-saturated column
// is rejected without materialising it.
size_t CountRuns(const std::vector<int64_t>& vals) {
  if (vals.empty()) {
    return 0;
  }
  size_t runs = 1;
  for (size_t i = 1; i < vals.size(); ++i) {
    runs += static_cast<size_t>(vals[i] != vals[i - 1]);
  }
  return runs;
}

// Select the position of the (idx+1)-th set bit in a bitmap of `len` bits.

// Full 64-bit reversal (byte swaps alone do not reverse bit order).
uint64_t BitRev64(uint64_t x) {
  x = ((x & 0x5555555555555555ULL) << 1) | ((x >> 1) & 0x5555555555555555ULL);
  x = ((x & 0x3333333333333333ULL) << 2) | ((x >> 2) & 0x3333333333333333ULL);
  x = ((x & 0x0f0f0f0f0f0f0f0fULL) << 4) | ((x >> 4) & 0x0f0f0f0f0f0f0f0fULL);
  return __builtin_bswap64(x);
}

// Position (MSB-first, 0..63) of the (k+1)-th set bit of a BE-loaded word;
// requires k < popcount(word). On the fully bit-reversed word, stream
// position q sits at bit q, so one pdep+tzcnt names it; the portable
// fallback clears the k highest set bits one at a time (same answer).
uint64_t SelectFromWord(uint64_t word, uint64_t k) {
#ifdef __BMI2__
  if (PaxHasBmi2()) {
    return static_cast<uint64_t>(
        __builtin_ctzll(_pdep_u64(1ULL << k, BitRev64(word))));
  }
#endif
  uint64_t x = word;
  while (k > 0) {
    const int hi = 63 - __builtin_clzll(x);
    x &= (static_cast<uint64_t>(1) << hi) - 1;
    --k;
  }
  return static_cast<uint64_t>(__builtin_clzll(x));
}

// Directory-guided variant (see definition): same answer, jumps to the
// every-8th-set-bit sample instead of scanning from word 0.

// Equi-width histogram bin index. Safe across the full i64 range: uses u64
// for the span (avoids signed overflow UB when mn/mx straddle INT64_MIN/MAX)
// and __uint128 for the bin multiply (avoids wrapping when diff*B > 2^64).
uint64_t HistogramBin(int64_t v, int64_t mn, int64_t mx, uint64_t B) {
  const auto mn_u = static_cast<uint64_t>(mn);
  const auto mx_u = static_cast<uint64_t>(mx);
  const auto v_u = static_cast<uint64_t>(v);
  const uint64_t span = mx_u - mn_u;
  if (span == 0) {
    return 0;
  }
  // Denominator widened to 128-bit: a column spanning the full i64 domain
  // ([INT64_MIN, INT64_MAX]) yields span == UINT64_MAX, so span + 1 would
  // wrap to 0 and divide by zero.
  const platform::UInt128 num = static_cast<platform::UInt128>(v_u - mn_u) * B;
  auto idx =
      static_cast<uint64_t>(num / (static_cast<platform::UInt128>(span) + 1));
  if (idx >= B) {
    idx = B - 1;
  }
  return idx;
}

// Count 1-bits in MSB-first bitmap `b` over positions [0, p) (exclusive).
uint32_t PopcountBits(const char* b, uint32_t p) {
  const uint32_t full = p >> 3;
  uint32_t cnt = 0;
  uint32_t i = 0;
  for (; i + 8 <= full; i += 8) {
    uint64_t w = 0;
    std::memcpy(&w, b + i, 8);
    cnt += static_cast<uint32_t>(__builtin_popcountll(w));
  }
  for (; i < full; ++i) {
    cnt += static_cast<uint32_t>(__builtin_popcount(
        static_cast<unsigned int>(static_cast<uint8_t>(b[i]))));
  }
  const uint32_t rem = p & 7;
  // Only touch the partial byte when bits actually remain: when p is a
  // whole number of bytes AND equals the bitmap length, `b[full]` is one
  // byte past the bitmap (unconditional read = latent OOB).
  if (rem != 0) {
    const auto last = static_cast<uint8_t>(b[full]);
    cnt += static_cast<uint32_t>(
        __builtin_popcount(static_cast<unsigned int>(last >> (8U - rem))));
  }
  return cnt;
}

// Count nibbles equal to 0xF in a little-endian-loaded word of kTopk's
// nibble stream: AND the four bit rows of every 4-bit lane, keep the lanes'
// lowest bits, popcount. Nibbles are self-contained 4-bit groups, so shifts
// of < 4 never leak across a lane and the same formula works on a promoted
// single byte (used for the partial-word tails).
uint32_t TopKSentinelCount(uint64_t w) {
  const uint64_t lanes =
      w & (w >> 1) & (w >> 2) & (w >> 3) & 0x1111111111111111ULL;
  return static_cast<uint32_t>(__builtin_popcountll(lanes));
}

double Chimp128Double(uint64_t bits) {
  double value = NAN;
  std::memcpy(&value, &bits, sizeof(value));
  return value;
}

uint64_t Chimp128Bits(double value) {
  uint64_t bits = 0;
  std::memcpy(&bits, &value, sizeof(bits));
  return bits;
}

uint64_t Chimp128CanonicalBits(double value) {
  if (std::isnan(value)) {
    return UINT64_C(0x7ff8000000000000);
  }
  return Chimp128Bits(value);
}

bool ParseChimp128Region(const char* region, uint32_t n, uint32_t param,
                         const char* end, Chimp128Region* out) {
  if (region == nullptr || end == nullptr || end < region || out == nullptr ||
      n == 0 || n > PaxChunk::kRowGroupSize ||
      static_cast<size_t>(end - region) < 4) {
    return false;
  }
  const uint32_t blocks = (n + kChimp128BlockRows - 1) / kChimp128BlockRows;
  if (static_cast<uint8_t>(region[0]) != 1 || region[1] != 0 ||
      ReadBE16(region + 2) != blocks || param != blocks ||
      blocks > kChimp128MaxBlocks) {
    return false;
  }
  const char* cursor = region + 4;
  Chimp128Region parsed;
  parsed.n = n;
  parsed.block_count = blocks;
  for (uint32_t block_index = 0; block_index < blocks; ++block_index) {
    if (std::cmp_less(end - cursor, kChimp128BlockMetadataBytes)) {
      return false;
    }
    Chimp128Block& block = parsed.blocks[block_index];
    const uint32_t expected_rows =
        std::min(kChimp128BlockRows, n - (block_index * kChimp128BlockRows));
    const auto flags = static_cast<uint8_t>(cursor[1]);
    block.rows = static_cast<uint8_t>(cursor[0]);
    block.code_bits = ReadBE32(cursor + 2);
    block.first = ReadBE64(cursor + 6);
    block.minimum = ReadBE64(cursor + 14);
    block.maximum = ReadBE64(cursor + 22);
    block.sum = ReadBE64(cursor + 30);
    block.numeric_metadata = (flags & 1U) != 0;
    if (block.rows != expected_rows || (flags & ~1U) != 0 ||
        (block.code_bits < expected_rows - 1) ||
        block.code_bits > static_cast<uint64_t>(expected_rows - 1) * 78) {
      return false;
    }
    const size_t stream_bytes = (static_cast<size_t>(block.code_bits) + 7) / 8;
    if (stream_bytes >
        static_cast<size_t>(end - cursor) - kChimp128BlockMetadataBytes) {
      return false;
    }
    block.stream = cursor + kChimp128BlockMetadataBytes;
    cursor = block.stream + stream_bytes;
  }
  if (cursor != end) {
    return false;
  }
  parsed.encoded_size = static_cast<size_t>(cursor - region);
  *out = parsed;
  return true;
}

bool DecodeChimp128Block(const Chimp128Block& block, uint64_t* output) {
  if (output == nullptr || block.stream == nullptr || block.rows == 0 ||
      block.rows > kChimp128BlockRows ||
      block.code_bits > static_cast<uint64_t>(block.rows - 1) * 78) {
    return false;
  }
  const size_t stream_bytes = (static_cast<size_t>(block.code_bits) + 7) / 8;
  std::array<uint64_t, kChimp128BlockRows> history{};
  CachedBitReader reader(block.stream, block.code_bits);
  uint64_t previous = block.first;
  history[0] = previous;
  output[0] = previous;
  uint32_t head = 1;
  int previous_lz = 0;
  int previous_tz = 64;
  bool window_valid = false;
  for (uint32_t local = 1; local < block.rows; ++local) {
    if (reader.pos >= block.code_bits) {
      return false;
    }
    uint64_t current = previous;
    if (reader.get1() != 0) {
      if (reader.pos >= block.code_bits) {
        return false;
      }
      if (reader.get1() == 0) {
        if (!window_valid) {
          return false;
        }
        const int width = 64 - previous_lz - previous_tz;
        if (width <= 0 || width > 64 ||
            static_cast<uint64_t>(width) > block.code_bits - reader.pos) {
          return false;
        }
        const uint64_t center = reader.get(width);
        current ^= width == 64 ? center : center << previous_tz;
      } else {
        if (reader.pos >= block.code_bits) {
          return false;
        }
        bool history_reference = reader.get1() != 0;
        uint64_t reference = previous;
        if (history_reference) {
          if (7 > block.code_bits - reader.pos) {
            return false;
          }
          const auto age = static_cast<uint32_t>(reader.get(7));
          if (age >= local) {
            return false;
          }
          reference = history[(head - 1 - age) & 127U];
        }
        if (11 > block.code_bits - reader.pos) {
          return false;
        }
        const int lz = static_cast<int>(reader.get(5));
        const int tz = static_cast<int>(reader.get(6));
        if (lz > 31 || tz > 63 || lz + tz >= 64) {
          return false;
        }
        const int width = 64 - lz - tz;
        if (static_cast<uint64_t>(width) > block.code_bits - reader.pos) {
          return false;
        }
        const uint64_t center = reader.get(width);
        current = reference ^ (width == 64 ? center : center << tz);
        if (!history_reference) {
          previous_lz = lz;
          previous_tz = tz;
          window_valid = true;
        }
      }
    }
    history[head & 127U] = current;
    ++head;
    output[local] = current;
    previous = current;
  }
  if (reader.pos != block.code_bits) {
    return false;
  }
  if (block.code_bits % 8 != 0) {
    const uint32_t padding = 8 - (block.code_bits % 8);
    const auto mask = static_cast<uint8_t>((1U << padding) - 1U);
    if ((static_cast<uint8_t>(block.stream[stream_bytes - 1]) & mask) != 0) {
      return false;
    }
  }
  return true;
}

bool Chimp128MetadataMatches(const Chimp128Region& region) {
  std::array<uint64_t, kChimp128BlockRows> decoded{};
  for (uint32_t block_index = 0; block_index < region.block_count;
       ++block_index) {
    const Chimp128Block& block = region.blocks[block_index];
    if (!DecodeChimp128Block(block, decoded.data())) {
      return false;
    }
    double sum = Chimp128Double(block.first);
    bool has_numeric = false;
    bool numeric_metadata = true;
    uint64_t minimum = 0;
    uint64_t maximum = 0;
    for (uint32_t row = 0; row < block.rows; ++row) {
      const double value = Chimp128Double(decoded[row]);
      sum += row == 0 ? 0.0 : value;
      if (std::isnan(value)) {
        numeric_metadata = false;
        continue;
      }
      if (!has_numeric) {
        minimum = decoded[row];
        maximum = decoded[row];
        has_numeric = true;
      } else {
        if (value < Chimp128Double(minimum)) {
          minimum = decoded[row];
        }
        if (value > Chimp128Double(maximum)) {
          maximum = decoded[row];
        }
      }
    }
    if (Chimp128CanonicalBits(sum) != block.sum ||
        numeric_metadata != block.numeric_metadata ||
        (numeric_metadata && (!has_numeric || minimum != block.minimum ||
                              maximum != block.maximum))) {
      return false;
    }
  }
  return true;
}

uint64_t AlpRdTansBits(double value) {
  uint64_t bits = 0;
  std::memcpy(&bits, &value, sizeof(bits));
  return bits;
}

double AlpRdTansDouble(uint64_t bits) {
  double value = NAN;
  std::memcpy(&value, &bits, sizeof(value));
  return value;
}

uint64_t AlpRdTansCanonicalBits(double value) {
  if (std::isnan(value)) {
    return UINT64_C(0x7ff8000000000000);
  }
  return AlpRdTansBits(value);
}

bool AlpRdTansComputeMetadata(const uint64_t* values, uint32_t rows,
                              uint64_t* first, uint64_t* minimum,
                              uint64_t* maximum, uint64_t* sum, bool* numeric) {
  if (values == nullptr || first == nullptr || minimum == nullptr ||
      maximum == nullptr || sum == nullptr || numeric == nullptr || rows == 0) {
    return false;
  }
  *first = values[0];
  double total = 0.0;
  bool has_numeric = false;
  bool all_numeric = true;
  uint64_t lo = 0;
  uint64_t hi = 0;
  for (uint32_t row = 0; row < rows; ++row) {
    const double value = AlpRdTansDouble(values[row]);
    total += value;
    if (std::isnan(value)) {
      all_numeric = false;
      continue;
    }
    if (!has_numeric) {
      lo = values[row];
      hi = values[row];
      has_numeric = true;
    } else {
      if (value < AlpRdTansDouble(lo)) {
        lo = values[row];
      }
      if (value > AlpRdTansDouble(hi)) {
        hi = values[row];
      }
    }
  }
  *sum = AlpRdTansCanonicalBits(total);
  if (!all_numeric || !has_numeric) {
    *minimum = 0;
    *maximum = 0;
  } else {
    *minimum = lo;
    *maximum = hi;
  }
  *numeric = all_numeric && has_numeric;
  return true;
}

std::vector<char> AlpRdTansPackBits(const std::vector<uint8_t>& bits) {
  std::vector<char> out((bits.size() + 7) / 8, '\0');
  for (size_t i = 0; i < bits.size(); ++i) {
    if (bits[i] != 0) {
      out[i >> 3] = static_cast<char>(static_cast<uint8_t>(out[i >> 3]) |
                                      (0x80U >> (i & 7U)));
    }
  }
  return out;
}

bool AlpRdTansBuildModel(const std::vector<std::vector<uint8_t>>& payloads,
                         AlpRdTansModel* model) {
  if (model == nullptr || payloads.empty()) {
    return false;
  }
  std::array<uint64_t, 256> counts{};
  uint64_t total = 0;
  for (const auto& payload : payloads) {
    for (uint8_t byte : payload) {
      ++counts[byte];
      ++total;
    }
  }
  if (total == 0) {
    return false;
  }
  std::array<uint8_t, 256> used{};
  uint32_t used_count = 0;
  for (uint32_t sym = 0; sym < 256; ++sym) {
    if (counts[sym] != 0) {
      used[sym] = 1;
      ++used_count;
    }
  }
  if (used_count < 2 || used_count > kAlpRdTansM) {
    return false;
  }
  std::array<uint16_t, 256> frequencies{};
  uint32_t assigned = 0;
  for (uint32_t sym = 0; sym < 256; ++sym) {
    if (used[sym] == 0) {
      continue;
    }
    uint64_t value = counts[sym] * kAlpRdTansM / total;
    if (value == 0) {
      value = 1;
    }
    value = std::min<uint64_t>(value, kAlpRdTansM);
    frequencies[sym] = static_cast<uint16_t>(value);
    assigned += static_cast<uint32_t>(value);
  }
  while (assigned < kAlpRdTansM) {
    uint32_t best = 256;
    for (uint32_t sym = 0; sym < 256; ++sym) {
      if (used[sym] == 0) {
        continue;
      }
      if (best == 256 || counts[sym] > counts[best] ||
          (counts[sym] == counts[best] && sym < best)) {
        best = sym;
      }
    }
    if (best == 256 || frequencies[best] == kAlpRdTansM) {
      return false;
    }
    ++frequencies[best];
    ++assigned;
  }
  while (assigned > kAlpRdTansM) {
    uint32_t best = 256;
    for (uint32_t sym = 0; sym < 256; ++sym) {
      if (used[sym] == 0 || frequencies[sym] <= 1) {
        continue;
      }
      if (best == 256 || frequencies[sym] > frequencies[best] ||
          (frequencies[sym] == frequencies[best] && sym < best)) {
        best = sym;
      }
    }
    if (best == 256) {
      return false;
    }
    --frequencies[best];
    --assigned;
  }
  if (assigned != kAlpRdTansM) {
    return false;
  }
  model->symbols.fill(0);
  model->frequencies.fill(0);
  model->cumulative.fill(0);
  uint16_t cumulative = 0;
  uint16_t model_count = 0;
  for (uint32_t sym = 0; sym < 256; ++sym) {
    if (frequencies[sym] == 0) {
      continue;
    }
    model->symbols[model_count] = static_cast<uint8_t>(sym);
    model->frequencies[model_count] = frequencies[sym];
    model->cumulative[model_count] = cumulative;
    cumulative = static_cast<uint16_t>(cumulative + frequencies[sym]);
    ++model_count;
  }
  model->count = model_count;
  return model_count != 0 && cumulative == kAlpRdTansM;
}

bool AlpRdTansEncode(const std::vector<uint8_t>& payload,
                     const AlpRdTansModel& model, std::vector<char>* stream,
                     uint32_t* stream_bits) {
  if (stream == nullptr || stream_bits == nullptr || payload.empty()) {
    return false;
  }
  std::array<uint32_t, 256> frequency{};
  std::array<uint32_t, 256> cumulative{};
  for (uint32_t i = 0; i < model.count; ++i) {
    const uint32_t sym = model.symbols[i];
    if (sym >= 256 || model.frequencies[i] == 0) {
      return false;
    }
    frequency[sym] = model.frequencies[i];
    cumulative[sym] = model.cumulative[i];
  }
  uint32_t current = 256;
  std::vector<uint8_t> spill;
  for (size_t i = payload.size(); i-- > 0;) {
    const uint32_t sym = payload[i];
    const uint32_t f = frequency[sym];
    if (f == 0) {
      return false;
    }
    while (current >= 2 * f) {
      spill.push_back(static_cast<uint8_t>(current & 1U));
      current >>= 1;
    }
    if (current < f || current >= 2 * f) {
      return false;
    }
    current = 256 + cumulative[sym] + (current - f);
    if (current < 256 || current >= 512) {
      return false;
    }
  }
  if (current < 256 || current >= 512) {
    return false;
  }
  std::vector<uint8_t> bits;
  bits.reserve(kAlpRdTansStateBits + spill.size());
  for (int bit = static_cast<int>(kAlpRdTansStateBits) - 1; bit >= 0; --bit) {
    bits.push_back(static_cast<uint8_t>((current >> bit) & 1U));
  }
  bits.insert(bits.end(), spill.begin(), spill.end());
  if (bits.size() > UINT32_MAX) {
    return false;
  }
  *stream_bits = static_cast<uint32_t>(bits.size());
  *stream = AlpRdTansPackBits(bits);
  return true;
}

bool AlpRdTansDecode(const char* stream, size_t stream_len,
                     uint32_t stream_bits, const AlpRdTansModel& model,
                     size_t max_output, std::vector<uint8_t>* output) {
  if (stream == nullptr || output == nullptr || model.count == 0 ||
      model.count > 256 || stream_bits < kAlpRdTansStateBits ||
      stream_len != (static_cast<size_t>(stream_bits) + 7) / 8) {
    return false;
  }
  const unsigned padding = stream_bits & 7U;
  if (padding != 0) {
    const auto mask = static_cast<uint8_t>((1U << (8U - padding)) - 1U);
    if ((static_cast<uint8_t>(stream[stream_len - 1]) & mask) != 0) {
      return false;
    }
  }
  std::array<uint8_t, 256> state_symbol{};
  std::array<uint32_t, 256> state_previous{};
  std::array<uint8_t, 256> state_valid{};
  uint16_t cumulative = 0;
  for (uint32_t i = 0; i < model.count; ++i) {
    const uint32_t sym = model.symbols[i];
    const uint32_t f = model.frequencies[i];
    if (sym >= 256 || f == 0 || cumulative + f > kAlpRdTansM ||
        (i != 0 && sym <= model.symbols[i - 1])) {
      return false;
    }
    for (uint32_t r = 0; r < f; ++r) {
      const uint32_t slot = cumulative + r;
      state_symbol[slot] = static_cast<uint8_t>(sym);
      state_previous[slot] = f + r;
      state_valid[slot] = 1;
    }
    cumulative = static_cast<uint16_t>(cumulative + f);
  }
  if (cumulative != kAlpRdTansM) {
    return false;
  }
  uint32_t state = 0;
  for (uint32_t bit = 0; bit < kAlpRdTansStateBits; ++bit) {
    const uint32_t position = bit;
    const uint32_t value = (static_cast<uint8_t>(stream[position >> 3]) >>
                            (7U - (position & 7U))) &
                           1U;
    state = (state << 1) | value;
  }
  if (state < 256 || state >= 512) {
    return false;
  }
  int64_t next_bit = static_cast<int64_t>(stream_bits) - 1;
  output->clear();
  while (output->size() <= max_output) {
    const uint32_t slot = state - 256;
    if (state_valid[slot] == 0U) {
      return false;
    }
    output->push_back(state_symbol[slot]);
    uint32_t previous = state_previous[slot];
    while (previous < 256) {
      if (std::cmp_less(next_bit, kAlpRdTansStateBits)) {
        return false;
      }
      const auto bit = static_cast<uint32_t>(next_bit);
      const uint32_t value =
          (static_cast<uint8_t>(stream[bit >> 3]) >> (7U - (bit & 7U))) & 1U;
      previous = (previous << 1) | value;
      --next_bit;
    }
    if (previous < 256 || previous >= 512) {
      return false;
    }
    state = previous;
    if (state == 256 &&
        next_bit == static_cast<int64_t>(kAlpRdTansStateBits) - 1) {
      return true;
    }
  }
  return false;
}

bool AlpRdTansDecodePfor(const char* leaf, size_t leaf_len, uint32_t raw_len,
                         uint32_t width, std::vector<int64_t>* values) {
  if (leaf == nullptr || values == nullptr || width == 0 || width > 64 ||
      raw_len == 0 || leaf_len < 11 || static_cast<uint8_t>(leaf[8]) != width) {
    return false;
  }
  const uint32_t exceptions = ReadBE16(leaf + 9);
  if (exceptions > raw_len) {
    return false;
  }
  const uint64_t packed_bytes =
      (static_cast<uint64_t>(raw_len) * width + 7U) / 8U;
  const uint64_t expected =
      11U + packed_bytes + (static_cast<uint64_t>(exceptions) * 10U);
  if (expected != leaf_len) {
    return false;
  }
  const uint64_t base = ReadBE64(leaf);
  values->assign(raw_len, 0);
  for (uint32_t i = 0; i < raw_len; ++i) {
    const uint64_t offset = UnpackBitAt(
        leaf + 11, static_cast<uint64_t>(i) * width, static_cast<int>(width));
    (*values)[i] = static_cast<int64_t>(base + offset);
  }
  const char* exception = leaf + 11 + static_cast<size_t>(packed_bytes);
  uint32_t previous = 0;
  for (uint32_t i = 0; i < exceptions; ++i) {
    const uint32_t position = ReadBE16(exception);
    if (position >= raw_len || (i != 0 && position <= previous)) {
      return false;
    }
    (*values)[position] = static_cast<int64_t>(ReadBE64(exception + 2));
    previous = position;
    exception += 10;
  }
  return true;
}

bool AlpRdTansDecodeBp128(const char* leaf, size_t leaf_len, uint32_t raw_len,
                          uint32_t leaf_param, std::vector<int64_t>* values) {
  if (leaf == nullptr || values == nullptr || raw_len == 0 ||
      raw_len > PaxChunk::kRowGroupSize || leaf_len == 0) {
    return false;
  }
  const uint32_t blocks =
      (raw_len + kAlpRdTansBlockRows - 1) / kAlpRdTansBlockRows;
  if (blocks != leaf_param || blocks > kAlpRdTansMaxBlocks) {
    return false;
  }
  Bp128Region parsed;
  if (!ParseBp128Region(leaf, raw_len, blocks, leaf + leaf_len, &parsed) ||
      parsed.encoded_size != leaf_len || !Bp128MetadataMatches(parsed)) {
    return false;
  }
  values->assign(raw_len, 0);
  DecodeBp128All(parsed, values->data());
  return true;
}

bool AlpRdTansDecodeBlock(const AlpRdTansRegion& region, uint32_t block,
                          std::span<uint64_t> out, uint32_t* rows_out) {
  if (block >= region.block_count) {
    return false;
  }
  const AlpRdTansBlock& descriptor = region.blocks[block];
  const uint32_t rows = descriptor.rows;
  if (rows == 0 || rows > out.size() || descriptor.raw_len < 2U * rows ||
      descriptor.raw_len > 4U * rows ||
      ((descriptor.raw_len - 2U * rows) & 1U) != 0) {
    return false;
  }
  const uint32_t exception_count = (descriptor.raw_len - 2U * rows) / 2U;
  size_t max_leaf = 0;
  if (descriptor.leaf_id == static_cast<uint8_t>(Scheme::kPfor)) {
    if (descriptor.leaf_param == 0 || descriptor.leaf_param > 64) {
      return false;
    }
    max_leaf = 11U +
               ((static_cast<size_t>(descriptor.raw_len) * 64U + 7U) / 8U) +
               (static_cast<size_t>(descriptor.raw_len) * 10U);
  } else if (descriptor.leaf_id == static_cast<uint8_t>(Scheme::kBp128)) {
    const uint32_t blocks =
        (descriptor.raw_len + kAlpRdTansBlockRows - 1) / kAlpRdTansBlockRows;
    if (descriptor.leaf_param != blocks) {
      return false;
    }
    max_leaf = (static_cast<size_t>(blocks) * kBp128MetadataBytes) +
               ((static_cast<size_t>(descriptor.raw_len) * 64U + 7U) / 8U);
  } else {
    return false;
  }
  std::vector<uint8_t> leaf;
  leaf.reserve(max_leaf);
  if (!AlpRdTansDecode(descriptor.stream, descriptor.stream_len,
                       descriptor.stream_bits, region.model, max_leaf, &leaf)) {
    return false;
  }
  std::vector<int64_t> integer_values;
  if (descriptor.leaf_id == static_cast<uint8_t>(Scheme::kPfor)) {
    if (!AlpRdTansDecodePfor(reinterpret_cast<const char*>(leaf.data()),
                             leaf.size(), descriptor.raw_len,
                             descriptor.leaf_param, &integer_values)) {
      return false;
    }
  } else if (!AlpRdTansDecodeBp128(reinterpret_cast<const char*>(leaf.data()),
                                   leaf.size(), descriptor.raw_len,
                                   descriptor.leaf_param, &integer_values)) {
    return false;
  }
  if (integer_values.size() != descriptor.raw_len) {
    return false;
  }
  const uint32_t tail_base = rows;
  const uint32_t exception_pos_base = 2U * rows;
  const uint32_t exception_value_base = exception_pos_base + exception_count;
  const uint64_t mask = region.right_width == 64
                            ? ~UINT64_C(0)
                            : ((UINT64_C(1) << region.right_width) - 1U);
  std::array<uint8_t, kAlpRdTansBlockRows> is_exception{};
  uint32_t previous = 0;
  for (uint32_t i = 0; i < exception_count; ++i) {
    const int64_t position = integer_values[exception_pos_base + i];
    if (position < 0 || std::cmp_greater_equal(position, rows) ||
        (i != 0 && std::cmp_less_equal(position, previous))) {
      return false;
    }
    is_exception[static_cast<uint32_t>(position)] = 1;
    if (integer_values[static_cast<uint32_t>(position)] != 0) {
      return false;
    }
    previous = static_cast<uint32_t>(position);
  }
  uint32_t exception_index = 0;
  for (uint32_t row = 0; row < rows; ++row) {
    if (is_exception[row] != 0) {
      out[row] = static_cast<uint64_t>(
          integer_values[exception_value_base + exception_index]);
      ++exception_index;
      continue;
    }
    const int64_t code = integer_values[row];
    const int64_t tail = integer_values[tail_base + row];
    if (code < 0 || std::cmp_greater_equal(code, region.dict_count) ||
        tail < 0 || std::cmp_greater(tail, mask)) {
      return false;
    }
    const uint64_t front = region.fronts[static_cast<uint32_t>(code)];
    const uint64_t shifted =
        region.right_width >= 64 ? 0 : (front << region.right_width);
    out[row] = shifted | static_cast<uint64_t>(tail);
  }
  if (exception_index != exception_count) {
    return false;
  }
  if (rows_out != nullptr) {
    *rows_out = rows;
  }
  return true;
}

bool AlpRdTansDecodeBlock(const AlpRdTansRegion& region, uint32_t block,
                          std::vector<uint64_t>* values) {
  if (values == nullptr || block >= region.block_count) {
    return false;
  }
  values->assign(region.blocks[block].rows, 0);
  return AlpRdTansDecodeBlock(region, block, std::span<uint64_t>(*values));
}

bool ParseAlpRdTansRegion(const char* region, uint32_t n, uint32_t param,
                          const char* end, AlpRdTansRegion* out) {
  if (region == nullptr || end == nullptr || end < region || out == nullptr ||
      n == 0 || n > PaxChunk::kRowGroupSize || param == 0 ||
      std::cmp_less(end - region, kAlpRdTansHeaderBytes)) {
    return false;
  }
  const uint32_t blocks = (n + kAlpRdTansBlockRows - 1) / kAlpRdTansBlockRows;
  if (static_cast<uint8_t>(region[0]) != 1 ||
      static_cast<uint8_t>(region[1]) != 0 || ReadBE16(region + 2) != blocks ||
      blocks > kAlpRdTansMaxBlocks || param != blocks ||
      static_cast<uint8_t>(region[6]) != 8 ||
      static_cast<uint8_t>(region[7]) != 0 || ReadBE16(region + 10) != 0) {
    return false;
  }
  const uint32_t right_width = static_cast<uint8_t>(region[4]);
  const uint32_t dict_count = static_cast<uint8_t>(region[5]);
  const uint32_t model_count = ReadBE16(region + 8);
  if (right_width < 44 || right_width > 56 || dict_count == 0 ||
      dict_count > 8 || model_count < 2 || model_count > 256) {
    return false;
  }
  const uint64_t fixed =
      kAlpRdTansHeaderBytes + (static_cast<uint64_t>(dict_count) * 2U) +
      (static_cast<uint64_t>(model_count) * 3U) +
      (static_cast<uint64_t>(blocks) * kAlpRdTansDescriptorBytes);
  if (std::cmp_greater(fixed, end - region)) {
    return false;
  }
  const char* cursor = region + kAlpRdTansHeaderBytes;
  std::array<uint16_t, 8> fronts{};
  uint16_t previous_front = 0;
  for (uint32_t i = 0; i < dict_count; ++i) {
    fronts[i] = ReadBE16(cursor);
    if (i != 0 && fronts[i] <= previous_front) {
      return false;
    }
    previous_front = fronts[i];
    cursor += 2;
  }
  AlpRdTansModel model;
  uint16_t cumulative = 0;
  uint8_t previous_symbol = 0;
  for (uint32_t i = 0; i < model_count; ++i) {
    const auto sym = static_cast<uint8_t>(*cursor++);
    const uint16_t frequency = ReadBE16(cursor);
    cursor += 2;
    if (frequency == 0 || (i != 0 && sym <= previous_symbol) ||
        std::cmp_greater(cumulative + frequency, kAlpRdTansM)) {
      return false;
    }
    model.symbols[i] = sym;
    model.frequencies[i] = frequency;
    model.cumulative[i] = cumulative;
    cumulative = static_cast<uint16_t>(cumulative + frequency);
    previous_symbol = sym;
  }
  if (cumulative != kAlpRdTansM) {
    return false;
  }
  model.count = static_cast<uint16_t>(model_count);
  const char* streams =
      cursor + (static_cast<size_t>(blocks) * kAlpRdTansDescriptorBytes);
  uint64_t stream_cursor = 0;
  for (uint32_t block = 0; block < blocks; ++block) {
    AlpRdTansBlock& item = out->blocks[block];
    const char* descriptor =
        cursor + (static_cast<size_t>(block) * kAlpRdTansDescriptorBytes);
    if (std::cmp_less(end - descriptor, kAlpRdTansDescriptorBytes)) {
      return false;
    }
    const uint32_t expected_rows =
        std::min(kAlpRdTansBlockRows, n - (block * kAlpRdTansBlockRows));
    const auto rows = static_cast<uint8_t>(descriptor[0]);
    const auto flags = static_cast<uint8_t>(descriptor[1]);
    const auto leaf_id = static_cast<uint8_t>(descriptor[4]);
    const uint32_t leaf_param = ReadBE32(descriptor + 8);
    const uint32_t raw_len = ReadBE32(descriptor + 12);
    const uint32_t stream_offset = ReadBE32(descriptor + 48);
    const uint32_t stream_len = ReadBE32(descriptor + 52);
    const uint32_t stream_bits = ReadBE32(descriptor + 56);
    if (rows != expected_rows || flags == 0 || (flags & ~3U) != 0 ||
        (flags & 2U) == 0 || ReadBE16(descriptor + 2) != 0 ||
        descriptor[5] != 0 || descriptor[6] != 0 || descriptor[7] != 0 ||
        ReadBE32(descriptor + 60) != 0 ||
        (leaf_id != static_cast<uint8_t>(Scheme::kPfor) &&
         leaf_id != static_cast<uint8_t>(Scheme::kBp128)) ||
        raw_len < 2U * rows || raw_len > 4U * rows ||
        ((raw_len - 2U * rows) & 1U) != 0 || stream_offset != stream_cursor ||
        stream_bits < kAlpRdTansStateBits ||
        stream_len != (static_cast<uint64_t>(stream_bits) + 7U) / 8U) {
      return false;
    }
    if (leaf_id == static_cast<uint8_t>(Scheme::kPfor) &&
        (leaf_param == 0 || leaf_param > 64)) {
      return false;
    }
    if (leaf_id == static_cast<uint8_t>(Scheme::kBp128) &&
        leaf_param !=
            (raw_len + kAlpRdTansBlockRows - 1) / kAlpRdTansBlockRows) {
      return false;
    }
    const uint64_t next_stream = stream_cursor + stream_len;
    if (next_stream < stream_cursor ||
        std::cmp_greater(next_stream, end - streams)) {
      return false;
    }
    item.descriptor = descriptor;
    item.stream = streams + stream_cursor;
    item.rows = rows;
    item.flags = flags;
    item.leaf_id = leaf_id;
    item.leaf_param = leaf_param;
    item.raw_len = raw_len;
    item.stream_len = stream_len;
    item.stream_bits = stream_bits;
    item.first = ReadBE64(descriptor + 16);
    item.minimum = ReadBE64(descriptor + 24);
    item.maximum = ReadBE64(descriptor + 32);
    item.sum = ReadBE64(descriptor + 40);
    stream_cursor = next_stream;
  }
  if (streams + stream_cursor != end) {
    return false;
  }
  out->n = n;
  out->block_count = blocks;
  out->right_width = right_width;
  out->dict_count = dict_count;
  out->fronts = fronts;
  out->streams = streams;
  out->model = model;
  out->encoded_size = static_cast<size_t>(end - region);
  return true;
}

bool AlpRdTansMetadataMatches(const AlpRdTansRegion& region) {
  for (uint32_t block = 0; block < region.block_count; ++block) {
    std::vector<uint64_t> values;
    if (!AlpRdTansDecodeBlock(region, block, &values)) {
      return false;
    }
    uint64_t first = 0;
    uint64_t minimum = 0;
    uint64_t maximum = 0;
    uint64_t sum = 0;
    bool numeric = false;
    if (!AlpRdTansComputeMetadata(values.data(),
                                  static_cast<uint32_t>(values.size()), &first,
                                  &minimum, &maximum, &sum, &numeric)) {
      return false;
    }
    const AlpRdTansBlock& descriptor = region.blocks[block];
    const bool metadata_numeric = (descriptor.flags & 1U) != 0;
    if (first != descriptor.first || sum != descriptor.sum ||
        metadata_numeric != numeric ||
        (numeric &&
         (minimum != descriptor.minimum || maximum != descriptor.maximum)) ||
        (!numeric && (descriptor.minimum != 0 || descriptor.maximum != 0))) {
      return false;
    }
  }
  return true;
}

double PatasDouble(uint64_t bits) {
  double value = NAN;
  std::memcpy(&value, &bits, sizeof(value));
  return value;
}

uint64_t PatasCanonicalBits(double value) {
  if (std::isnan(value)) {
    return UINT64_C(0x7ff8000000000000);
  }
  uint64_t bits = 0;
  std::memcpy(&bits, &value, sizeof(bits));
  return bits;
}

uint32_t PatasTrailingZeros(uint64_t value) {
  return static_cast<uint32_t>(__builtin_ctzll(value));
}

uint32_t PatasPayloadBytes(uint64_t value) {
  if (value == 0) {
    return 0;
  }
  const uint32_t span = 64U - static_cast<uint32_t>(__builtin_clzll(value)) -
                        PatasTrailingZeros(value);
  return (span + 7U) / 8U;
}

bool PatasComputeMetadata(const uint64_t* values, uint32_t rows,
                          uint64_t* first, uint64_t* minimum, uint64_t* maximum,
                          uint64_t* sum, bool* numeric) {
  if (values == nullptr || first == nullptr || minimum == nullptr ||
      maximum == nullptr || sum == nullptr || numeric == nullptr || rows == 0) {
    return false;
  }
  *first = values[0];
  double total = 0.0;
  bool has_numeric = false;
  bool all_numeric = true;
  uint64_t lo = 0;
  uint64_t hi = 0;
  for (uint32_t row = 0; row < rows; ++row) {
    const double value = PatasDouble(values[row]);
    total += value;
    if (std::isnan(value)) {
      all_numeric = false;
      continue;
    }
    if (!has_numeric) {
      lo = values[row];
      hi = values[row];
      has_numeric = true;
    } else {
      if (value < PatasDouble(lo)) {
        lo = values[row];
      }
      if (value > PatasDouble(hi)) {
        hi = values[row];
      }
    }
  }
  *sum = PatasCanonicalBits(total);
  if (!all_numeric || !has_numeric) {
    *minimum = 0;
    *maximum = 0;
  } else {
    *minimum = lo;
    *maximum = hi;
  }
  *numeric = all_numeric && has_numeric;
  return true;
}

bool PatasReadXor(const char*& cursor, const char* end, uint32_t length,
                  uint32_t tz, uint64_t* out) {
  if (length == 0 || length > 8 || tz > 63 ||
      (static_cast<uint64_t>(length) * 8U) + tz > kPatasMaxSpan) {
    return false;
  }
  if (end < cursor || std::cmp_less(end - cursor, length)) {
    return false;
  }
  uint64_t q = 0;
  for (uint32_t i = 0; i < length; ++i) {
    q |= static_cast<uint64_t>(static_cast<unsigned char>(cursor[i]))
         << (i * 8U);
  }
  cursor += length;
  if ((q >> ((length - 1U) * 8U)) == 0) {
    return false;
  }
  const uint64_t x = q << tz;
  if (x == 0) {
    return false;
  }
  if (PatasPayloadBytes(x) != length || PatasTrailingZeros(x) != tz) {
    return false;
  }
  *out = x;
  return true;
}

bool ParsePatasRegion(const char* region, uint32_t n, uint32_t param,
                      const char* end, PatasRegion* out) {
  if (region == nullptr || end == nullptr || end < region || out == nullptr ||
      n == 0 || n > PaxChunk::kRowGroupSize ||
      std::cmp_less(end - region, kPatasHeaderBytes)) {
    return false;
  }
  const uint32_t blocks = (n + kPatasBlockRows - 1) / kPatasBlockRows;
  if (blocks == 0 || blocks > kPatasMaxBlocks || param != blocks ||
      static_cast<unsigned char>(region[0]) != 0x50 ||
      static_cast<unsigned char>(region[1]) != 0x54 ||
      static_cast<unsigned char>(region[2]) != 1 ||
      static_cast<unsigned char>(region[3]) != kPatasBlockRows ||
      static_cast<unsigned char>(region[4]) != 0 || ReadBE16(region + 5) != 0 ||
      ReadBE16(region + 7) != blocks || ReadBE32(region + 9) != 0) {
    return false;
  }
  const auto region_len = static_cast<uint64_t>(end - region);
  const uint64_t fixed =
      static_cast<uint64_t>(kPatasHeaderBytes) +
      (static_cast<uint64_t>(blocks) * kPatasDescriptorBytes);
  if (region_len < fixed) {
    return false;
  }
  uint64_t meta_total = 0;
  for (uint32_t block = 0; block < blocks; ++block) {
    meta_total +=
        ReadBE32(region + kPatasHeaderBytes +
                 (static_cast<size_t>(block) * kPatasDescriptorBytes) + 44);
  }
  if (fixed + meta_total > region_len) {
    return false;
  }
  uint64_t meta_cursor = fixed;
  uint64_t payload_cursor = fixed + meta_total;
  PatasRegion parsed;
  parsed.n = n;
  parsed.block_count = blocks;
  for (uint32_t block = 0; block < blocks; ++block) {
    const char* descriptor =
        region + kPatasHeaderBytes +
        (static_cast<size_t>(block) * kPatasDescriptorBytes);
    const uint32_t expected_rows =
        std::min(kPatasBlockRows, n - (block * kPatasBlockRows));
    const auto rows = static_cast<unsigned char>(descriptor[0]);
    const auto flags = static_cast<unsigned char>(descriptor[1]);
    const uint64_t meta_offset = ReadBE32(descriptor + 40);
    const uint64_t meta_len = ReadBE32(descriptor + 44);
    const uint64_t payload_offset = ReadBE32(descriptor + 48);
    const uint64_t payload_len = ReadBE32(descriptor + 52);
    if (rows != expected_rows || (flags & ~3U) != 0 || (flags & 2U) == 0 ||
        ReadBE16(descriptor + 2) != 0 || ReadBE32(descriptor + 4) != 0 ||
        ReadBE64(descriptor + 56) != 0 || meta_offset != meta_cursor ||
        payload_offset != payload_cursor || meta_offset < fixed ||
        meta_offset + meta_len > region_len ||
        payload_offset + payload_len > region_len) {
      return false;
    }
    PatasBlock& item = parsed.blocks[block];
    item.meta = region + meta_offset;
    item.meta_end = region + meta_offset + meta_len;
    item.payload = region + payload_offset;
    item.payload_end = region + payload_offset + payload_len;
    item.rows = rows;
    item.flags = flags;
    item.first = ReadBE64(descriptor + 8);
    item.minimum = ReadBE64(descriptor + 16);
    item.maximum = ReadBE64(descriptor + 24);
    item.sum = ReadBE64(descriptor + 32);
    meta_cursor += meta_len;
    payload_cursor += payload_len;
  }
  if (payload_cursor != region_len) {
    return false;
  }
  parsed.encoded_size = static_cast<size_t>(region_len);
  *out = parsed;
  return true;
}

bool DecodePatasBlock(const PatasBlock& block, uint64_t* output) {
  if (output == nullptr || block.meta == nullptr || block.meta_end == nullptr ||
      block.payload == nullptr || block.payload_end == nullptr ||
      block.meta_end < block.meta || block.payload_end < block.payload ||
      block.rows == 0 || block.rows > kPatasBlockRows) {
    return false;
  }
  const char* meta = block.meta;
  const char* payload = block.payload;
  const char* payload_end = block.payload_end;
  uint64_t previous = block.first;
  output[0] = previous;
  uint32_t window_length = 0;
  uint32_t window_tz = 0;
  for (uint32_t local = 1; local < block.rows; ++local) {
    if (meta >= block.meta_end) {
      return false;
    }
    const auto control = static_cast<unsigned char>(*meta++);
    uint64_t reference = previous;
    uint64_t x = 0;
    uint32_t length = 0;
    uint32_t tz = 0;
    bool explicit_window = false;
    switch (control) {
      case kPatasRepeat:
        output[local] = previous;
        continue;
      case kPatasWindow:
        if (window_length == 0) {
          return false;
        }
        length = window_length;
        tz = window_tz;
        break;
      case kPatasPrev:
      case kPatasHist: {
        if (block.meta_end - meta < 2) {
          return false;
        }
        const auto length_byte = static_cast<unsigned char>(*meta++);
        const auto tz_byte = static_cast<unsigned char>(*meta++);
        length = static_cast<uint32_t>(length_byte) + 1U;
        tz = tz_byte;
        if (control == kPatasHist) {
          if (meta >= block.meta_end) {
            return false;
          }
          const auto age = static_cast<unsigned char>(*meta++);
          if (age == 0 || static_cast<uint32_t>(age) > local ||
              static_cast<uint32_t>(age) > kPatasMaxAge) {
            return false;
          }
          reference = output[local - static_cast<uint32_t>(age)];
        }
        explicit_window = true;
        break;
      }
      default:
        return false;
    }
    if (!PatasReadXor(payload, payload_end, length, tz, &x)) {
      return false;
    }
    output[local] = reference ^ x;
    if (explicit_window) {
      window_length = length;
      window_tz = tz;
    }
    previous = output[local];
  }
  return meta == block.meta_end && payload == payload_end;
}

bool PatasMetadataMatches(const PatasRegion& region) {
  std::array<uint64_t, kPatasBlockRows> decoded{};
  for (uint32_t block = 0; block < region.block_count; ++block) {
    const PatasBlock& descriptor = region.blocks[block];
    if (!DecodePatasBlock(descriptor, decoded.data())) {
      return false;
    }
    uint64_t first = 0;
    uint64_t minimum = 0;
    uint64_t maximum = 0;
    uint64_t sum = 0;
    bool numeric = false;
    if (!PatasComputeMetadata(decoded.data(), descriptor.rows, &first, &minimum,
                              &maximum, &sum, &numeric)) {
      return false;
    }
    const bool metadata_numeric = (descriptor.flags & 1U) != 0;
    if (first != descriptor.first || sum != descriptor.sum ||
        metadata_numeric != numeric ||
        (numeric &&
         (minimum != descriptor.minimum || maximum != descriptor.maximum)) ||
        (!numeric && (descriptor.minimum != 0 || descriptor.maximum != 0))) {
      return false;
    }
  }
  return true;
}

// ALP (scheme 20) decimal factors 10^0..10^18. Every value here is exactly
// representable as a double (5^e < 2^53 for e <= 22), so the encode-side
// verify and the decode-side reconstruct division are deterministic IEEE754
// ops that reproduce the original bits bit-for-bit.
double AlpFactorOf(int exp) {
  static constexpr std::array<double, 19> kFactor = {
      1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,  1e8, 1e9,
      1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18};
  return kFactor[static_cast<size_t>(exp)];
}

// Inner-scheme allowlist for the cascaded composites (kFreq exceptions,
// kRleX value/count streams, kDictX code stream, kDeltaSimd's delta stream).
// Leaf schemes only: the allowlist deliberately excludes the composites
// themselves (and the varchar-only/double-only encodings), so a cascade is
// bounded at depth 1 and Int64RegionAt's recursive inner calls can never
// re-enter a cascaded case.
bool InnerSchemeOk(uint8_t s) {
  switch (static_cast<Scheme>(s)) {
    case Scheme::kPlain:
    case Scheme::kConst:
    case Scheme::kRle:
    case Scheme::kForBp:
    case Scheme::kDict:
    case Scheme::kBitWeave:
      return true;
    default:
      return false;
  }
}

bool ParseBp128Region(const char* region, uint32_t n, uint32_t param,
                      const char* end, Bp128Region* out) {
  if (region == nullptr || n == 0 || n > PaxChunk::kRowGroupSize) {
    return false;
  }
  const uint32_t block_count = (n + kBp128BlockRows - 1) / kBp128BlockRows;
  if (param != block_count || block_count > kBp128MaxBlocks) {
    return false;
  }
  const size_t fixed = static_cast<size_t>(block_count) * kBp128MetadataBytes;
  size_t available = SIZE_MAX;
  if (end != nullptr) {
    if (end < region) {
      return false;
    }
    available = static_cast<size_t>(end - region);
  }
  if (fixed > available) {
    return false;
  }

  Bp128Region parsed{};
  parsed.n = n;
  parsed.block_count = block_count;
  const char* payload = region + fixed;
  for (uint32_t block = 0; block < block_count; ++block) {
    const char* metadata =
        region + (static_cast<size_t>(block) * kBp128MetadataBytes);
    const uint32_t start = block * kBp128BlockRows;
    Bp128Block& decoded = parsed.blocks[block];
    decoded.rows = std::min<uint32_t>(kBp128BlockRows, n - start);
    decoded.minimum = static_cast<int64_t>(ReadBE64(metadata));
    decoded.maximum = static_cast<int64_t>(ReadBE64(metadata + 8));
    const platform::UInt128 sum_bits =
        (static_cast<platform::UInt128>(ReadBE64(metadata + 16)) << 64) |
        ReadBE64(metadata + 24);
    decoded.sum = static_cast<platform::Int128>(sum_bits);
    decoded.width = static_cast<uint8_t>(metadata[32]);
    const uint64_t range = static_cast<uint64_t>(decoded.maximum) -
                           static_cast<uint64_t>(decoded.minimum);
    if (decoded.minimum > decoded.maximum || decoded.width > 64 ||
        std::cmp_greater(BitsNeeded(range), decoded.width)) {
      return false;
    }
    const size_t packed_bytes =
        (static_cast<size_t>(decoded.rows) * decoded.width + 7) / 8;
    if (packed_bytes > available ||
        (end != nullptr && std::cmp_less(end - payload, packed_bytes))) {
      return false;
    }
    decoded.packed = payload;
    decoded.packed_end = payload + packed_bytes;
    payload += packed_bytes;
    available -= packed_bytes;
  }
  parsed.encoded_size = static_cast<size_t>(payload - region);
  *out = parsed;
  return true;
}

platform::Int128 Bp128BlockSum(const Bp128Block& block) { return block.sum; }

int64_t Bp128ValueAt(const Bp128Region& region, uint32_t index) {
  if (index >= region.n) {
    return 0;
  }
  const uint32_t block_index = index / kBp128BlockRows;
  if (block_index >= region.block_count) {
    return 0;
  }
  const Bp128Block& block = region.blocks[block_index];
  const uint32_t local = index % kBp128BlockRows;
  if (local >= block.rows || block.width == 0) {
    return block.minimum;
  }
  const uint64_t offset =
      UnpackBitAt(block.packed, static_cast<uint64_t>(local) * block.width,
                  static_cast<int>(block.width));
  return static_cast<int64_t>(static_cast<uint64_t>(block.minimum) + offset);
}

#if defined(__AVX2__) && defined(__BMI2__)
// The 64-bit frame: every value is 8-byte aligned, so the block is a plain
// vector load + add. The narrow frames (8/16/32) are the pdep path below;
// the 33..63 frames are the word-parallel path under it.
void DecodeBp128Block64(const Bp128Block& decoded, int64_t* output) {
  const uint32_t rows = decoded.rows;
  const __m256i min_v = _mm256_set1_epi64x(decoded.minimum);
  uint32_t row = 0;
  const char* p = decoded.packed;
  const char* const end = decoded.packed_end;
  for (; row + 4 <= rows; row += 4) {
    if (p + 32 > end) {
      break;
    }
    __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p));
    // The lanes are big-endian in memory: the byte swap is the pshufb
    // pattern the plain decoder uses.
    const __m256i bswap =
        _mm256_setr_epi8(7, 6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8,
                         7, 6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8);
    v = _mm256_shuffle_epi8(v, bswap);
    v = _mm256_add_epi64(v, min_v);
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(output + row), v);
    p += 32;
  }
  for (; row < rows; ++row) {
    const uint64_t v = ReadBE64(p);
    output[row] =
        static_cast<int64_t>(static_cast<uint64_t>(decoded.minimum) + v);
    p += 8;
  }
}
#endif

void DecodeBp128Block(const Bp128Region& region, uint32_t block,
                      int64_t* output) {
  if (block >= region.block_count) {
    return;
  }
  const Bp128Block& decoded = region.blocks[block];
  uint32_t row = 0;
#if defined(__AVX2__) && defined(__BMI2__)
  if (decoded.width == 64) {
    DecodeBp128Block64(decoded, output);
    return;
  }
  if (PaxHasBmi2() && decoded.width != 0 && decoded.width <= 32) {
    const uint32_t width = decoded.width;
    const uint32_t lanes = width <= 8 ? 4 : 2;
    const uint64_t field_mask = (1ULL << width) - 1ULL;
    uint64_t select_base = 0;
    for (uint32_t lane = 0; lane < lanes; ++lane) {
      select_base |= field_mask << (64 - (lane + 1) * width);
    }
    const __m256i minimum = _mm256_set1_epi64x(decoded.minimum);
    while (lanes <= decoded.rows - row) {
      const uint64_t bit_offset = static_cast<uint64_t>(row) * width;
      if (width > 16 && (2ULL * width) + (bit_offset & 7) > 64) {
        break;
      }
      const char* const source = decoded.packed + (bit_offset >> 3);
      if (source + 8 > decoded.packed_end) {
        break;
      }
      const uint64_t raw = ReadBE64(source);
      const uint64_t select = select_base >> (bit_offset & 7);
      if (width <= 16) {
        const uint64_t packed = _pext_u64(raw, select);
        if (width <= 8) {
          __m256i values = _mm256_set_epi64x(
              static_cast<long long>(packed & field_mask),
              static_cast<long long>((packed >> width) & field_mask),
              static_cast<long long>((packed >> (2 * width)) & field_mask),
              static_cast<long long>((packed >> (3 * width)) & field_mask));
          values = _mm256_add_epi64(values, minimum);
          _mm256_storeu_si256(reinterpret_cast<__m256i*>(output + row), values);
        } else {
          const __m128i offsets =
              _mm_set_epi64x(static_cast<long long>(packed & field_mask),
                             static_cast<long long>(packed >> width));
          const __m128i decoded_values =
              _mm_add_epi64(offsets, _mm_set1_epi64x(decoded.minimum));
          _mm_storeu_si128(reinterpret_cast<__m128i*>(output + row),
                           decoded_values);
        }
      } else {
        const uint64_t packed = _pext_u64(raw, select);
        const __m128i offsets =
            _mm_set_epi64x(static_cast<long long>(packed & field_mask),
                           static_cast<long long>(packed >> width));
        const __m128i value =
            _mm_add_epi64(offsets, _mm_set1_epi64x(decoded.minimum));
        _mm_storeu_si128(reinterpret_cast<__m128i*>(output + row), value);
      }
      row += lanes;
    }
  }
#endif
  const auto minimum = static_cast<uint64_t>(decoded.minimum);
  if (decoded.width > 32) {
    // The WIDE frames (33..64 bits): the field spans two 64-bit words at an
    // arbitrary bit offset, so the extraction is one 8-byte load plus a
    // shift -- the byte-at-a-time walk this replaces issued one checked
    // byte load per BIT. The field's tail (when it crosses the word
    // boundary) comes from the 9th byte, combined through a 128-bit shift
    // so no shift-by-64 edge exists.
    const uint32_t w = decoded.width;
    const uint64_t mask = w == 64 ? UINT64_MAX : (UINT64_C(1) << w) - 1U;
    while (row < decoded.rows) {
      const uint64_t bit_off = static_cast<uint64_t>(row) * w;
      const uint64_t byte_off = bit_off >> 3;
      const auto sh = static_cast<unsigned>(bit_off & 7U);
      // The 8-byte window must be inside the region; the tail rows fall
      // back to the byte-at-a-time walk below.
      if (decoded.packed + byte_off + 8 > decoded.packed_end) {
        break;
      }
      uint64_t w0 = 0;
      std::memcpy(&w0, decoded.packed + byte_off, 8);
      w0 = be64toh(w0);
      uint64_t value = 0;
      if (sh + w <= 64) {
        value = (w0 >> (64U - sh - w)) & mask;
      } else {
        // The field crosses into the 9th byte: in the MSB-first packed stream,
        // the HIGH-order bits of the value live in w0's LOW bits (shifted left
        // by h) and the LOW-order h bits live in byte9's TOP bits (shifted
        // right by 8 - h). (Value bit f sits at w0's bit 64 - w - sh + f.)
        if (decoded.packed + byte_off + 9 > decoded.packed_end) {
          break;
        }
        const uint32_t h = sh + w - 64U;  // the bits that live in byte9
        // The byte is read as UNSIGNED: the packed bytes are bit patterns,
        // so a signed char would sign-extend.
        const auto byte9 = static_cast<uint64_t>(
            static_cast<unsigned char>(decoded.packed[byte_off + 8]));
        const uint64_t high = (byte9 >> (8U - h)) & ((UINT64_C(1) << h) - 1U);
        const uint64_t low = (w0 << h) & ~((UINT64_C(1) << h) - 1U);
        value = (high | low) & mask;
      }
      output[row] = static_cast<int64_t>(minimum + value);
      ++row;
    }
  }
  for (; row < decoded.rows; ++row) {
    const uint64_t offset =
        UnpackBitAt(decoded.packed, static_cast<uint64_t>(row) * decoded.width,
                    static_cast<int>(decoded.width));
    output[row] = static_cast<int64_t>(minimum + offset);
  }
}

void DecodeBp128All(const Bp128Region& region, int64_t* output) {
  for (uint32_t block = 0; block < region.block_count; ++block) {
    DecodeBp128Block(region, block,
                     output + (static_cast<size_t>(block) * kBp128BlockRows));
  }
}

bool Bp128MetadataMatches(const Bp128Region& region) {
  for (uint32_t block_index = 0; block_index < region.block_count;
       ++block_index) {
    const Bp128Block& block = region.blocks[block_index];
    int64_t minimum = INT64_MAX;
    int64_t maximum = INT64_MIN;
    platform::Int128 sum = 0;
    for (uint32_t row = 0; row < block.rows; ++row) {
      const int64_t value =
          Bp128ValueAt(region, (block_index * kBp128BlockRows) + row);
      minimum = std::min(minimum, value);
      maximum = std::max(maximum, value);
      sum += value;
    }
    if (minimum != block.minimum || maximum != block.maximum ||
        sum != Bp128BlockSum(block)) {
      return false;
    }
  }
  return true;
}

// ---- kFastPfor (scheme 66) -------------------------------------------------
// Block-local PATCHED frame of reference: kBp128's per-block metadata envelope
// plus kPfor's exception patching, which is exactly the combination neither
// scheme offers (kBp128 pays one outlier on every row of its block; kPfor pays
// its global width on every row of the region). See the enum comment in
// pax_chunk.hpp for the wire and the niche. Placed after the Bp128 block so
// the bulk decode can reuse DecodeBp128Block's AVX2 lane kernels directly.
// [min 8B][max 8B][sum 16B][w 1B][nexc 2B]

// The block bitmap as at most two LSB-first row-order words: bit t = local row
// t is an exception. Same load shape as the kBitmap predicate arm (Rle8
// reversal makes the stored MSB-first bytes row-ascending words).

FastPforBitmap FastPforBitmapLoad(const FastPforBlock& blk) {
  FastPforBitmap out;
  const uint32_t bytes = (blk.rows + 7U) / 8U;
  for (uint32_t b = 0; b < bytes; ++b) {
    out.w[b >> 3] |=
        static_cast<uint64_t>(ReverseByte(static_cast<uint8_t>(blk.bmp[b])))
        << ((b & 7U) * 8U);
  }
  if (const uint32_t tail = blk.rows & 63U; tail != 0) {
    out.w[blk.rows >> 6] &= (UINT64_C(1) << tail) - 1U;
  }
  return out;
}

bool FastPforBitIsException(const FastPforBitmap& bmp, uint32_t t) {
  return ((bmp.w[t >> 6] >> (t & 63U)) & 1U) != 0;
}

// Exceptions strictly before local row t: the popcount rank into the row-order
// exception list. t - 64 stays in [0, 63] on the second word, so the masks
// never shift by 64.
uint32_t FastPforExceptionRank(const FastPforBitmap& bmp, uint32_t t) {
  if (t >= 64U) {
    return static_cast<uint32_t>(__builtin_popcountll(bmp.w[0])) +
           static_cast<uint32_t>(__builtin_popcountll(
               bmp.w[1] & ((UINT64_C(1) << (t - 64U)) - 1U)));
  }
  return static_cast<uint32_t>(
      __builtin_popcountll(bmp.w[0] & ((UINT64_C(1) << t) - 1U)));
}

// Walks the per-block metadata, derives every payload extent, and bounds each
// block against `end` before its pointers are recorded. PINS the structural
// invariants the kernels trust: popcount(bitmap) == nexc and w <= 64. Returns
// the total encoded size, or UINT64_MAX on any violation.
uint64_t FastPforWalk(const char* r, uint32_t n, uint32_t nblk, const char* end,
                      FastPforRegion* out) {
  auto avail = static_cast<size_t>(end - r);
  if (avail < static_cast<size_t>(nblk) * kFastPforMetaBytes) {
    return UINT64_MAX;
  }
  const char* meta = r;
  const char* payload = r + (static_cast<size_t>(nblk) * kFastPforMetaBytes);
  size_t left = avail - (static_cast<size_t>(nblk) * kFastPforMetaBytes);
  uint64_t total = static_cast<uint64_t>(nblk) * kFastPforMetaBytes;
  FastPforRegion& p = *out;
  p.n = n;
  p.block_count = nblk;
  for (uint32_t b = 0; b < nblk; ++b) {
    FastPforBlock& blk = p.blocks[b];
    const uint32_t start = b * kFastPforBlockRows;
    blk.rows = start >= n ? 0 : std::min(kFastPforBlockRows, n - start);
    blk.minimum = static_cast<int64_t>(ReadBE64(meta));
    blk.maximum = static_cast<int64_t>(ReadBE64(meta + 8));
    const platform::UInt128 sum_bits =
        (static_cast<platform::UInt128>(ReadBE64(meta + 16)) << 64) |
        ReadBE64(meta + 24);
    blk.sum = static_cast<platform::Int128>(sum_bits);
    blk.w = static_cast<uint8_t>(meta[32]);
    blk.nexc = ReadBE16(meta + 33);
    if (blk.rows == 0 || blk.w > 64 || blk.minimum > blk.maximum ||
        blk.nexc > blk.rows) {
      return UINT64_MAX;
    }
    const size_t bmp_bytes = (blk.rows + 7U) / 8U;
    const size_t packed_bytes = (static_cast<size_t>(blk.rows) * blk.w + 7) / 8;
    const size_t need =
        bmp_bytes + packed_bytes + (static_cast<size_t>(blk.nexc) * 8);
    if (need > left) {
      return UINT64_MAX;
    }
    blk.bmp = payload;
    blk.packed = payload + bmp_bytes;
    blk.exc = blk.packed + packed_bytes;
    // The popcount pin runs AFTER the pointers are recorded (the load
    // dereferences blk.bmp); on failure the whole region is rejected, so no
    // stale pointer is ever consumed.
    const FastPforBitmap bmp = FastPforBitmapLoad(blk);
    if (std::cmp_not_equal(
            __builtin_popcountll(bmp.w[0]) + __builtin_popcountll(bmp.w[1]),
            blk.nexc)) {
      return UINT64_MAX;
    }
    payload += need;
    left -= need;
    total += need;
    meta += kFastPforMetaBytes;
  }
  p.encoded_size = static_cast<size_t>(total);
  return total;
}

bool ParseFastPforRegion(const char* r, uint32_t n, uint32_t param,
                         const char* end, FastPforRegion* out) {
  if (r == nullptr || end == nullptr || out == nullptr || end < r || n == 0 ||
      n > PaxChunk::kRowGroupSize) {
    return false;
  }
  const uint32_t nblk = (n + kFastPforBlockRows - 1) / kFastPforBlockRows;
  if (param != nblk || nblk > kFastPforMaxBlocks) {
    return false;
  }
  return FastPforWalk(r, n, nblk, end, out) != UINT64_MAX;
}

int64_t FastPforValueAt(const FastPforRegion& p, uint32_t idx) {
  if (idx >= p.n) {
    return 0;
  }
  const uint32_t b = idx / kFastPforBlockRows;
  const FastPforBlock& blk = p.blocks[b];
  const uint32_t t = idx - (b * kFastPforBlockRows);
  const FastPforBitmap bmp = FastPforBitmapLoad(blk);
  if (FastPforBitIsException(bmp, t)) {
    return static_cast<int64_t>(ReadBE64(
        blk.exc + (static_cast<size_t>(FastPforExceptionRank(bmp, t)) * 8)));
  }
  const uint64_t off =
      blk.w == 0 ? 0
                 : UnpackBitAt(blk.packed, static_cast<uint64_t>(t) * blk.w,
                               static_cast<int>(blk.w));
  return static_cast<int64_t>(static_cast<uint64_t>(blk.minimum) + off);
}

// One block's lanes (AVX2 kernels when compiled in) plus the bitmap-driven
// exception patch. Shared by the bulk decode, the predicate mask, and the
// count/sum kernel's boundary blocks.
void FastPforDecodeBlock(const FastPforBlock& blk, int64_t* dst) {
  if (blk.w == 0) {
    // Every regular offset is 0: the lanes carry no bits at all.
    for (uint32_t t = 0; t < blk.rows; ++t) {
      dst[t] = blk.minimum;
    }
  } else {
    Bp128Region view;
    view.block_count = 1;
    Bp128Block& leaf = view.blocks[0];
    leaf.packed = blk.packed;
    leaf.packed_end =
        blk.packed + ((static_cast<size_t>(blk.rows) * blk.w + 7) / 8);
    leaf.rows = blk.rows;
    leaf.width = blk.w;
    leaf.minimum = blk.minimum;
    leaf.maximum = blk.maximum;
    leaf.sum = blk.sum;
    DecodeBp128Block(view, 0, dst);
  }
  // Patch exceptions over the lanes (their lane words hold low bits only).
  const FastPforBitmap bmp = FastPforBitmapLoad(blk);
  uint32_t rank = 0;
  for (uint32_t word = 0; word < 2; ++word) {
    uint64_t bits = bmp.w[word];
    while (bits != 0) {
      const uint32_t t =
          (word * 64U) + static_cast<uint32_t>(__builtin_ctzll(bits));
      bits &= bits - 1;
      if (t >= blk.rows) {
        break;  // dead (the load masks the tail); defense
      }
      dst[t] = static_cast<int64_t>(
          ReadBE64(blk.exc + (static_cast<size_t>(rank) * 8)));
      ++rank;
    }
  }
}

// One parse, then a per-block lane decode (kBp128's AVX2 kernels where
// compiled in) plus a bitmap-driven exception patch.
void DecodeFastPforAll(const FastPforRegion& p, int64_t* out) {
  for (uint32_t b = 0; b < p.block_count; ++b) {
    FastPforDecodeBlock(p.blocks[b],
                        out + (static_cast<size_t>(b) * kFastPforBlockRows));
  }
}

// Full-replay metadata check, the kBp128 fallback for chunks whose metadata
// was not set trusted at build/validate time. Every row is reconstructed
// (min + lane bits for regular rows, the stored exception values otherwise)
// and the block's min/max/sum brackets are matched exactly -- the same
// entitlement ValidateWalk's case 66 grants the bracket kernels on validated
// chunks. A regular-vs-exception misclassification decodes truncated and
// fails this match; the exception ranks are consumed exactly nexc times by
// construction (the parse pinned popcount(bitmap) == nexc).
bool FastPforMetadataMatches(const FastPforRegion& p) {
  for (uint32_t b = 0; b < p.block_count; ++b) {
    const FastPforBlock& blk = p.blocks[b];
    int64_t mn = INT64_MAX;
    int64_t mx = INT64_MIN;
    platform::Int128 sum = 0;
    const FastPforBitmap bmp = FastPforBitmapLoad(blk);
    uint32_t rank = 0;
    for (uint32_t t = 0; t < blk.rows; ++t) {
      int64_t v = 0;
      if (FastPforBitIsException(bmp, t)) {
        v = static_cast<int64_t>(
            ReadBE64(blk.exc + (static_cast<size_t>(rank) * 8)));
        ++rank;
      } else {
        const uint64_t off =
            blk.w == 0
                ? 0
                : UnpackBitAt(blk.packed, static_cast<uint64_t>(t) * blk.w,
                              static_cast<int>(blk.w));
        v = static_cast<int64_t>(static_cast<uint64_t>(blk.minimum) + off);
      }
      mn = std::min(mn, v);
      mx = std::max(mx, v);
      sum += v;
    }
    if (mn != blk.minimum || mx != blk.maximum || sum != blk.sum) {
      return false;
    }
  }
  return true;
}

// ---- kDeltaFastPfor (scheme 67) ---------------------------------------------
// Block-local PATCHED frame of reference over FIRST DIFFERENCES: the last
// cell of the (transform x locality x patching) table. kDeltaPfor (37)
// transforms but keeps kPfor's GLOBAL width; kS4 (55) transforms and
// localizes but has no patching and no brackets (one huge increment
// re-widens every delta of its block, and its predicates have nothing to
// prune with); kFastPfor (66) patches and localizes but frames RAW values,
// so a cumulative series pays its per-block climb in width. This scheme
// frames the first differences per 128-row block, patches delta spikes as
// (position bitmap + full delta), and stores the block's true value
// min/max/sum so the FastPFOR bracket kernels work unchanged. See the enum
// comment in pax_chunk.hpp for the wire. Placed after the FastPfor block so
// the bulk decode can reuse DecodeBp128Block's AVX2 lane kernels for the
// delta lanes.
// [base 8B][min 8B][max 8B][sum 16B][w 1B][nexc 2B][dmin 8B]

// The block bitmap as at most two LSB-first delta-order words: bit t = delta
// t (row t+1's first difference) is an exception. Same load shape as
// FastPforBitmap (bit reversal makes the stored MSB-first bytes
// row-ascending words); at most 127 bits are live.

DeltaFastPforBitmap DeltaFastPforBitmapLoad(const DeltaFastPforBlock& blk) {
  DeltaFastPforBitmap out;
  const uint32_t deltas = blk.rows - 1;
  const uint32_t bytes = (deltas + 7U) / 8U;
  for (uint32_t b = 0; b < bytes; ++b) {
    out.w[b >> 3] |=
        static_cast<uint64_t>(ReverseByte(static_cast<uint8_t>(blk.bmp[b])))
        << ((b & 7U) * 8U);
  }
  if (const uint32_t tail = deltas & 63U; tail != 0) {
    out.w[deltas >> 6] &= (UINT64_C(1) << tail) - 1U;
  }
  return out;
}

bool DeltaFastPforBitIsException(const DeltaFastPforBitmap& bmp, uint32_t t) {
  return ((bmp.w[t >> 6] >> (t & 63U)) & 1U) != 0;
}

// Exceptions strictly before delta t: the popcount rank into the row-order
// exception list. t - 64 stays in [0, 63] on the second word, so the masks
// never shift by 64.
uint32_t DeltaFastPforExceptionRank(const DeltaFastPforBitmap& bmp,
                                    uint32_t t) {
  if (t >= 64U) {
    return static_cast<uint32_t>(__builtin_popcountll(bmp.w[0])) +
           static_cast<uint32_t>(__builtin_popcountll(
               bmp.w[1] & ((UINT64_C(1) << (t - 64U)) - 1U)));
  }
  return static_cast<uint32_t>(
      __builtin_popcountll(bmp.w[0] & ((UINT64_C(1) << t) - 1U)));
}

// Walks the per-block metadata, derives every payload extent, and bounds
// each block against `end` before its pointers are recorded. PINS the
// structural invariants the kernels trust: popcount(bitmap) == nexc,
// w <= 64, brackets ordered, base inside its bracket. Returns the total
// encoded size, or UINT64_MAX on any violation.
uint64_t DeltaFastPforWalk(const char* r, uint32_t n, uint32_t nblk,
                           const char* end, DeltaFastPforRegion* out) {
  auto avail = static_cast<size_t>(end - r);
  if (avail < static_cast<size_t>(nblk) * kDeltaFastPforMetaBytes) {
    return UINT64_MAX;
  }
  const char* meta = r;
  const char* payload =
      r + (static_cast<size_t>(nblk) * kDeltaFastPforMetaBytes);
  size_t left = avail - (static_cast<size_t>(nblk) * kDeltaFastPforMetaBytes);
  uint64_t total = static_cast<uint64_t>(nblk) * kDeltaFastPforMetaBytes;
  DeltaFastPforRegion& p = *out;
  p.n = n;
  p.block_count = nblk;
  for (uint32_t b = 0; b < nblk; ++b) {
    DeltaFastPforBlock& blk = p.blocks[b];
    const uint32_t start = b * kDeltaFastPforBlockRows;
    blk.rows = start >= n ? 0 : std::min(kDeltaFastPforBlockRows, n - start);
    if (blk.rows == 0) {
      return UINT64_MAX;
    }
    blk.base = static_cast<int64_t>(ReadBE64(meta));
    blk.minimum = static_cast<int64_t>(ReadBE64(meta + 8));
    blk.maximum = static_cast<int64_t>(ReadBE64(meta + 16));
    const platform::UInt128 sum_bits =
        (static_cast<platform::UInt128>(ReadBE64(meta + 24)) << 64) |
        ReadBE64(meta + 32);
    blk.sum = static_cast<platform::Int128>(sum_bits);
    blk.w = static_cast<uint8_t>(meta[40]);
    blk.nexc = ReadBE16(meta + 41);
    blk.dmin = ReadBE64(meta + 43);
    // The base row is a block value, so the TRUE brackets must hold it; a
    // hostile footer that moves the base outside them would replay values
    // the bracket kernels would mis-trust (the full replay in
    // DeltaFastPforMetadataMatches catches this too, fail closed here).
    if (blk.w > 64 || blk.minimum > blk.maximum || blk.base < blk.minimum ||
        blk.base > blk.maximum) {
      return UINT64_MAX;
    }
    const uint32_t deltas = blk.rows - 1;
    if (blk.nexc > deltas) {
      return UINT64_MAX;
    }
    const size_t bmp_bytes = (deltas + 7U) / 8U;
    const size_t packed_bytes = (static_cast<size_t>(deltas) * blk.w + 7) / 8;
    const size_t need =
        bmp_bytes + packed_bytes + (static_cast<size_t>(blk.nexc) * 8);
    if (need > left) {
      return UINT64_MAX;
    }
    blk.bmp = payload;
    blk.packed = payload + bmp_bytes;
    blk.exc = blk.packed + packed_bytes;
    // The popcount pin runs AFTER the pointers are recorded (the load
    // dereferences blk.bmp); on failure the whole region is rejected, so no
    // stale pointer is ever consumed.
    const DeltaFastPforBitmap bmp = DeltaFastPforBitmapLoad(blk);
    if (std::cmp_not_equal(
            __builtin_popcountll(bmp.w[0]) + __builtin_popcountll(bmp.w[1]),
            blk.nexc)) {
      return UINT64_MAX;
    }
    payload += need;
    left -= need;
    total += need;
    meta += kDeltaFastPforMetaBytes;
  }
  p.encoded_size = static_cast<size_t>(total);
  return total;
}

bool ParseDeltaFastPforRegion(const char* r, uint32_t n, uint32_t param,
                              const char* end, DeltaFastPforRegion* out) {
  if (r == nullptr || end == nullptr || out == nullptr || end < r || n == 0 ||
      n > PaxChunk::kRowGroupSize) {
    return false;
  }
  const uint32_t nblk =
      (n + kDeltaFastPforBlockRows - 1) / kDeltaFastPforBlockRows;
  if (param != nblk || nblk > kDeltaFastPforMaxBlocks) {
    return false;
  }
  return DeltaFastPforWalk(r, n, nblk, end, out) != UINT64_MAX;
}

// Replays one block's value sequence into dst[0..rows): v_0 = base, then
// v_t = v_{t-1} + delta_t with exception deltas patched from the list and
// regular deltas read as dmin + lane. The delta lanes unpack through
// DecodeBp128Block's AVX2 kernels when compiled in (a one-block Bp128Region
// view over the rows-1 deltas; that kernel never reads the view's
// maximum/sum, so they stay unset). The replay itself is an unsigned-wrapping
// sequential chain -- the one thing a delta transform cannot vectorize away.
void DeltaFastPforDecodeBlock(const DeltaFastPforBlock& blk, int64_t* dst) {
  const uint32_t deltas = blk.rows - 1;
  std::array<int64_t, kDeltaFastPforBlockRows> delta{};
  if (blk.w == 0) {
    // Every regular delta is dmin itself: the lanes carry no bits at all.
    const auto dmin = static_cast<int64_t>(blk.dmin);
    for (uint32_t t = 0; t < deltas; ++t) {
      delta[t] = dmin;
    }
  } else {
    Bp128Region view;
    view.block_count = 1;
    Bp128Block& leaf = view.blocks[0];
    leaf.packed = blk.packed;
    leaf.packed_end =
        blk.packed + ((static_cast<size_t>(deltas) * blk.w + 7) / 8);
    leaf.rows = deltas;
    leaf.width = blk.w;
    leaf.minimum = static_cast<int64_t>(blk.dmin);
    DecodeBp128Block(view, 0, delta.data());
  }
  // Patch exception deltas over the lanes (their lane words hold low bits
  // only).
  const DeltaFastPforBitmap bmp = DeltaFastPforBitmapLoad(blk);
  uint32_t rank = 0;
  for (uint32_t word = 0; word < 2; ++word) {
    uint64_t bits = bmp.w[word];
    while (bits != 0) {
      const uint32_t t =
          (word * 64U) + static_cast<uint32_t>(__builtin_ctzll(bits));
      bits &= bits - 1;
      if (t >= deltas) {
        break;  // dead (the load masks the tail); defense
      }
      delta[t] = static_cast<int64_t>(
          ReadBE64(blk.exc + (static_cast<size_t>(rank) * 8)));
      ++rank;
    }
  }
  auto v = static_cast<uint64_t>(blk.base);
  dst[0] = static_cast<int64_t>(v);
  for (uint32_t t = 0; t < deltas; ++t) {
    v += static_cast<uint64_t>(delta[t]);
    dst[t + 1] = static_cast<int64_t>(v);
  }
}

// One parse, then a per-block lane decode (kBp128's AVX2 kernels where
// compiled in), an exception patch, and the in-block replay.
void DecodeDeltaFastPforAll(const DeltaFastPforRegion& p, int64_t* out) {
  for (uint32_t b = 0; b < p.block_count; ++b) {
    DeltaFastPforDecodeBlock(
        p.blocks[b], out + (static_cast<size_t>(b) * kDeltaFastPforBlockRows));
  }
}

int64_t DeltaFastPforValueAt(const DeltaFastPforRegion& p, uint32_t idx) {
  if (idx >= p.n) {
    return 0;
  }
  const uint32_t b = idx / kDeltaFastPforBlockRows;
  const DeltaFastPforBlock& blk = p.blocks[b];
  const uint32_t t = idx - (b * kDeltaFastPforBlockRows);
  auto v = static_cast<uint64_t>(blk.base);
  if (t == 0) {
    return static_cast<int64_t>(v);
  }
  // Unpack the block's delta lanes ONCE (DecodeBp128Block's AVX2 kernels
  // when compiled in) and replay to t: per-delta byte-window extraction
  // measures ~3x the probe cost of one batched unpack plus the same
  // <= 127 dependent adds. Exception deltas hold garbage in the unpacked
  // lanes (their low bits + dmin), so the replay takes them from the
  // exception list by popcount rank.
  const uint32_t deltas = blk.rows - 1;
  std::array<int64_t, kDeltaFastPforBlockRows> delta{};
  if (blk.w == 0) {
    const auto dmin = static_cast<int64_t>(blk.dmin);
    for (uint32_t d = 0; d < deltas; ++d) {
      delta[d] = dmin;
    }
  } else {
    Bp128Region view;
    view.block_count = 1;
    Bp128Block& leaf = view.blocks[0];
    leaf.packed = blk.packed;
    leaf.packed_end =
        blk.packed + ((static_cast<size_t>(deltas) * blk.w + 7) / 8);
    leaf.rows = deltas;
    leaf.width = blk.w;
    leaf.minimum = static_cast<int64_t>(blk.dmin);
    DecodeBp128Block(view, 0, delta.data());
  }
  const DeltaFastPforBitmap bmp = DeltaFastPforBitmapLoad(blk);
  for (uint32_t d = 0; d < t; ++d) {
    if (DeltaFastPforBitIsException(bmp, d)) {
      v += ReadBE64(
          blk.exc +
          (static_cast<size_t>(DeltaFastPforExceptionRank(bmp, d)) * 8));
    } else {
      v += static_cast<uint64_t>(delta[d]);
    }
  }
  return static_cast<int64_t>(v);
}

// Full-replay metadata check, the FastPFOR fallback for chunks whose metadata
// was not set trusted at build/validate time. Every block is replayed through
// DeltaFastPforDecodeBlock (the same path the kernels take) and the stored
// brackets matched exactly -- the entitlement ValidateWalk's case 67 grants
// the bracket kernels on validated chunks. A regular-vs-exception
// misclassification decodes truncated and fails this match; the exception
// ranks are consumed exactly nexc times by construction (the parse pinned
// popcount(bitmap) == nexc), and a base outside the stored brackets fails
// the minimum/maximum match.
bool DeltaFastPforMetadataMatches(const DeltaFastPforRegion& p) {
  for (uint32_t b = 0; b < p.block_count; ++b) {
    const DeltaFastPforBlock& blk = p.blocks[b];
    std::array<int64_t, kDeltaFastPforBlockRows> decoded{};
    DeltaFastPforDecodeBlock(blk, decoded.data());
    int64_t mn = INT64_MAX;
    int64_t mx = INT64_MIN;
    platform::Int128 sum = 0;
    for (uint32_t t = 0; t < blk.rows; ++t) {
      mn = std::min(mn, decoded[t]);
      mx = std::max(mx, decoded[t]);
      sum += decoded[t];
    }
    if (mn != blk.minimum || mx != blk.maximum || sum != blk.sum) {
      return false;
    }
  }
  return true;
}

}  // namespace tinylamb::pax_detail
