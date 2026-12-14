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

#ifndef TINYLAMB_PAX_CHUNK_HPP
#define TINYLAMB_PAX_CHUNK_HPP

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/status_or.hpp"
#include "table/sorted_run/sorted_run.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {

// Row-group-major layout (1024 rows per row group). Each column is stored as
// a contiguous array of fixed-width or length-prefixed varchar values within
// the row group. An inline footer exposes column offsets, row-group count,
// and schema_version so that a WASM module (or native iterator) can traverse
// the chunk without copying. This is the WASM pushdown surface: the chunk is
// self-describing and random-accessible from WebAssembly.

struct Predicate;
struct AggTerm;
struct AggPlan;
struct AggResult;

// One posting of the inverted secondary index: all row ids in a row group
// holding `value` (sorted ascending). Materialized from whichever container
// (array / bitmap / run) the builder selected for size.
struct InvertedPosting {
  int64_t value = 0;
  std::vector<uint16_t> rows;
};

// All postings of one indexed (row-group, column) cell, sorted by value.
struct InvertedCell {
  uint32_t group = 0;
  slot_t column = 0;
  std::vector<InvertedPosting> postings;
};

// One Xor8 pre-filter cell: probabilistic membership over the distinct raw
// values of a high-cardinality (row-group, int64 column) cell that the exact
// inverted index refuses. `table` holds m fingerprint bytes.
struct XorCell {
  uint32_t group = 0;
  slot_t column = 0;
  uint32_t seed = 0;
  std::vector<uint8_t> table;
};

// One PGM learned-index segment over the (ascending) int64 key column:
// rows with keys in [key, next_key) sit at pos + slope * (k - key),
// within eps rows. Positions are dense global row indexes.
struct PgmSegment {
  int64_t key = 0;
  uint64_t pos = 0;
  double slope = 0.0;
};

struct FsstDecodeMeta {
  uint32_t symbol_index = 0;
  uint32_t offset_table = 0;
  uint32_t stream = 0;
  uint32_t stream_len = 0;
  uint16_t symbol_count = 0;
  uint16_t row_count = 0;
  bool valid = false;
};

struct FsstDecodeView {
  const FsstDecodeMeta* meta = nullptr;
  const uint32_t* symbol_offsets = nullptr;
  const uint8_t* symbol_lengths = nullptr;
};

class PaxChunk final {
 public:
  static constexpr size_t kRowGroupSize = 1024;

  // Lightweight per-(row-group, column) encodings (footer v4). Every region
  // is lossless; the builder tries applicable candidates and keeps the
  // smallest encoding, so PLAIN remains the fallback.
  enum class Scheme : uint8_t {
    kPlain = 0,
    kConst = 1,    // single value for the whole region
    kRle = 2,      // [runs u32][{value 8B}{len u32}]x      param=runs
    kForBp = 3,    // [base 8B][bpv-byte LE offsets]      param=bpv(1..8)
                   // (scheme ID reuses the historical "FOR-BP" name; the
                   // layout is byte-aligned FOR-BA, not bit-packed)
    kDict = 4,     // int: [n u16][codes w bits][dict 8B*n]
                   // str: [n u16][codes w bits][len-prefixed strings]
                   //                                             param=n
    kDeltaFp = 5,  // sorted ints: [first 8B][checkpoints][deltas w bits]
                   //                                      param=w
    kBitmap = 6,  // two-valued: [true 8B][false 8B][bitmap ceil(n/8) MSB-first]
                  //                                      param=unused(0)
    kBitWeave = 7,   // ints: [base 8B][w u8][bitpacked v-base, w bits] (true
                     // column bit-packing; bpv need not be a whole byte)
                     //                                      param=w
    kEliasFano = 8,  // monotonic ints: [base 8B][maxd 8B][l u8]
                     // [high bitmap (n+maxd>>l) bits][low bits (n*l bits)]
                     //                                      param=l
    kFsst = 9,       // varchar: DuckDB's FSST (Fast Static Symbol Table).
                     // [nsym u16][symbols][n u32 offsets][code stream]; code 0
                     // = 1 literal byte, codes 1..nsym = symbol strings.
                     // param=nsym.
    kPfor = 10,      // ints: patched FOR. [base 8B BE][w u8][nexc u16 BE]
                     // [packed low-w offsets: n*w bits MSB-first]
                     // [exc_pos u16 BE x nexc][exc_val 8B BE x nexc].
                     // Packed part holds (v-base) & ((1<<w)-1); exception
                     // positions overwrite with full values. param=w.
    kAlp = 11,  // doubles: ALP (Adaptive Lossless floating-Point, SIGMOD'24).
                // Exact decimal factorization v == (double)m / 10^e with m an
                // int64; the mantissa vector is compressed by a composed
                // integer backend. Layout:
                // [exp u8][backend u8][nexc u16]
                // [exc (pos u16 + val 8B) x nexc][inner region]
                // backend = inner scheme ID (kConst / kRle / kDict /
                // kBitWeave); the inner region is that scheme's ordinary
                // self-contained region. param unused (inner headers rule).
                // Values that do not factor exactly (incl. -0.0 / NaN /
                // huge magnitudes) become PFOR-style exceptions carrying
                // full 8B values.
    kFrontCode = 12,  // varchar: front coding (incremental/prefix encoding;
                      // Parquet DELTA_BYTE_ARRAY, LevelDB restart points).
                      // [nrestart u16 BE][stream_len u32 BE]
                      // [restart u32 BE x nrestart][entry stream]
                      // Each entry is [plen u16 BE][slen u16 BE][suffix],
                      // value_i = prev_value[0..plen) + suffix; every
                      // restart_every-th entry restarts the chain (plen=0,
                      // full string) and its stream offset sits in the
                      // restart table. param = restart_every, bit 15 set
                      // when the sequence is non-decreasing -- the flag
                      // lets the predicate kernels answer EQ/order counts
                      // by compressed-domain binary search without
                      // materializing any row.
    kOpDict = 13,     // order-preserving dictionary: byte-identical layout to
                      // kDict ([n u16][codes w bits][entries]) with the
                      // dictionary stored ASCENDING (int64 numeric order;
                      // varchar unsigned-byte lexicographic order) and each
                      // code = the rank of its value in that order. Value order
                      // therefore equals code order, so equality AND range
                      // predicates evaluate directly on the packed code stream
                      // as a code window [lo, hi) -- no per-query dictionary
                      // evaluation, pass table, or decode. param=n.
    kRleDict = 14,    // int64: run-length over dictionary codes (Parquet
                      // RLE_DICTIONARY hybrid). [d u16 BE][dict d x 8B BE]
                      // [runs u32 BE][{code ceil(cw/8) B BE}{len u32 BE}] x
                      // runs, cw = BitsNeeded(d-1). The predicate is evaluated
                      // ONCE per dictionary entry into a pass table, then
                      // folds per RUN: count = sum(pass[c]*len), SUM =
                      // sum(dict[c]*pass[c]*len) -- no per-row decode, and
                      // 5-6B per run instead of kRle's 12B. param=runs.
    kFreq = 15,       // frequency encoding (DB2 BLU / BtrBlocks "FREQUENCY"):
                      // one dominant value plus exceptions.
                      // [top i64 BE][inner_scheme u8][inner_param u32 BE]
                      // [nexc u16 BE][bitmap ceil(n/8) B MSB-first,
                      //   bit i = 1 iff row i == top]
                      // [inner region: the nexc exception values in row
                      //   order, any leaf scheme]
                      // Equality COUNT against `top` is a popcount; the
                      // exception substream is itself a self-contained
                      // region, so decode cost scales with nexc not n.
                      // param = nexc.
    kDictX = 16,      // cascaded dictionary (BtrBlocks Dict+FSST family):
                      // the code stream is a self-contained inner int64
                      // region and the dictionary itself is pluggable.
                      // [d u16 BE][code_scheme u8][code_param u32 BE]
                      // [clen u32 BE][codes region: n entries][pool_scheme
                      //   u8][dictionary]
                      // int64: pool_scheme=0, dictionary = d x 8B BE.
                      // varchar: pool_scheme=0 -> d x [len u32][bytes]
                      // (same entry list as kDict); pool_scheme=15 -> an
                      // FSST region whose `d` "rows" decode to the
                      // dictionary entries.
                      // Codes >= d decode as 0/"" exactly like kDict.
                      // param = d.
    kArith = 17,      // exact arithmetic-progression model (LECO-family
                      // linear model with exact-model enforcement): the row
                      // values follow v_i = a + i*d (two's-complement wrap
                      // arithmetic) except for a u16-capped exception list.
                      // [a i64 BE][d i64 BE][inner_scheme u8][inner_param
                      //   u32 BE][nexc u16 BE]
                      // [bitmap ceil(n/8) B MSB-first, bit i = 1 iff row i
                      //   is ON the line (v_i == a + i*d)]
                      // [inner region: the nexc exception values in row
                      //   order, any leaf scheme; omitted when nexc == 0]
                      // On-line rows answer predicates as a closed-form
                      // INDEX WINDOW (monotone in i), EQ as a single
                      // candidate index, and SUM as n*a + d*n(n-1)/2 minus
                      // exception patches -- no per-row decode. d == 0 is
                      // rejected (kFreq/kConst territory, and kArith would
                      // be 8B larger for the same bytes). param = nexc.
    kSparse = 18,     // sparse null-majority encoding: only the non-null
                      // rows are stored, as a position list plus a dense
                      // inner-encoded value list; unlisted rows decode as
                      // raw 0 exactly like the null-as-0 convention.
                      // [vscheme u8][vparam u32 BE][vlen u32 BE]
                      // [pos_bpv u8][nnz u32 BE]
                      // [positions region: FOR-BA layout, nnz entries
                      //   (base i64 BE + nnz x pos_bpv LE offsets),
                      //   strictly increasing row indices]
                      // [values region: vlen bytes, a leaf-scheme inner
                      //   region of nnz entries in position order]
                      // Row i is non-null iff i is in the position list;
                      // its value is values[rank(i)]. Point access is a
                      // binary search (O(log nnz)), batch decode and SUM
                      // are O(nnz). param = nnz.
    kOpRle = 19,      // int64: kRleDict's byte layout with a SORTED
                      // (rank-ordered) dictionary -- the order-preserving
                      // run/dictionary hybrid. Codes order like values, so
                      // range predicates fold to a code window and the run
                      // stream still compresses sorted/low-cardinality
                      // columns; predicate and SUM paths are O(runs)
                      // without a pass table.
                      // [d u16][dict d x 8B BE, ascending][runs u32]
                      // [{code cb B BE}{len u32}] x runs; param = runs.
    kRleBp = 20,
    kBp128 = 21,
    kRleDelta = 22,
    kChimp128 = 23,
    kAlpRdTans = 24,
    kPatas = 25,
    kPla = 26,     // int64: piecewise-linear exact model -- variable-length
                   // segmentation, one arithmetic line per segment (the
                   // multi-segment generalization of kArith's single global
                   // line; the LECO piecewise family). Every ON-LINE row of
                   // segment j satisfies v_i = first_j + (i - start_j) * d_j
                   // exactly (two's-complement wrap); rows off every line fall
                   // to a u16-capped exception list (kArith's bitmap + inner
                   // region, reused verbatim). Segmentation = greedy maximal
                   // equal-step runs, runs shorter than 3 rows absorbed into
                   // the preceding segment as exceptions, adjacent collinear
                   // segments merged -- without the merge a noisy ramp splits
                   // at every outlier and nseg explodes. d == 0 segments are
                   // allowed (plateaus); nseg == 1 is rejected (kArith's
                   // niche), so the two never race on the same input.
                   // [nseg u16 BE][nseg x (first i64 BE, d i64 BE, end u32 BE)]
                   // [ischeme u8][iparam u32 BE][nexc u16 BE]
                   // [bitmap ceil(n/8) B MSB-first, bit i = 1 iff row i is
                   //   on-line]
                   // [inner region: nexc exception values in row order;
                   //   omitted at nexc == 0]
                   // param = nseg; ends are exclusive, strictly increasing and
                   // tile [0, n] (end covers exception rows too -- the bitmap,
                   // not the segment table, decides on-line).
                   // Per-segment closed forms: a range predicate folds to ONE
                   // index window per segment plus <= u16 exception patches
                   // (O(nseg + nexc), no per-row evaluation), unpredicated SUM
                   // folds as sum_j len*first + d*len*(len-1)/2 minus exception
                   // patches, and random access is a binary search over `end`
                   // + one FMA.
    kRleIdx = 27,  // ints: MONOTONE run-length with a 16-run restart index.
                   // The run family (kRle/kRleBp/kRleDict) is
                   // value-agnostic and locates a row only by walking every
                   // run; this scheme gates on NON-DECREASING input, which
                   // sorts the run values, and adds a restart table, so a
                   // query becomes a bisection plus a <= 15-run walk:
                   // [runs u32 BE][nidx u32 BE]
                   // [values:  FOR-BA region over the run values, `runs`
                   //           entries: base 8B BE, bpv u8, then `runs`
                   //           little-endian bpv-byte offsets]
                   // [lengths: FOR-BA region over the run lengths, `runs`
                   //           entries: the same layout]
                   // [restart: nidx x u32 BE]  nidx == ceil(runs/16) and
                   //           entry e is the row index of run 16*e, so
                   //           row -> run is a binary search over the table
                   //           plus a bounded walk, and row_before(run) is
                   //           O(1). So RegionLowerBound is O(log runs)
                   //           rather than the O(runs) walk of every other
                   //           run scheme, and a value window maps to ONE
                   //           run window by bisecting the sorted run
                   //           values: range COUNT is the index difference
                   //           row_before(hi_run) - row_before(lo_run) and
                   //           range SUM folds sum(v*len) over that window
                   //           alone (the TPC-H "sorted date column, SUM
                   //           over a date range" shape, no row
                   //           materialized). Costs 8 + 4*ceil(runs/16)
                   //           bytes over the equivalent kRleBp layout,
                   //           which the cost model prices against the
                   //           run-walk decode tier. param = runs.
    kStreamVByte = 28,  // ints: byte-aligned variable-byte ("group varint",
                        // StreamVByte) over 1..4-byte values -- the engine's
                        // first BYTE-ADDRESSABLE int64 codec. Every other
                        // 2-4-byte int codec (kForBp, kBitWeave, kEliasFano,
                        // kSimple8b, kRle8, kPfor) bit-packs, so one value
                        // straddles byte boundaries and every reader must
                        // reproduce the engine's exact bit order; here each
                        // value is whole little-endian bytes and a value read
                        // is a plain unaligned load plus a zigzag, which is
                        // the shape the WASM pushdown surface and any
                        // byte-oriented consumer wants.
                        // [stream_len u32 BE][nblk u16 BE]
                        // [block_off: nblk x u16 BE]
                        // [ctrl: ceil(n/4) bytes][payload: stream_len bytes]
                        // ctrl byte c carries the 2-bit width selectors of
                        // values 4c..4c+3, MSB-first (selector s => (s+1)
                        // bytes); the payload is the values back to back,
                        // each its width little-endian. A value is
                        // zigzag(value) truncated to its width, so a column
                        // with any sign works and the encoder bails when some
                        // value falls outside the int32 range (the exact
                        // zigzag fit, INT32_MIN included: zigzag(INT32_MIN) is
                        // 2^32-1) -- past which a fixed-width 8B codec is no
                        // longer competitive anyway.
                        // block_off[b] is the payload offset of value
                        // b*16, nblk == ceil(n/16): the control plane alone
                        // cannot place a value (its offset is the prefix sum of
                        // ALL preceding widths, so reading it is O(n)), and
                        // this table is what turns a probe into one lookup plus
                        // a <= 15-width walk. That is the difference from
                        // kSimple8b, the nearest rival in size, whose probe
                        // replays up to 240 rows of words from the region head;
                        // it costs 2 bytes per 16 values. Stream len is also
                        // the exact cell extent (the width sum is a function of
                        // n alone), so ValidateWalk pins it -- and every
                        // block_off -- against the walked total and the WASM
                        // parse_footer derives the same number. It wins the
                        // size race against kForBp / kBitWeave exactly when the
                        // widths are MIXED, since those pad every row to the
                        // maximum width while this pays the sum of the actual
                        // widths; on uniform widths kForBp is cheaper and wins.
                        // param = stream_len (payload bytes).
    kTopk = 29,  // int64: TOP-K FREQUENCY encoding -- kFreq generalized from
                 // ONE dominant value to the K=15 most frequent (BtrBlocks
                 // "Frequency" proper: the two most frequent values take a
                 // 1-bit code, the next eight a 3-bit code, the next sixteen
                 // a 4-bit code and the rest are exceptions, SIGMOD'23; this
                 // region keeps the flat 4-bit form -- one NIBBLE per row,
                 // byte-aligned, no cross-row bit carry -- and drops the
                 // per-row exception flag bit by reserving code 15 as the
                 // exception SENTINEL, which is also why the hot set is 15
                 // and not 16). The niche is the shape every other
                 // dictionary-family scheme misses: DISTINCT counts far too
                 // high for any d-entry dictionary (kDict/kOpDict/kHuffDict
                 // pay 8B + 2B per entry, so d >= ~100 already costs more
                 // than the whole PLAIN column) with a HOT head -- the top-15
                 // of a zipf(s >= 1.5) tail with d in the hundreds covers
                 // 90%+ of the rows, and those rows cost 4 bits each while
                 // the cold tail lives in a self-contained inner region of
                 // nexc values. kFreq is the K=1 special case and loses here:
                 // its single dominant value leaves the whole mid-skew head
                 // as exceptions at 8B each. There is NO exception bitmap:
                 // code 15 marks the exception rows, so the nibble stream
                 // alone decides which rows are hot -- the one O(1)-ish
                 // random access the scheme needs (an exception's rank is a
                 // SWAR popcount of sentinel nibbles) and the thing that
                 // makes the per-row flag of the original bit-packed form
                 // redundant.
                 //
                 // The compressed-domain headline is the inline EXACT
                 // frequency table (kHuffDict's trick at dict size): hot
                 // values are stored ASCENDING with code = rank, so any
                 // CompareOp predicate folds over the 15 hot entries as ONE
                 // code window -- COUNT = sum(freq[c] in window) and filtered
                 // SUM = sum(hot[c]*freq[c] in window) -- with ZERO nibble
                 // reads, and the unpredicated SUM / MIN / MAX fold the same
                 // way plus one inner-region pass over the nexc tail.
                 // [d u16 BE][nexc u16 BE]
                 // [hot: 15 x 8B BE ascending, slots >= d zero]
                 // [freq: 15 x u16 BE, freq[c] >= 1 for c < d, 0 above]
                 // [inner scheme u8][inner param u32 BE]
                 // [nibbles ceil(n/2) B: byte j = code(2j)<<4 |
                 //   code(2j+1), codes 0..d-1 = hot[d], 15 = exception,
                 //   d..14 never emitted]
                 // [inner region: nexc exception values in row order, leaf
                 //   allowlist; omitted when nexc == 0]
                 // param = nexc (echoed in the header, kFreq-style).
                 // Applicability gate mirrors the family: d == 1 is kConst's
                 // (rejected), and the encoder bails when the top-15 head
                 // covers less than TWO THIRDS of the block -- a uniform-30
                 // column sits near 52% and would emit dead nibbles plus a
                 // tail the range folds must walk row by row, i.e. exception
                 // payload with a dead hot table; the dictionary family wins
                 // size AND range on every such column.
    kMod = 30,   // int64: MODULAR AFFINE model -- the wrapped generalization
                 // of kArith. Every on-model row of an n-row region satisfies
                 // v_i = (a + b*i) mod m exactly, with a,b < m <= 2^63 and
                 // every value non-negative; rows off the model fall to the
                 // kArith exception envelope (bitmap + inner region, reused
                 // verbatim). This completes the exact-model family along the
                 // axis the linear models cannot express: sequences that
                 // WRAP -- i % N round-robin keys, (c*i) mod N synthetic
                 // fillers, clock/timestamp fields (second-of-minute,
                 // day-of-week), wrapped sequence counters -- where kArith
                 // pays one exception per wrap and kPla splits into
                 // per-wrap segments. The stored (a, b, m) make the region
                 // itself an exact arithmetic progression in Z/mZ, which is
                 // what the compressed-domain kernels exploit: EQ folds to
                 // the residue class of k -- i = (k-a)/g * (b/g)^-1 mod q,
                 // g = gcd(b,m), q = m/g -- an arithmetic progression
                 // stepping q, patched per exception (range predicates have
                 // no closed-form POSITION set, so they ride the generic
                 // path); an unpredicated SUM folds as the un-modded
                 // arithmetic sum minus m * floor sum
                 // S(n,a,b,m) = sum floor((a+b*i)/m), computed by the
                 // Euclidean descent (O(log), no per-row evaluation, no
                 // decode, no memory traffic beyond the 31B header), patched
                 // per exception. Full decode is one running add-and-wrap per
                 // row (b < m, so a single conditional subtract steps the
                 // model).
                 // [a u64 BE][b u64 BE][m u64 BE]
                 // [ischeme u8][iparam u32 BE][nexc u16 BE]
                 // [bitmap ceil(n/8) B MSB-first, bit i = 1 iff row i is
                 //   on-model]
                 // [inner region: nexc exception values in row order;
                 //   omitted at nexc == 0]
                 // param = nexc (kArith convention). Encoder gate: n >= 8,
                 // all values non-negative, a candidate modulus m in
                 // [2, 2^63] derived from the first wrap-consistent break
                 // pair (m divides b0 - d for the pair's signed delta d, and
                 // the actual difference of two residues is b or b - m, so
                 // the first break yields |m| exactly on either sign),
                 // verification with the fewest exceptions wins, nexc*2 < n
                 // (kArith's majority-on-model gate), and at least one
                 // ON-MODEL wrap inside the window -- a wrap-free window is
                 // exactly kArith's affine sequence and must stay its niche.
    kLane = 31,  // int64: K INTERLEAVED ARITHMETIC LANES -- the striping
    // member of the exact-model family (kArith's a + i*d, kPla's segment
    // lines, kMod's Z/mZ affine). The column is the row-major INTERLEAVING
    // of K independent arithmetic progressions: v(i) = base[i % K] +
    // step[i % K] * (i / K), all arithmetic wrapped (bit-exact for every
    // int64 input, the kArith/kMod contract). The shape this owns is the
    // SHARDED SEQUENCE / round-robin multi-stream measurement: K sensors,
    // shards or logical clocks sampled in rotation produce exactly this
    // column, and nothing else in the file fits it -- kArith/kPla need the
    // ramp contiguous in row order (interleaving breaks their line), kMod
    // needs ONE global modulus (K lanes are K independent phases), and the
    // delta family stores the shape small but pays the cumulative-codec
    // penalties (a serial replay from a checkpoint for ANY predicate or
    // SUM). The lane model is what buys the compressed-domain kernels: a
    // range predicate folds to one closed-form index window PER LANE (K
    // windows, the kPla fold), an unpredicated SUM is the sum of K
    // closed-form lane sums minus exception patches (O(K + nexc), no row
    // decode), and a point probe is one lane model eval plus a popcount
    // exception rank -- the same envelope discipline as kMod (bitmap set =
    // on-model row, exceptions live in an inner region). Wire (all extents
    // derived from (n, nd)):
    // [nd u8 BE]  -- lane count, 2 <= nd <= 16; nd == 1 is kArith's niche
    //   and is never emitted; nd > 16 cannot win the header race.
    // [nd x (base 8B BE][step 8B BE)] -- wrapped lane params; lane l's
    //   first row is l and its value there is base[l].
    // [ischeme u8][iparam u32 BE][nexc u16 BE] -- the kArith exception
    //   envelope header (param pins nexc).
    // [bitmap ceil(n/8) B MSB-first] -- set = on-model row (the kMod
    //   convention), ALWAYS present; a bitmap whose popcount disagrees
    //   with n - nexc fails the walk.
    // [inner region: nexc exception values, no bytes at nexc == 0].
    // Encoder gates: n >= 16, nd <= 16, nd <= n / 4 (every lane carries at
    // least 4 rows so the 16-bytes-per-lane header amortizes), and
    // nexc * 2 < n (kArith's majority-on-model rule; below that the flat
    // bit-packers own the column). Candidate lane counts 2..min(16, n/4)
    // are each verified by one wrapped walk with an early abort once the
    // live exception count can no longer win; the smallest WIRE wins.
    // ValidateWalk case 62 pins nd, the param echo, and the bitmap
    // consistency door check. Not handled by the WASM module (gated with
    // the other post-15 schemes behind TINYLAMB_NO_NEW_SCHEMES for stale
    // readers).
    kTemplate = 32,  // varchar: TEMPLATE SPLIT -- structured strings stored as
    // a row-invariant literal skeleton plus fixed-width DIGIT RUNS stored as
    // ordinary int64 leaf regions. The shape nothing else in the file can
    // hold: strings that share a template ("GET /api/v2/users/000042 200",
    // "2026-10-07T12:34:56Z", "SKU-0042") but whose FULL-STRING cardinality
    // is far past any dictionary's reach (kDict/kOpDict cap at 1024 codes of
    // 8B+/entry; the varchar dict caps at 256) and whose repeated substrings
    // are longer than FSST's symbol table can price -- today those columns
    // fall to FSST or PLAIN, and EVERY predicate decodes strings row by row.
    // The template is what buys the compressed-domain processing: a row is
    // reconstructed as lit[0] + digits(v_0) + lit[1] + ... + digits(v_{nseg-1})
    // + lit[nseg], so an EQ predicate that parses against the template folds
    // to one int64 equality PER SEGMENT over the digit planes -- the count
    // never materializes a single string byte (and the literals are stored
    // once, not per row), while a needle whose structure misses the template
    // (a different literal, the wrong digit width) eliminates every
    // conforming row without reading a digit. Other ops (LT/LE/GT/GE and the
    // range form) decline to the generic decode path -- with equal digit
    // widths byte order equals numeric order per segment, but the composite
    // lexicographic fold across segments is left as future work rather than
    // shipped half-correct.
    // Digit runs must be ASCII '0'..'9' runs of a FIXED width 1..18 (18
    // bounds the int64 value domain; leading zeros are preserved by the
    // stored width, so "0042" and "42" are different rows' honest bytes).
    // Variable-width ids ("u0".."u1023") decline: per-row widths would cost
    // a byte per segment per row and erase the win. Rows that deviate from
    // the template in any byte (including NULL cells, which arrive as "")
    // fall to a u16-capped exception list stored as plain length-prefixed
    // strings in row order -- the kArith envelope with the exceptions as
    // strings. Wire (all extents derived from (n, the header); nexc echoed
    // in the footer param, the kArith convention):
    // [nseg u8]  -- 1 <= nseg <= 8
    // [nexc u16 BE]  -- exception count, param must equal it
    // [widths: nseg x u8]  -- digit width per segment, 1..18
    // [literals: (nseg+1) x (u16 len BE + bytes)]  -- the skeleton, stored
    //   ONCE; a zero-length literal is legal at any slot
    // [bmp ceil(n/8) B MSB-first]  -- bit i set = row i conforms
    //   (the kArith on-model convention); popcount(bmp) == n - nexc
    // [per segment: ischeme u8][iparam u32 BE][vlen u32 BE][inner region:
    //   vlen bytes, the n - nexc conforming values in row order, any
    //   allowlisted int64 leaf scheme (EncodeInnerI64's best-of)]
    // [exceptions: nexc x (u32 len BE + bytes)]  -- row order, the kPlain
    //   varchar layout
    // Encoder gates: n >= 8; the template inferred from row 0 has 1..8 digit
    // runs each of width 1..18; at least THREE QUARTERS of the rows conform
    // (nexc * 4 <= n, kArith's majority rule); and the column's full-string
    // distinct count is >= 97 -- below that the dictionary family stores the
    // same strings smaller AND already answers EQ from its pass table, so
    // the fence keeps kDict/kOpDict's home turf (the same pin-protection
    // role as kTileDict's all-constant-tile decline). ValidateWalk case 64
    // walks the whole region: widths, literal bounds, the bitmap popcount,
    // every inner extent (the shared inner_extent helper, so a hostile
    // footer cannot relocate a segment's bytes), and the exception chain
    // must tile [0, region_end) exactly. Not handled by the WASM module
    // (gated with the other post-15 schemes behind TINYLAMB_NO_NEW_SCHEMES
    // for stale readers).
    kDStream = 33,  // varchar: D-STREAM -- mined symbol dictionary (single
    // bytes through 8-byte substrings, the FSST candidate pool plus single
    // bytes) with greedy longest-match codes stored as LENGTH-DELIMITED
    // records instead of FSST's 4B-per-row offset table: each conforming row
    // costs one u8 code length + its code bytes, with a 16-row u32 restart
    // table for bounded replay. Code 0 is the escape (raw byte follows), so
    // every string encodes; a row whose code length passes 255 (u8 cap)
    // falls to a plain-string exception list behind the kArith conformance
    // bitmap. The shape this owns over FSST: HIGH-ENTROPY short/mid strings
    // -- UUIDs, hashes-as-strings, random tokens -- where symbol mining has
    // no multi-byte grip and the per-row index bytes dominate the race, and
    // every EQ predicate on FSST materializes and expands the row while this
    // scheme's EQ/NE count is a memcmp over the code records: the needle is
    // encoded once through the stored table (greedy longest match is a
    // deterministic function of (table, bytes), so equal strings always
    // produce equal code sequences and the memcmp is exact), then each row
    // costs one u8 load and a first-byte-rejected compare. The needle never
    // materializes a conforming string byte; only exception rows are compared
    // as strings. Prefix counts use a separate bytewise fold; ordered
    // comparisons (LT/LE/GT/GE, the range form) decline to the generic decode
    // path because codes are not
    // order-preserving, and a byte-prefix of a string may encode differently
    // than the prefix encoded standalone (a symbol may cross the boundary),
    // so a sound prefix fold needs its own op first. Wire (nexc echoed in
    // the footer param, the kArith convention):
    // [nsym u8]  -- 1 <= nsym <= 255; code 0 is the escape, codes 1..nsym
    //   address the symbol table in stored order
    // [symbols: nsym x (u8 len + bytes)]  -- each 1..8 bytes, distinct
    // [ndir u16 BE]  -- restart count, == (n - nexc + 15) / 16
    // [stream_len u32 BE]
    // [restarts: ndir x u32 BE]  -- stream offsets; [0] == 0, strictly
    //   increasing, each < stream_len (records end the last block there)
    // [stream: (n - nexc) x (u8 clen + clen code bytes)]  -- conforming rows
    //   in row order; clen 0 is the legal empty string
    // [bmp ceil(n/8) B MSB-first]  -- bit i set = row i conforms
    //   (the kArith on-model convention); popcount(bmp) == n - nexc
    // [exceptions: nexc x (u32 len BE + bytes)]  -- row order, the kPlain
    //   varchar layout, tiling the region tail exactly
    // Encoder gates: n >= 8; full-string distinct count >= 97 (the dictionary
    // family stores repeated strings smaller AND answers EQ from its pass
    // table -- the same home-turf fence as kTemplate's); and fewer than one
    // quarter of the rows may overflow the 255-code-length cap (nexc * 4 <=
    // n, kArith's majority rule -- only pathological >255-code-length rows
    // can land there, so the gate rarely bites). ValidateWalk case 65 walks
    // the whole region byte-independently: symbol bounds, the restart table
    // shape, every record of every block replayed to the recorded next
    // offset, the bitmap popcount pinned to n - nexc, and the exception
    // chain tiling the tail -- so the memcmp fold can trust clen and the
    // restarts without re-checking them per query. Not handled by the WASM
    // module (gated with the other post-15 schemes behind
    // TINYLAMB_NO_NEW_SCHEMES for stale readers).
    kFastPfor = 34,  // int64: SIMD PATCHED FRAME-OF-REFERENCE -- the empty
    // cell of the (locality x patching) table. kPfor (16) patches but its
    // width/base are GLOBAL -- one outlier per row group inflates every row;
    // kBp128 (40) localizes the frame to 128-row blocks but has NO patching
    // -- one outlier per block inflates the whole block's width. This scheme
    // pairs the two: per 128-row block, a frame-of-reference base plus the
    // narrowest width w whose REGULAR offsets all fit, with the offsets that
    // overflow 2^w stored as exceptions (position bitmap + full values). A
    // sensor/ledger column whose per-block range is a few bits but which
    // carries a handful of spikes is the shape: kPfor pays the global width
    // on every row, kBp128 pays the spike on every row of its block, this
    // pays w bits + ~8B per spike.
    //
    // Wire (every extent derived from the metadata walk -- the kS4/Bp128
    // convention, no count field a hostile footer can under-state; the block
    // count is echoed in the footer param):
    // per block b (nblk == ceil(n / 128), rows = min(128, n - b*128)):
    //   [min 8B BE]    block minimum (the FOR base; offsets are v - min)
    //   [max 8B BE]    block maximum
    //   [sum 16B BE]   exact block sum (unsigned __int128 as two BE words)
    //   [w u8]         packed width 0..64: REGULAR offsets are < 2^w
    //   [nexc u16 BE]  exception count, == popcount of this block's bitmap
    // then the payloads, blocks in order, each byte-aligned:
    //   [bmp ceil(rows/8) B MSB-first]  bit set = exception row
    //   [packed (rows*w+7)/8 B]  low w bits of (v - min) for ALL rows
    //     (exception rows carry their low bits too -- garbage for value
    //     decode, overwritten by the exception list; keeping the lanes dense
    //     is what lets the bulk decode reuse kBp128's AVX2 unpack kernels)
    //   [exceptions: nexc x 8B BE]  full values, row order
    //
    // Compressed-domain surface: the block min/max brackets prune whole
    // blocks on any CompareOp (zero lane reads), the stored block sums answer
    // a fully-selected block's SUM without decoding (the kBp128 metadata
    // arm), and only boundary blocks pay a lane decode plus a bitmap-aware
    // exception correction (an in-lane match on an exception row's low bits
    // is NOT a value match, so the mask kernel excludes bitmap bits and
    // evaluates exception values separately). Random access is one metadata
    // walk (<= 8 blocks per row group), one lane extraction, and a popcount
    // rank into the exception list. int64 only; NULL cells are raw 0 (the
    // region family convention). ValidateWalk case 66 replays every block:
    // bitmap popcount == nexc, regular offsets < 2^w, exception values exact,
    // and min/max/sum metadata matching the replay -- the entitlement behind
    // the bracket kernels. Not handled by the WASM module (native-only, the
    // post-55 convention; TINYLAMB_NO_NEW_SCHEMES=1 also stops the encoder
    // from emitting it).
    //
    // kDeltaFastPfor (67) fills the one cell this scheme leaves in the
    // (transform x locality x patching) table: the frame-of-reference runs
    // over FIRST DIFFERENCES, not raw values. On a cumulative series (a
    // counter climbing a few units per row, telemetries' default shape) the
    // raw offsets this scheme packs span the block's whole climb while the
    // first differences stay one spike-width wide -- kS4 (55) already
    // transformed, but its width has NO patch, so one huge increment (a
    // stall, a retry burst, an outage gap) re-widens every delta of its
    // 64-row block, and it carries no brackets or sums for the predicate
    // kernels. This pairs the transform with kPfor-style patching AND the
    // kBp128/FastPFOR envelope: block-local delta frames, exceptions as
    // (position bitmap + full delta), block value min/max/sum brackets.
    //
    // Wire (every extent derived from the metadata walk -- the kS4/Bp128/
    // FastPFOR convention, no count field a hostile footer can under-state;
    // the block count is echoed in the footer param):
    // per block b (nblk == ceil(n / 128), rows = min(128, n - b*128),
    // deltas = rows - 1 first differences within the block):
    //   [base 8B BE]   v at the block's first row (the replay seed)
    //   [min 8B BE]    true block value minimum (bracket; base row included)
    //   [max 8B BE]    true block value maximum (bracket)
    //   [sum 16B BE]   exact block sum (unsigned __int128 as two BE words)
    //   [w u8]         packed width 0..64: REGULAR (d - dmin) fit 2^w
    //   [nexc u16 BE]  exception count, == popcount of this block's bitmap
    //   [dmin 8B BE]   block's minimum delta (SIGNED order; stored as its
    //                  uint64 bit pattern -- the unsigned-wrapping subtract
    //                  d - dmin then lands every regular delta in
    //                  [0, max-min], the kS4 convention)
    // then the payloads, blocks in order, each byte-aligned:
    //   [bmp ceil((rows-1)/8) B MSB-first]  bit t set = delta t is an
    //     exception (row t+1's first difference)
    //   [packed ((rows-1)*w+7)/8 B]  (d - dmin) at w bits for ALL deltas
    //     (exception deltas carry low bits too -- garbage for replay,
    //     overwritten by the exception list; dense lanes are what lets the
    //     bulk decode reuse kBp128's AVX2 unpack kernels for the deltas)
    //   [exceptions: nexc x 8B BE]  full delta values, row order
    //
    // Replay: v_0 = base, v_t = v_{t-1} + (exception delta t-1, else
    // dmin + lane), all unsigned-wrapping -- a column visiting both int64
    // extremes round-trips bit for bit (the kS4/D2PFOR convention).
    //
    // Compressed-domain surface: the stored value brackets prune whole
    // blocks on any CompareOp (zero lane reads), the stored block sums
    // answer a fully-selected block's SUM without decoding (the kBp128/
    // FastPFOR metadata arm), and only boundary blocks pay a lane decode
    // plus the sequential in-block replay the delta chain requires. Random
    // access is one metadata walk (<= 8 blocks per row group) plus a <= 127
    // step replay -- the probe tier FastPFOR prices at 2.20. int64 only;
    // NULL cells are raw 0 (the region family convention). ValidateWalk
    // case 67 replays every block: bitmap popcount == nexc, regular
    // offsets < 2^w, and min/max/sum metadata matching the replay -- the
    // entitlement behind the bracket kernels. Not handled by the WASM
    // module (native-only, the post-55 convention; TINYLAMB_NO_NEW_SCHEMES=1
    // also stops the encoder from emitting it).
    kDeltaFastPfor = 35,
  };

  struct Footer {
    uint64_t schema_version{0};
    // Chunk format version (independent of schema_version, which the ALTER
    // layer owns): 1 = original layout, 2 = adds CRC32C integrity fields.
    uint32_t format_version{1};
    // Integrity (format_version >= 2): crc_data covers all bytes before the
    // footer; crc_footer covers every footer byte except itself.
    uint32_t crc_data{0};
    uint32_t crc_footer{0};
    uint32_t row_group_count{0};
    uint16_t column_count{0};
    uint16_t key_column_index{0};
    // LSM generation of the newest input that produced this chunk. Higher
    // generation wins when the same key exists in several artifacts during
    // a read-time merge across memtable + runs + chunks.
    uint64_t generation{0};
    // Per-row-group, per-column offsets (row_group_count * column_count
    // entries). Each offset is the byte position within the chunk data where
    // that column's array begins for that row group. For varchar, the array
    // is length-prefixed per value; for fixed-width, it's dense.
    std::vector<uint32_t> column_offsets;
    // Per-row-group row count (may be < kRowGroupSize for the last group).
    std::vector<uint16_t> row_counts;
    // Zone map: min/max of the key column per row group (int64 keys only).
    // Groups arrive ascending from the merge, so ranges are disjoint and
    // sorted; this enables binary-search row-group pruning for point and
    // range lookups.
    std::vector<int64_t> group_min_keys;
    std::vector<int64_t> group_max_keys;
    // Footer v4 compression catalog: scheme id + one parameter word per
    // (row_group, column) cell. Params: RLE=run count, kForBp/kDeltaFp/kXorFor
    // = bit width, kDict = code count. Region payload starts at the matching
    // column_offsets entry and is self-contained big-endian.
    std::vector<uint8_t> encodings;
    std::vector<uint32_t> params;
    // Footer v5: per-column scalar statistics computed at build time.
    // Enables COUNT/SUM/AVG answers from metadata alone (no region reads).
    // Only int64 columns carry meaningful sums; others store zeros.
    std::vector<uint8_t> col_sum_valid;  // 1 = int64 column (sum meaningful)
    std::vector<uint64_t> col_counts;
    std::vector<int64_t> col_sums;
    // All-column zone maps (v6): min/max for EVERY int64 column per RG.
    std::vector<int64_t> all_zone_mins;
    std::vector<int64_t> all_zone_maxs;
    // Per-(RG, int64 col) bloom filter: one u64 word each.
    std::vector<uint64_t> rg_blooms;
    // Per-(RG, int64 col) HyperLogLog sketch: 64B each.
    std::vector<uint8_t> hll_sketches;  // flat: rg*col*64B
    // Per-RG partial sums for int64 columns: [rg * col_count + col]
    std::vector<int64_t> rg_sums;
    // Hash index for O(1) point lookup on int64 key column.
    uint32_t hash_idx_log2{0};  // table size = 2^log2
    std::vector<int64_t> hash_keys;
    std::vector<uint32_t> hash_rows;
    // Per-(RG,col) null bitmap (v11): one bit per row, 1 = value is null.
    // Stored concatenated for every (RG,col) cell in (RG-major, col-minor)
    // order; each cell uses ceil(rc/8) bytes where rc is that group's row
    // count. Lets the byte-slice/null-aware scan mask nulls without ever
    // materializing them. Absent when null_present is false.
    std::vector<uint8_t> null_bitmaps;
    uint32_t null_uniform_groups{0};
    uint64_t null_uniform_stride{0};
    // Extended column statistics (v12): per-int64-column MIN/MAX / null count
    // / mode (most frequent value) / 16-bin equi-width histogram over
    // [min,max]. Answer COUNT(col), COUNT(col) non-null, MIN/MAX, and (for the
    // mode value) exact equality COUNT/SUM from metadata alone, plus a
    // histogram estimate for range/equality predicates. Non-int64 columns
    // store zero placeholders. Serialized as a new flag-gated footer section
    // AFTER the null bitmaps so earlier readers skip it safely.
    std::vector<int64_t> col_mins;
    std::vector<int64_t> col_maxs;
    std::vector<uint64_t> col_nulls;
    std::vector<int64_t> col_modes;
    std::vector<uint64_t> col_mode_counts;
    // Flat [col * HIST_BINS] histogram bins.
    std::vector<uint64_t> col_hists;
    // Inverted (Roaring-lite) secondary index (v13): per-(row-group, int64
    // column) postings for low-cardinality cells (<= 64 distinct raw values).
    // Each posting lists the sorted row ids holding one value, letting
    // equality / IN / conjunction queries count (and intersect) without
    // decoding the column. Built from raw values, so NULL cells appear under
    // key 0 exactly as the decode path reports them.
    std::vector<InvertedCell> inv_index;
    // Xor8 point pre-filter (v14): per-(row-group, int64 column) fingerprint
    // tables for cells the inverted index skips (non-low-cardinality).
    // Answers "definitely absent" for point predicates so row groups decode
    // nothing; "maybe" (1/256 false positives) falls through to the scan.
    std::vector<XorCell> xor_cells;
    // PGM learned index (v15) over the ascending int64 key column: optimal
    // piecewise-linear segments (ShrinkingCone, error eps) mapping keys to
    // global rows. A compact stand-in for the hash index on NO_HASH_IDX
    // builds, and a probe-saver for range seeks on expensive (delta-coded)
    // key columns. Absent for non-int64 / nullable / unsorted keys.
    uint32_t pgm_eps{0};
    std::vector<PgmSegment> pgm_segments;
    // Total byte size of the footer section (for self-describing read).
    uint32_t footer_size{0};

    // Keep byte-sized flags together; the footer codec uses named fields.
    // ValueType of the key column (serialized as 1 byte). Lets a reader
    // (native or WASM) interpret zone-map bounds without external schema.
    uint8_t key_column_type{0};
    // Whether group_min_keys/group_max_keys are present in the footer.
    bool zone_map_present{false};
    bool col_stats_present{false};
    bool all_zm_present{false};
    bool bloom_present{false};
    bool hll_present{false};
    bool rg_sums_present{false};
    bool hash_idx_present{false};
    bool null_present{false};
    bool null_summary_valid{false};
    bool null_any{false};
    bool ext_stats_present{false};
    bool inv_idx_present{false};
    bool xor_present{false};
    bool pgm_present{false};

    struct ColumnStats {
      uint64_t count;
      int64_t sum;
      // Extended statistics
      int64_t min;
      int64_t max;
      uint64_t null_count;
      // Histogram: equi-width, HIST_BINS bins over [min,max]
      static constexpr int HIST_BINS = 16;
      std::array<uint64_t, HIST_BINS> hist_counts{};
      // Mode (most frequent value among int64 values)
      int64_t mode_value;
      uint64_t mode_count;
      ColumnStats() {
        count = 0;
        sum = 0;
        min = INT64_MAX;
        max = INT64_MIN;
        null_count = 0;
        mode_value = 0;
        mode_count = 0;
        for (uint64_t& hist_count : hist_counts) {
          hist_count = 0;
        }
      }
    };
  };

  // Returns true when RG g may contain values in [lo,hi] for column c.
  // Uses all-column zone maps when available; falls back to fail-safe true.
  // Zone maps cover non-null values only: a cell holding NULLs overlaps any
  // range that contains 0 (NULL decodes as raw 0).
  [[nodiscard]] bool RGOverlapsCol(int32_t g, slot_t col, int64_t lo,
                                   int64_t hi) const;

  // O(1) point lookup via the embedded hash index (if present). Duplicate
  // keys resolve to the FIRST row (builder keeps the earliest occurrence,
  // matching PointLookup's lower-bound semantics). Returns kNotImplemented
  // without an index, kNotExists for a missing key, and kCorruption when a
  // hand-built footer stores a row number past the chunk end.
  [[nodiscard]] Status HashLookup(int64_t key_value,
                                  size_t* row_index_out) const;

  [[nodiscard]] Status ColumnStats(slot_t col_idx, const Schema& sc,
                                   Footer::ColumnStats* out) const;

  // Metadata-only int64 aggregates (single chunk, no cross-run composition).
  // COUNT(col) non-null; equality COUNT (exact for the mode value, histogram
  // estimate otherwise); range COUNT estimate over [lo,hi]. kNotImplemented
  // when the column is not int64 or the v12 extended stats are absent.
  [[nodiscard]] Status CountNonNull(slot_t col_idx, const Schema& sc,
                                    uint64_t* out) const;
  [[nodiscard]] Status CountEqualFromStats(slot_t col_idx, const Schema& sc,
                                           int64_t lit, uint64_t* count_out,
                                           bool* exact_out) const;
  [[nodiscard]] Status CountRangeFromStats(slot_t col_idx, const Schema& sc,
                                           int64_t lo, int64_t hi,
                                           uint64_t* count_out) const;

  // MIN/MAX of an int64 column from the all-column zone maps (metadata
  // only, O(row groups)). Returns kNotExists when no zone coverage.
  [[nodiscard]] Status ColumnMinMax(slot_t col_idx, int64_t* min_out,
                                    int64_t* max_out) const;

  // Null-aware byte-slice comparison reference (scalar). Counts rows in one
  // column region whose decoded value satisfies `op` against `lit`, skipping
  // positions whose bit is set in `null_bmp` (1 bit = null, MSB-first per
  // byte). The WASM scan module implements the SIMD/byte-slice accelerated
  // equivalent of this routine.
  //
  // PRECONDITION: `region`/`param`/`n` must already be validated against the
  // containing chunk (e.g. via ValidateChunkBytes or a RegionStartAt/
  // RegionEndAt gate). This kernel takes no region_end argument, so its
  // per-scheme extent checks are disabled (unlike Int64RegionAt); handing it
  // a hostile footer's raw offsets would read past the buffer.
  enum class CompareOp { kEq, kLe, kLt, kGe, kGt };
  // Compressed-domain predicate fold across supported schemes. Returns
  // kCorrupt when a malformed scheme region cannot be folded safely so
  // callers can fall back to the bounds-checked row path on failure.
  [[nodiscard]] static StatusOr<uint32_t> ByteSliceNullAwareCount(
      const char* region, Scheme s, uint32_t param, uint32_t n,
      const uint8_t* null_bmp, CompareOp op, int64_t lit,
      const char* region_end = nullptr);

  PaxChunk() = default;
  PaxChunk(std::vector<char> data, Footer footer)
      : data_(std::move(data)), footer_(std::move(footer)) {
    BuildRowCountPrefix();
    BuildNullBitmapSummary();
    BuildEfSelectDirs();
    BuildFsstDirs();
  }
  // Construct from a plaintext (scannable) buffer plus its compressed wire
  // form. `is_compressed` records that the chunk is persisted in `compressed`
  // so the compression layer's size win can be reported without changing the
  // scan path (which always operates on plaintext `data_`).
  PaxChunk(std::vector<char> data, Footer footer, std::vector<char> compressed,
           bool is_compressed)
      : data_(std::move(data)),
        compressed_(std::move(compressed)),
        is_compressed_(is_compressed),
        footer_(std::move(footer)) {
    BuildRowCountPrefix();
    BuildNullBitmapSummary();
    BuildEfSelectDirs();
    BuildFsstDirs();
  }
  PaxChunk(const PaxChunk&) = default;
  PaxChunk(PaxChunk&&) = default;
  PaxChunk& operator=(const PaxChunk&) = default;
  PaxChunk& operator=(PaxChunk&&) = default;
  ~PaxChunk() = default;

  [[nodiscard]] const std::vector<char>& Data() const { return data_; }

  // ---- Block-compression layer (item 6) -------------------------------------
  // Lightweight LZ77-style codec over a raw byte region. Compression ratio is
  // secondary to correctness/speed; the decoder is a tight single-pass loop.
  [[nodiscard]] static std::vector<char> CompressRegion(std::string_view in);
  [[nodiscard]] static std::vector<char> DecompressRegion(
      std::string_view in, size_t uncompressed_size);
  // Strict variant for storage use: the stream must decode to EXACTLY
  // uncompressed_size bytes with no trailing garbage, otherwise kCorruption.
  // Unlike DecompressRegion (which stops early and returns partial output),
  // this is fail-closed against truncated, over-long, or hostile streams.
  [[nodiscard]] static StatusOr<std::vector<char>> DecompressRegionExact(
      std::string_view in, size_t uncompressed_size);
  [[nodiscard]] bool IsCompressed() const { return is_compressed_; }
  [[nodiscard]] size_t CompressedSize() const { return compressed_.size(); }
  [[nodiscard]] size_t UncompressedRegionSize() const {
    // Saturate: a default-constructed / footer-less chunk would wrap
    // `0 - 0 - 4` into a ~2^64 "region size" for any caller that trusts
    // it as an allocation bound. Widen footer_size before arithmetic so
    // uint32_t footer_size >= 0xFFFFFFFC cannot wrap in 32-bit addition.
    const size_t footer = footer_.footer_size;
    if (data_.size() <= 4 || data_.size() - 4 <= footer) {
      return 0;
    }
    return data_.size() - footer - 4;
  }
  [[nodiscard]] const Footer& GetFooter() const { return footer_; }
  [[nodiscard]] bool HasValidatedBp128Metadata() const {
    return bp128_metadata_trusted_;
  }
  [[nodiscard]] bool HasValidatedChimp128Metadata() const {
    return chimp128_metadata_trusted_;
  }
  [[nodiscard]] bool HasValidatedAlpRdTansMetadata() const {
    return alp_rd_tans_metadata_trusted_;
  }
  [[nodiscard]] bool HasValidatedPatasMetadata() const {
    return patas_metadata_trusted_;
  }
  [[nodiscard]] bool HasValidatedFastPforMetadata() const {
    return fastpfor_metadata_trusted_;
  }
  [[nodiscard]] bool HasValidatedDeltaFastPforMetadata() const {
    return deltafastpfor_metadata_trusted_;
  }
  // Decode-side acceleration (see BuildEfSelectDirs): the per-cell EF select
  // directory, or nullptr when this cell has none.
  [[nodiscard]] const uint32_t* EfSelectDirAt(size_t off_idx) const {
    if (off_idx + 1 >= ef_sel_off_.size()) {
      return nullptr;
    }
    if (ef_sel_off_[off_idx] == ef_sel_off_[off_idx + 1]) {
      return nullptr;
    }
    return ef_sel_flat_.data() + ef_sel_off_[off_idx];
  }
  [[nodiscard]] FsstDecodeView FsstViewAt(size_t off_idx) const {
    FsstDecodeView view;
    if (fsst_meta_index_.size() < 2 || off_idx > fsst_meta_index_.size() - 2) {
      return view;
    }
    const uint32_t begin = fsst_meta_index_[off_idx];
    const uint32_t end = fsst_meta_index_[off_idx + 1];
    if (begin == end || begin >= fsst_meta_.size()) {
      return view;
    }
    const FsstDecodeMeta& meta = fsst_meta_[begin];
    if (!meta.valid) {
      return view;
    }
    view.meta = &meta;
    if (meta.symbol_count != 0 &&
        static_cast<size_t>(meta.symbol_index) + meta.symbol_count <=
            fsst_symbol_offsets_.size() &&
        static_cast<size_t>(meta.symbol_index) + meta.symbol_count <=
            fsst_symbol_lengths_.size()) {
      view.symbol_offsets = fsst_symbol_offsets_.data() + meta.symbol_index;
      view.symbol_lengths = fsst_symbol_lengths_.data() + meta.symbol_index;
    }
    return view;
  }
  [[nodiscard]] uint64_t Generation() const { return footer_.generation; }
  [[nodiscard]] size_t TotalRowCount() const {
    if (!rg_prefix_.empty()) {
      return static_cast<size_t>(rg_prefix_.back());
    }
    // Bound by row_group_count like every other read path: a hand-built
    // footer with extra row_counts entries would otherwise inflate the
    // total and weaken HashLookup's row-index bounds check.
    const size_t ngroups = footer_.row_counts.size() < footer_.row_group_count
                               ? footer_.row_counts.size()
                               : footer_.row_group_count;
    size_t total = 0;
    for (size_t g = 0; g < ngroups; ++g) {
      total += footer_.row_counts[g];
    }
    return total;
  }
  [[nodiscard]] StatusOr<Row> ReadRow(size_t global_row_index,
                                      const Schema& sc) const;
  Status ReadRowInto(size_t global_row_index, const Schema& sc,
                     Row* row_out) const;
  // Sequential-scan variant of ReadRowInto: `cache` (owned by the reader,
  // e.g. FullScanIterator) holds one row group of decoded varchar values per
  // column, so restart-chain schemes (kFrontCode) decode each entry once per
  // sweep instead of replaying its restart block for every row. On any
  // decode anomaly the cache stays invalid and rows fall back to the
  // per-row decoder (fail closed).
  struct VarcharGroupCache {
    uint32_t group = static_cast<uint32_t>(-1);
    bool valid = false;      // by_col holds the decoded values of `group`
    uint32_t rows_seen = 0;  // rows served for `group` (fill amortization)
    std::array<uint64_t, 16> column_mask{};
    std::vector<uint64_t> wide_column_mask;
    bool projection_active = false;
    std::vector<std::vector<std::string>> by_col;

    // Sequential-scan column cursors: everything the per-row decode loop
    // needs for one row group, resolved once when the reader enters the
    // group (per-row group resolution, data-area clamp, footer bounds and
    // offset arithmetic are all row-group-invariant). Kind semantics mirror
    // the legacy per-row branches exactly; a resolution anomaly leaves
    // seq_ready=false and rows keep taking the legacy path (fail closed).
    struct SeqCol {
      // 0 = unselected (projection): store null; 1 = decoded-int cache hit;
      // 2 = int/double via region decoder; 3 = varchar via region decoder.
      uint8_t kind = 0;
      bool is_double = false;
      // The null test runs per row only when the column's bitmap slice has
      // at least one set byte: an all-zero bitmap is pre-collapsed here so
      // null-free columns skip the test entirely.
      bool has_null_bits = false;
      const uint8_t* null_bits = nullptr;  // column's bitmap base
      const int64_t* vals = nullptr;       // kind 1: immutable decoded cell
      uint32_t span = 0;                   // kind 1: rows available
      const char* region = nullptr;        // kinds 2/3
      const char* region_end = nullptr;    // kinds 2/3
      Scheme scheme{};                     // kinds 2/3
      uint32_t prm = 0;                    // kinds 2/3
      size_t off_idx = 0;                // kinds 2/3: cell index (Ef/Fsst dirs)
      const uint32_t* ef_dir = nullptr;  // kind 2: EF select directory
      FsstDecodeView fsst;               // kind 3: FSST symbol directory
    };
    bool seq_ready = false;  // seq_cols resolved for seq_group
    // Single not-taken branch per row while any deferred fill is still
    // outstanding (varchar group cache and/or the int bulk decode); both
    // share the kVarcharCacheMinRows amortization gate.
    bool seq_fill_pending = false;
    // Iterator-owned bulk decode of kind-2 int/double columns: flipped to
    // kind 1 once per group under the same rows_seen amortization gate as
    // the varchar fill. A column whose bulk decode fails keeps kind 2 and
    // keeps taking Int64AtFast per row (fail closed).
    bool seq_int_filled = false;
    std::vector<std::vector<int64_t>> int_by_col;
    uint32_t seq_group = static_cast<uint32_t>(-1);
    size_t seq_lo = 0;    // global row index of the group's first row
    size_t seq_hi = 0;    // exclusive end (seq_lo + group rows)
    uint16_t seq_rc = 0;  // row_counts of seq_group (Int64AtFast argument)
    std::vector<SeqCol> seq_cols;

    void SelectColumns(std::span<const slot_t> columns) {
      column_mask.fill(0);
      wide_column_mask.clear();
      projection_active = true;
      for (slot_t column : columns) {
        if (column < column_mask.size() * 64U) {
          column_mask[column / 64U] |= uint64_t{1} << (column % 64U);
        } else {
          const size_t word = (column / 64U) - column_mask.size();
          if (word >= wide_column_mask.size()) {
            wide_column_mask.resize(word + 1);
          }
          wide_column_mask[word] |= uint64_t{1} << (column % 64U);
        }
      }
    }

    [[nodiscard]] bool IsColumnSelected(slot_t column) const {
      if (!projection_active) {
        return true;
      }
      const size_t word = column / 64U;
      const uint64_t bit = uint64_t{1} << (column % 64U);
      if (word < column_mask.size()) {
        return (column_mask[word] & bit) != 0;
      }
      const size_t wide_word = word - column_mask.size();
      return wide_word < wide_column_mask.size() &&
             (wide_column_mask[wide_word] & bit) != 0;
    }
  };
  Status ReadRowIntoCached(size_t global_row_index, const Schema& sc,
                           VarcharGroupCache* cache, Row* row_out) const;
  // Three-state point lookup by the key column's int64 value. Returns
  // kSuccess with *row_index_out set to the global row index, or kNotExists.
  // (Merged chunks never contain tombstones, so kDeleted is never returned
  // here.) Duplicate keys resolve to the FIRST row. Hash index first, then
  // zone-map group pruning + binary search; chunks without zone maps fall
  // back to scanning every group. Requires kInt64 key columns; other key
  // types return kNotImplemented. Hand-built footers with corrupt offsets
  // yield kCorruption.
  [[nodiscard]] Status PointLookup(int64_t key_value, const Schema& sc,
                                   size_t* row_index_out) const;
  // Convenience: PointLookup + ReadRow.
  [[nodiscard]] StatusOr<Row> ReadRowByKey(int64_t key_value,
                                           const Schema& sc) const;
  // Lower-bound seek for range scans: smallest global row index whose key
  // column int64 value is >= key_value. kNotExists when every stored key is
  // smaller than key_value (the range is empty). Requires kInt64 keys.
  [[nodiscard]] Status LowerBoundIndex(int64_t key_value, const Schema& sc,
                                       size_t* index_out) const;
  [[nodiscard]] StatusOr<Value> ReadColumnValue(size_t global_row_index,
                                                slot_t col_idx,
                                                const Schema& sc) const;

  // --- Vectorized scan engine (compressed-data processing) ---
  // Decode the entire int64 column of row group `g` into `out` (must hold
  // row_counts[g] entries). Uses block (AVX2 where supported) unpacking for the
  // hot encodings and falls back to the verified single-value decoder
  // otherwise. Throws std::out_of_range for an out-of-range group/column
  // (hand-built footers); empty groups (rc == 0) decode to zero rows.
  void DecodeInt64ColumnRg(slot_t col, uint32_t g, int64_t* out) const;
  [[nodiscard]] Value ReadVarcharCellRg(slot_t col, uint32_t g,
                                        uint32_t local) const;

  // The encoder's per-scheme linear decode cost, normalized to PLAIN = 1.0
  // (the unit the comparison contract defines as "compare one PLAIN int64
  // against one literal"). The same table drives the adaptive encoder's choice
  // and the fragment IR's estimate, so the two can never disagree about what a
  // scheme costs to expand. The cost of a COMPRESSED-DOMAIN kernel (a count
  // that never expands the column) is not in this table: it is priced by the
  // kernel itself, not by the expansion.
  [[nodiscard]] static double SchemeDecodeCost(Scheme s);

  // True when the cell at (row group g, column c, local row index) holds
  // NULL. The null-bitmap section's layout (including the uniform-group
  // compaction) is internal to the chunk; this accessor keeps the offset
  // walk in one place so callers outside the chunk do not have to
  // re-derive it. Returns false for a chunk without nulls and for a
  // hand-built footer whose bitmap section is too short to answer.
  [[nodiscard]] bool IsCellNull(uint32_t g, slot_t c, uint32_t local) const;

  // True when the cell (row group g, column c) contains at least one NULL.
  // The zone maps cover non-null values only, so a cell with nulls
  // overlaps any range that contains 0 (a NULL decodes as raw 0).
  [[nodiscard]] bool CellHasNull(uint32_t g, slot_t c) const;

  // The null bitmap of the cell (row group g, column c): ceil(rows/8)
  // bytes, MSB-first, bit i set = row i of the group is NULL. Nullptr when
  // the cell provably has no nulls.
  //
  // A per-row caller MUST hoist this pointer out of the row loop: the
  // single-cell accessor (IsCellNull) re-derives the bitmap's offset by
  // walking every preceding row group, so calling it per row is
  // O(row_groups) per row -- quadratic over a chunk.
  [[nodiscard]] const uint8_t* CellNullBits(uint32_t g, slot_t c,
                                            bool* truncated = nullptr) const;

  // Build a PAX chunk from a sorted run of rows (ascending by key). The rows
  // are read via the iterator and re-encoded into column-contiguous row
  // groups. Invalid key order or corrupt row payload returns kCorrupt.
  static StatusOr<PaxChunk> BuildFromSortedRun(const SortedRun& run,
                                               const Schema& sc,
                                               bool compress = false);

  // Standalone structural validation of serialized chunk bytes. Performs
  // the full footer walk with overflow-safe arithmetic, sanity gates on
  // every count/index, and (format_version >= 2) CRC32C verification of
  // both the data region and the footer itself. Returns kSuccess or
  // kCorruption; never throws, never reads out of bounds.
  [[nodiscard]] static Status ValidateChunkBytes(
      const std::vector<char>& bytes);

  // Reconstruct a queryable chunk from its self-describing wire image.
  // Structural bounds and both CRCs are verified before any footer field is
  // materialized. This standalone wire decoder is currently exercised by fuzz
  // harnesses; database persistence does not use a separate pack-file path;
  // callers never need to retain an out-of-band Footer alongside the bytes.
  [[nodiscard]] static StatusOr<PaxChunk> Deserialize(std::vector<char> bytes);

  // Fused scan + aggregate over the chunk. Decodes only the columns referenced
  // by `plan` (plus those needed to evaluate its predicates), applies all
  // predicates as a conjoined filter (with per-row-group zone-map pruning), and
  // accumulates the requested aggregate terms directly from decoded int64
  // buffers -- no per-row Row materialization. When the plan has no predicates
  // and a single plain-column term, a metadata fast-path (rg_sums) is used.
  // `parallel` splits row groups across a thread pool; `scan_sweeps` repeats
  // the scan to model steady-state throughput. Returns the sum (as __int128 to
  // accommodate large decimal products) and the matched tuple count.
  // An intermediate outside the signed 128-bit range returns kIsInfinity.
  // The kernel decodes every referenced column as int64; passing `sc` opts
  // into a schema type gate that rejects plans touching a non-int64 (or
  // out-of-range) column with an empty AggResult, instead of decoding
  // foreign bytes as if they were int64. Null `sc` keeps the old
  // caller-knows-best behavior.
  [[nodiscard]] static StatusOr<AggResult> ScanAggregate(
      const PaxChunk& chunk, const AggPlan& plan, bool parallel = false,
      int nthreads = 0, uint32_t scan_sweeps = 1, const Schema* sc = nullptr);
  friend std::ostream& operator<<(std::ostream& o, const PaxChunk& c);

 private:
  Status ReadRowIntoImpl(size_t global_row_index, const Schema& sc,
                         VarcharGroupCache* cache, Row* row_out) const;
  // Resolves the sequential-scan column cursors (VarcharGroupCache::SeqCol)
  // for row group `g`. Returns kSuccess with seq_ready=true, or a failure
  // status (hostile footer) with seq_ready left false; the resolve-failure
  // status propagates to the caller so corrupt chunks fail fast, exactly like
  // the legacy per-row bounds check would on first touch.
  Status ResolveSeqCursors(uint32_t g, const Schema& sc,
                           VarcharGroupCache* cache) const;

  static uint64_t NextInstanceId() noexcept {
    static std::atomic<uint64_t> counter{1};
    return counter.fetch_add(1, std::memory_order_relaxed);
  }

  uint64_t instance_id_{NextInstanceId()};
  std::vector<char> data_;
  // Compressed wire form of the column-data region (empty unless the chunk was
  // built with compression enabled). Kept alongside the plaintext `data_` so
  // the scan path is unchanged while the storage/IO size win is still
  // measurable.
  std::vector<char> compressed_;
  bool is_compressed_{false};
  bool bp128_metadata_trusted_{false};
  bool chimp128_metadata_trusted_{false};
  bool alp_rd_tans_metadata_trusted_{false};
  bool patas_metadata_trusted_{false};
  bool fastpfor_metadata_trusted_{false};
  bool deltafastpfor_metadata_trusted_{false};
  Footer footer_;
  // Cumulative row counts: rg_prefix_[i] = rows before row group i, with
  // rg_prefix_.back() = total row count. Populated once per construction
  // (chunks are immutable afterwards, so no synchronization is needed) and
  // used by the per-row read paths to resolve a global row index in
  // O(log row_group_count) instead of walking every group. Empty when the
  // footer is inconsistent (row_counts shorter than row_group_count): the
  // read paths then report kCorruption exactly as before.
  void BuildRowCountPrefix();
  void BuildNullBitmapSummary();
  // Decode-side select directory for Elias-Fano regions, built once per
  // construction (chunks are immutable afterwards) and never serialized. For
  // every (row group, column) cell encoded kEliasFano it stores the bit
  // position of every 8th set bit of that region's upper bitmap, so the
  // per-row decode jumps straight to the sample instead of re-scanning the
  // bitmap from word 0 on every access (SelectBit was O(bitmap words) per
  // cell and dominated full-scan profiles). Cells without a directory (not
  // Elias-Fano, zero rows, or bounds that cannot be established for a
  // hand-built footer) fall back to the stateless SelectBit.
  void BuildEfSelectDirs();
  void BuildFsstDirs();
  [[nodiscard]] std::span<const int64_t> DecodedIntCell(slot_t col,
                                                        uint32_t group) const;
  // Resolves a global row index to (row group, local index).
  // Returns 0 on success, 1 when the prefix is unavailable (hostile footer),
  // 2 when the row index is past the end of the chunk.
  int ResolveRowGroup(size_t global_row_index, uint32_t* g_out,
                      uint32_t* local_out) const;
  std::vector<uint64_t> rg_prefix_;
  // Per-row-group byte offsets into footer_.null_bitmaps:
  // null_rg_offsets_[g] is the start of row group g's bitmap region. Built
  // once by BuildNullBitmapSummary (chunks are immutable afterwards) so
  // CellNullBits resolves a (group, column) cell in O(1) instead of
  // re-walking every preceding row group on each call. Empty when the
  // footer's bitmap layout cannot be proven consistent; CellNullBits then
  // falls back to the stateless RgColNullBits walk.
  std::vector<uint64_t> null_rg_offsets_;
  // Flat select-sample storage: ef_sel_flat_[ef_sel_off_[i] ..
  // ef_sel_off_[i+1]) holds the samples of cell i (empty span = no
  // directory). Sample j of a cell is the position of its (8j)-th set bit.
  std::vector<uint32_t> ef_sel_off_;
  std::vector<uint32_t> ef_sel_flat_;
  std::vector<uint32_t> fsst_meta_index_;
  std::vector<FsstDecodeMeta> fsst_meta_;
  std::vector<uint32_t> fsst_symbol_offsets_;
  std::vector<uint8_t> fsst_symbol_lengths_;
  struct DecodedCells {
    std::mutex mutex;
    size_t values{0};
    std::unordered_map<size_t, std::vector<int64_t>> cells;
  };
  std::shared_ptr<DecodedCells> decoded_cells_{
      std::make_shared<DecodedCells>()};
};

// Metadata-only range aggregate across multiple chunks whose key ranges are
// pairwise disjoint and fully inside [lo,hi]. Exact SUM(column) + COUNT(*)
// over [lo,hi] from per-chunk stats; returns false (fall back to scan) on any
// overlap or partial boundary. `max_gen` is an MVCC read version: chunks with
// generation > max_gen are invisible (UINT64_MAX = no filter).
bool MetadataRangeAggregate(const std::vector<const PaxChunk*>& chunks,
                            const Schema& sc, int64_t lo, int64_t hi,
                            slot_t col, int64_t* sum_out, uint64_t* count_out,
                            uint64_t max_gen = UINT64_MAX);

// Vectorized, late-materialization column scan over a PAX chunk. Decodes one
// row group at a time into a native int64 buffer and applies `decoded OP lit`
// over that buffer. Uses per-(row-group,column) zone maps to skip row groups
// that cannot contain a match (no decode) and, when the whole group provably
// satisfies the predicate, folds in precomputed partial sums without decoding.
enum class ScanOp { kEq, kLe, kLt, kGe, kGt };

struct ScanResult {
  uint64_t hit_count = 0;
  int64_t hit_sum = 0;  // sum of matching decoded values
};

// `col` is decoded as int64; pass `sc` to gate the call on that column's
// declared type (empty ScanResult on a non-int64 column) instead of
// silently decoding foreign region bytes.
[[nodiscard]] StatusOr<ScanResult> VectorizedScanColumn(
    const PaxChunk& chunk, slot_t col, ScanOp op, int64_t lit,
    bool parallel = false, int nthreads = 0, uint32_t scan_sweeps = 1,
    const Schema* sc = nullptr);

// Compressed-domain IN-list scan: `value IN (lits...)` evaluated once over
// the column. Literals are deduplicated (set semantics — a duplicate entry
// does not double-count a row). Dictionary-family schemes translate the
// literal set into a code pass-table once per cell and scan the packed
// codes once; run-structured schemes fold per run; everything else decodes
// the group once and binary-searches the sorted literals per row. Same
// null-as-0, zone-prune and inverted-index semantics as
// VectorizedScanColumn.
[[nodiscard]] StatusOr<ScanResult> VectorizedScanColumnInList(
    const PaxChunk& chunk, slot_t col, std::span<const int64_t> lits,
    bool parallel = false, int nthreads = 0, const Schema* sc = nullptr);

// Metadata-only aggregate: returns true if the whole-column SUM/COUNT could be
// answered from footer statistics without decoding (int64 columns only).
bool FastColumnSum(const PaxChunk& chunk, slot_t col, int64_t* sum_out,
                   uint64_t* count_out);

// --- Fused compressed-execution aggregate (TPC-H style pushdown) ------------
// A single pass over the chunk that combines multi-column predicates, a
// selection (AND of predicates) and an arithmetic aggregate expression, all
// without materializing rows. Decimal columns are represented as scaled int64
// (see Column::Scale); literals in predicates and the expression output scale
// are supplied by the caller, so all arithmetic stays in the integer domain.
//
// Predicates are ANDed. The aggregate expression is a sum of monomials, each a
// signed coefficient times the product of one or more column values; this is
// enough to express every TPC-H revenue expression, e.g.
//   SUM(l_extendedprice * l_discount)
//       -> one term { coeff=1, cols={ext, disc} }
//   SUM(l_extendedprice * (1 - l_discount))
//       -> two terms { +1, cols={ext} } and { -1, cols={ext, disc} }
struct Predicate {
  slot_t col;
  ScanOp op;
  int64_t lit;  // literal already in the column's scaled integer domain
};

struct AggTerm {
  int64_t coeff = 1;         // signed fixed-point coefficient
  std::vector<slot_t> cols;  // product of these columns' decoded values
};

struct AggPlan {
  std::vector<Predicate> preds;  // ANDed; empty => no filter
  std::vector<AggTerm> terms;    // result = Σ coeff * Π value(cols)
  int out_scale = 0;             // decimal scale of the reported sum
  bool count_only = false;       // COUNT(*) (ignore terms)
};

struct AggResult {
  __extension__ __int128 sum = 0;  // Σ expression, in out_scale units (128-bit:
                                   // TPC-H revenue over SF100 exceeds 64 bits)
  uint64_t count = 0;              // matching rows
};

// Single-column reduction (M3 pushdown): MIN / MAX / COUNT / SUM /
// APPROX_COUNT_DISTINCT over the rows that survive the (optional) predicates.
// Unpredicated COUNT and APPROX_COUNT_DISTINCT use footer metadata. With
// predicates, COUNT evaluates selection masks and APPROX_COUNT_DISTINCT counts
// exact distinct selected values by decoding; MIN/MAX use zone maps when
// unpredicated and fall back
// to a decode over the selected rows otherwise.
enum class AggOp { kSum, kMin, kMax, kCount, kApproxDistinct };

struct ReducePlan {
  AggOp op = AggOp::kCount;
  slot_t col = 0;                // column to reduce
  int64_t coeff = 1;             // multiplier for kSum
  std::vector<Predicate> preds;  // ANDed filter (empty => whole column)
  int out_scale = 0;             // informational (decimal scale of result)
};

struct ReduceResult {
  __extension__ __int128 sum = 0;  // kSum accumulator (128-bit)
  int64_t min_val = 0;             // kMin
  int64_t max_val = 0;             // kMax
  uint64_t count = 0;              // kCount / rows matched
  uint64_t approx_distinct = 0;    // kApproxDistinct (HLL estimate)
  bool valid = false;
};

// Fused filter + single-column reduce with predicate pushdown. Reuses the
// selection-vector machinery: unpredicated COUNT uses row counts and
// unpredicated APPROX_COUNT_DISTINCT reads HLL sketches. Predicates may decode
// for COUNT and require an exact decoded distinct set for
// APPROX_COUNT_DISTINCT. MIN/MAX use zone maps when possible. Every column
// referenced by `plan` (reduce col + predicate cols) is decoded as int64; pass
// `sc` to gate on the declared types and get an invalid ReduceResult on a
// non-int64 column instead of garbage numbers. NOTE: this kernel is SEQUENTIAL
// — the parallel/nthreads parameters are accepted for signature compatibility
// with VectorizedScanColumn / ScanAggregate but currently ignored
// (single-threaded execution).
ReduceResult ReduceColumn(const PaxChunk& chunk, const ReducePlan& plan,
                          bool parallel = false, int nthreads = 0,
                          uint32_t scan_sweeps = 1, const Schema* sc = nullptr);

// HyperLogLog approximate distinct count for an int64 column, combining the
// per-(row-group,column) 64-register sketches stored in the footer. Returns 0
// when no sketch is present.
uint64_t ApproxCountDistinct(const PaxChunk& chunk, slot_t col);

bool Chimp128ColumnCountSum(const PaxChunk& chunk, slot_t col,
                            PaxChunk::CompareOp op, double literal,
                            uint64_t* count_out, double* sum_out,
                            const Schema* sc = nullptr);

bool AlpRdTansColumnCountSum(const PaxChunk& chunk, slot_t col,
                             PaxChunk::CompareOp op, double literal,
                             uint64_t* count_out, double* sum_out,
                             const Schema* sc = nullptr);

bool PatasColumnCountSum(const PaxChunk& chunk, slot_t col,
                         PaxChunk::CompareOp op, double literal,
                         uint64_t* count_out, double* sum_out,
                         const Schema* sc = nullptr);

// Dispatches a DOUBLE predicate count/sum to Chimp128ColumnCountSum,
// AlpRdTansColumnCountSum, or PatasColumnCountSum when the column uses one of
// those schemes. Returns false if none of the column's row groups uses them.
bool TryFastDoubleColumnCountSum(const PaxChunk& chunk, slot_t col,
                                 PaxChunk::CompareOp op, double literal,
                                 uint64_t* count_out, double* sum_out,
                                 const Schema* sc = nullptr);

// Compressed-domain block-metadata count/sum for a single DOUBLE sub-region
// encoded with kChimp128, kAlpRdTans, or kPatas under IEEE-754 range bounds.
// Returns false when the scheme is unsupported or the region is malformed.
bool TryFastDoubleRegionRangeCountSum(const char* region, size_t region_size,
                                      PaxChunk::Scheme scheme, uint32_t param,
                                      uint32_t rows, bool has_lo,
                                      bool lo_inclusive, double lo, bool has_hi,
                                      bool hi_inclusive, double hi,
                                      uint64_t* count_out, double* sum_out);

// Dictionary code histogram over one int64 DICT region: freq[d] counts rows
// with code d, freq[ncodes] counts clamped (corrupt high) codes. Nulls arrive
// as raw 0 codes like the decode path. Returns false when the region is not
// a validated int64 DICT cell (wrong scheme, bad widths, truncated dict).
bool DictCodeHistogram(const char* region, uint32_t n, uint32_t param,
                       const char* region_end, std::vector<uint64_t>* freq_out);

// Decode-free SUM over one int64 DICT region: Σ dict[d]·freq[d] in a single
// code pass (LowCardinality-style). Rejects overflow outside int64_t and
// returns false so callers fall back to the exact decode path.
bool DictColumnSum(const char* region, uint32_t n, uint32_t param,
                   const char* region_end, int64_t* sum_out);

// Order-preserving dictionary (kOpDict) compressed-domain predicate fold.
// Maps `lit OP` to a rank window [lo_code, hi_code) once via binary search
// over the ascending dictionary, then folds the codes inside the window in a
// single unpack pass -- no dictionary evaluation, pass table, or per-row
// decode. `count_out` receives the matching-row count, `sum_out` (nullable)
// the two's-complement sum of the matching raw values. Corrupt high codes
// decode as raw 0 like every reader, so they participate exactly when 0
// satisfies the predicate (decided once per call). Returns false when the
// region is not a validated int64 OP-DICT cell (wrong header, truncated
// dict) so callers can fall back to the generic decode path.
bool OpDictRegionCountSum(const char* region, uint32_t n, uint32_t param,
                          const char* region_end, PaxChunk::CompareOp op,
                          int64_t lit, uint64_t* count_out, int64_t* sum_out);

// Run-length over dictionary codes (kRleDict) compressed-domain predicate
// fold. Evaluates `lit OP` once per dictionary entry into a pass table, then
// folds the RUN stream: each run contributes its length (count) and
// dict[code] * length (sum) without materializing any row. Corrupt high
// codes decode as raw 0 like every reader, so they participate exactly when
// 0 satisfies the predicate (decided once per call); rows past the run walk
// decode as raw 0 too and are folded the same way. Returns false when the
// region is not a validated int64 RLE-DICT cell (wrong header, truncated
// dict/run table) so callers can fall back to the generic decode path.
bool RleDictRegionCountSum(const char* region, uint32_t n, uint32_t param,
                           const char* region_end, PaxChunk::CompareOp op,
                           int64_t lit, uint64_t* count_out, int64_t* sum_out);

bool RleBpRegionCountSum(const char* region, uint32_t n, uint32_t param,
                         const char* region_end, PaxChunk::CompareOp op,
                         int64_t lit, uint64_t* count_out, int64_t* sum_out);

bool RleDeltaRegionCountSum(const char* region, uint32_t n, uint32_t param,
                            const char* region_end, PaxChunk::CompareOp op,
                            int64_t literal, uint64_t* count_out,
                            int64_t* sum_out);

// kRleIdx (scheme 27) compressed-domain predicate fold. The encoder gates on
// NON-DECREASING input, so the run values are sorted and every comparison maps
// to ONE contiguous run window whose endpoints are two bisections over those
// values (EQ is [lower_bound(lit), upper_bound(lit))). No run outside the
// window is touched: `count_out` is the restart-index difference
// row_before(last) - row_before(first), and `sum_out` (nullable) folds
// value*length over the window only. Returns false when the region is not a
// validated int64 RLE-IDX cell (bad run count, hostile restart table).
bool RleIdxRegionCountSum(const char* region, uint32_t n, uint32_t param,
                          const char* region_end, PaxChunk::CompareOp op,
                          int64_t literal, uint64_t* count_out,
                          int64_t* sum_out);

bool Bp128RegionCountSum(const char* region, uint32_t n, uint32_t param,
                         const char* region_end, PaxChunk::CompareOp op,
                         int64_t literal, uint64_t* count_out,
                         int64_t* sum_out);

// Single-key GROUP BY SUM+COUNT over a whole chunk (both columns decoded as
// int64; pass `sc` to gate on declared int64 types, else an empty vector).
// DICT/RLE/CONST group columns intern to accumulators with zero per-row
// hashing or group-value decoding; the sum column folds via its own
// compressed path (CONST multiply, RLE run walk, DICT code lookup) and only
// falls back to a full decode for other schemes. Null group keys participate
// as raw 0, matching the WASM pax_groupby_sum pushdown and the ReduceColumn
// compressed paths. Entries are returned in first-seen group order.
struct GroupByEntry {
  int64_t key = 0;
  int64_t sum = 0;     // Σ non-NULL sum-col values
  uint64_t count = 0;  // rows in the group with a non-NULL summand; a group
                       // seen only through NULL summands reports count == 0,
                       // the consumer's "SUM is NULL" flag
};

// A group total that leaves int64 returns "integer overflow in SUM"
// (kIsInfinity), matching the row-level aggregate path.
StatusOr<std::vector<GroupByEntry>> GroupBySumColumn(
    const PaxChunk& chunk, slot_t group_col, slot_t sum_col,
    const Schema* sc = nullptr);

// One entry of an N-key GROUP BY: the group key (one value per group
// column), the sum over non-NULL summands, and the count of rows that
// contributed one (count == 0 is the "SUM is NULL" contract).
struct GroupByEntryN {
  std::vector<int64_t> key;
  int64_t sum = 0;
  uint64_t count = 0;
};

// GROUP BY SUM over N key columns (N >= 1). The one-key form above is the
// specialized kernel with the per-scheme folding (DICT interning, RLE run
// folding, CONST in O(1)); this form composes the group columns into a
// composite key and accumulates through a hash table, so it works for any
// number of columns.
//
// The group columns are decoded with the per-scheme decoder (the same one
// the vectorized scan uses), so a DICT or RLE group column costs one code
// expansion per row. The SUM column is decoded the same way: a CONST sum
// column therefore materializes one value per row instead of folding in
// O(1) -- correct, and the price is documented rather than hidden.
//
// The group key values are the raw int64 values (a NULL cell participates
// as raw 0, matching the decode path and the WASM pushdown). Entries are
// returned in first-seen group order. A group total that leaves int64 returns
// "integer overflow in SUM" (kIsInfinity), matching the row-level aggregate
// path. Invalid arguments or corrupt row groups return Status;
// no partial aggregate is returned on failure.
StatusOr<std::vector<GroupByEntryN>> GroupBySumColumns(
    const PaxChunk& chunk, const std::vector<slot_t>& group_cols,
    slot_t sum_col, const Schema* sc = nullptr);

// ---- Varchar predicate pushdown ------------------------------------------
// Binary (byte-wise) predicate evaluation over one VARCHAR column without
// materializing rows. NULL cells decode as the EMPTY string (the encoder
// stores raw "" and the footer null bitmap marks them), so they participate
// in comparisons exactly like the ReadColumnValue/ReadRow decode path.
// Comparisons are std::string_view (unsigned-byte lexicographic); nothing
// locale-dependent ever enters the decision.
// The string comparison operators. kPrefix is "the value starts with the
// needle" (the needle must be a byte prefix of the value; the value may be
// longer). It is NOT the same as the range [needle, needle\0): a value
// whose byte after the prefix is 0x00 is a prefix match but falls outside
// that half-open range.
enum class StrScanOp { kEq, kNe, kLt, kLe, kGt, kGe, kPrefix };

// Rows in `chunk` whose decoded varchar value in `col` satisfies
// `value OP needle`. Non-varchar columns (when `sc` gates) and out-of-range
// or hostile footers yield 0 rather than throwing.
uint64_t VarcharFilterCount(const PaxChunk& chunk, slot_t col, StrScanOp op,
                            std::string_view needle,
                            const Schema* sc = nullptr);

// Rows whose value lies in [lo, hi) — either side may be nullopt (unbounded).
// Half-open composes cleanly across adjacent range partitions without
// boundary-overlap traps. (Use VarcharFilterCount with StrScanOp::kPrefix for
// prefix queries rather than encoding them as a half-open range.)
uint64_t VarcharRangeCount(const PaxChunk& chunk, slot_t col,
                           std::optional<std::string_view> lo,
                           std::optional<std::string_view> hi,
                           const Schema* sc = nullptr);

// Lookup helpers over the in-memory footer (nullptr when absent).
const InvertedCell* FindInvertedCell(const PaxChunk::Footer& f, uint32_t g,
                                     slot_t c);
const InvertedPosting* FindInvertedPosting(const InvertedCell& cell,
                                           int64_t value);

// Decode-free counts from the inverted index. Each returns false (no output)
// when any row group lacks the indexed cell, so callers fall back to a scan;
// a present-but-empty posting match counts 0 (still true). Values are raw
// (NULL cells match key 0), matching the decode path and the WASM pushdown.
// InvertedInCount uses BAG semantics for `values` (mirroring repeated OR
// terms and the WASM kernel): a duplicated list entry counts its rows
// again; dedupe the list when SET semantics are wanted.
bool InvertedEqCount(const PaxChunk& chunk, slot_t col, int64_t value,
                     uint64_t* count_out);
bool InvertedInCount(const PaxChunk& chunk, slot_t col, const int64_t* values,
                     size_t nvalues, uint64_t* count_out);
bool InvertedAndCount(const PaxChunk& chunk, slot_t col_a, int64_t val_a,
                      slot_t col_b, int64_t val_b, uint64_t* count_out);

// Xor8 cell lookup (nullptr when the cell was not built) and membership test.
// Raw values (NULL cells as 0), matching the decode path. Member keys never
// report absent; non-members report present with probability ~1/256.
const XorCell* FindXorCell(const PaxChunk::Footer& f, uint32_t g, slot_t c);
bool XorCellMayContain(const XorCell& cell, int64_t value);

// Row-group pass mask for a point predicate: bit g set when group g may hold
// `value` in column `col` (missing cells pass safe). Lets hosts prune row
// groups before materializing anything.
std::vector<uint64_t> XorRgMask(const PaxChunk& chunk, slot_t col,
                                int64_t value);

// PGM prediction: model-estimated global row for `key` (floor, clamped to
// [0, total)). Within eps+1 rows of the true lower bound on well-formed
// chunks. Returns total (past-the-end) when the model is absent.
uint64_t PgmPredict(const PaxChunk::Footer& f, int64_t key, uint64_t total);

// Top-K entry: a qualifying (value, global row index) pair. ORDER BY col
// LIMIT k without materializing the column: row groups whose zone-map range
// cannot improve the current threshold are skipped unread (block-max
// pruning); the rest decode once into a bounded heap.
struct TopKEntry {
  int64_t value = 0;
  uint64_t row = 0;
};

// Whole-chunk Top-K over one int64 column (no predicates). `descending` picks
// the k largest (ORDER BY col DESC LIMIT k), otherwise the k smallest.
// Ties break by smaller global row index (stable, deterministic across
// runtimes). NULL cells participate as raw 0 like the decode path. Returns at
// most k entries sorted by (value, row) in the requested direction; fewer
// when the chunk holds fewer rows. Empty for out-of-range / non-int64
// (with `sc`) columns.
std::vector<TopKEntry> TopKColumn(const PaxChunk& chunk, slot_t col, size_t k,
                                  bool descending, const Schema* sc = nullptr,
                                  bool* ok_out = nullptr);
// Bit-packed per-row predicate result over a single row group. Bit i set means
// "row i passes every predicate". The scan path uses it to materialize
// aggregate columns only for the selected rows (late materialization), and the
// WASM pushdown surface can build/consume the same representation.
struct PaxSelectionVector {
  std::vector<uint64_t> bits;  // (row_count + 63) / 64 words, row-major
  uint64_t count = 0;          // number of set bits
};

// The ROW-EXTRACTION surface of the varchar predicates: the same predicate,
// answered as a selection mask over the chunk's rows instead of a count.
//
// The count kernels stay in the compressed domain (a Front-Code sorted
// region answers a range COUNT with two binary searches and never
// materializes a string). The selection path has to NAME the rows, so it
// enumerates them: the Front-Code sorted region still answers in the
// compressed domain (the matching rows are the contiguous index range the
// two binary searches bracket), and the other schemes walk the region's
// values.
//
// The mask is over the CHUNK's rows (row groups in order), the same space
// `ReadColumnValue` and `ReadRow` index. A NULL cell decodes as the EMPTY
// string, exactly like the count path, so it participates in the
// comparisons the same way.
[[nodiscard]] PaxSelectionVector VarcharFilterSelection(
    const PaxChunk& chunk, slot_t col, StrScanOp op, std::string_view needle,
    const Schema* sc = nullptr);

[[nodiscard]] PaxSelectionVector VarcharRangeSelection(
    const PaxChunk& chunk, slot_t col, std::optional<std::string_view> lo,
    std::optional<std::string_view> hi, const Schema* sc = nullptr);

// The row indices a selection marks, in ascending order. The extraction
// step of the "filter then project" pipeline: the mask is the compressed
// form, this is the row list.
[[nodiscard]] std::vector<uint32_t> SelectionRows(const PaxSelectionVector& sv);

// Fuse `preds` into a single selection bitmask over row group `g`. When
// `all_inside` is true (the caller has proven via zone maps that the whole
// group satisfies every predicate) or `preds` is empty, every row is selected
// without decoding any column.
PaxSelectionVector BuildSelectionVector(const PaxChunk& chunk,
                                        const std::vector<Predicate>& preds,
                                        uint32_t g, bool all_inside = false);

// Block-level LSTable-native 68-scheme adaptive column encoding/decoding.
// Splits arbitrary-sized column blocks into <= PaxChunk::kRowGroupSize (1024)
// sub-regions and invokes PaxChunk's full adaptive codec selector (all 68
// PaxChunk::Scheme codecs for INT64/DATE, DOUBLE, and VARCHAR). Used by both
// persistent `.tlcs` files (`TlcsColumnEncoding::kPaxNative*`) and in-memory
// `LSTableStore` blocks.
struct PaxNativeSubRegion {
  PaxChunk::Scheme scheme{PaxChunk::Scheme::kPlain};
  uint32_t param{0};
  uint32_t row_count{0};
  std::vector<char> bytes;
};

struct PaxNativeBlock {
  ValueType type{ValueType::kNull};
  uint32_t total_rows{0};
  std::vector<PaxNativeSubRegion> subs;

  [[nodiscard]] size_t EncodedBytes() const noexcept {
    size_t total = 0;
    for (const auto& s : subs) {
      total += s.bytes.size();
    }
    return total;
  }

  [[nodiscard]] PaxChunk::Scheme DominantScheme() const noexcept {
    return subs.empty() ? PaxChunk::Scheme::kPlain : subs.front().scheme;
  }
};

inline constexpr size_t kPaxSchemeCount =
    static_cast<size_t>(PaxChunk::Scheme::kDeltaFastPfor) + 1;

// Per-column sampled adaptive scheme cache (BtrBlocks-style): block 0 and every
// kProbeInterval sub-regions run full 36-scheme adaptive selection;
// intermediate sub-regions try the column's winning scheme directly (1 codec
// instead of ~45), falling back to full adaptive selection if infeasible or if
// size regresses.
struct PaxColumnSchemeHint {
  bool valid{false};
  PaxChunk::Scheme scheme{PaxChunk::Scheme::kPlain};
  uint32_t blocks_since_probe{0};
};

[[nodiscard]] PaxNativeBlock EncodePaxNativeNumericBlock(
    ValueType type, bool is_unsigned, std::span<const int64_t> values,
    std::span<const uint8_t> nulls, PaxColumnSchemeHint* hint = nullptr);

[[nodiscard]] PaxNativeBlock EncodePaxNativeVarcharBlock(
    std::span<const uint8_t> bytes, std::span<const uint32_t> ends,
    std::span<const uint8_t> nulls, uint32_t n,
    PaxColumnSchemeHint* hint = nullptr);

[[nodiscard]] bool SerializePaxNativeBlock(const PaxNativeBlock& block,
                                           std::vector<uint8_t>* out);

[[nodiscard]] bool DeserializePaxNativeBlock(std::span<const uint8_t> raw,
                                             PaxNativeBlock* out);

[[nodiscard]] bool DecodePaxNativeNumericBlock(const PaxNativeBlock& block,
                                               uint32_t expected_rows,
                                               int64_t* dst);

[[nodiscard]] bool DecodePaxNativeNumericBytes(std::span<const uint8_t> raw,
                                               uint32_t expected_rows,
                                               int64_t* dst);

// Sparse O(|rows|) compressed-domain gather over serialized `kPaxNativeNumeric`
// bytes for sorted ascending row indices `rows`. Skips unhit sub-regions
// without reading their payload and uses O(1) random access for random-access
// schemes (kAlp, kBitWeave, kForBp, kDict, kOpDict, kConst, kArith, kLane,
// kRleBp, kPlain, etc.), falling back to single-subregion decode only for dense
// hits or sequential-only schemes.
[[nodiscard]] bool GatherPaxNativeNumericBytes(
    std::span<const uint8_t> raw, uint32_t expected_rows,
    std::span<const uint32_t> rows, int64_t* dst,
    uint64_t* point_rows_out = nullptr, uint64_t* block_rows_out = nullptr);

[[nodiscard]] bool DecodePaxNativeVarcharBlock(const PaxNativeBlock& block,
                                               const uint8_t* nulls,
                                               uint32_t expected_rows,
                                               std::vector<uint8_t>* bytes_out,
                                               std::vector<uint32_t>* ends_out,
                                               bool lengths_only = false);

[[nodiscard]] bool DecodePaxNativeVarcharBytes(
    std::span<const uint8_t> raw, const uint8_t* nulls, uint32_t expected_rows,
    std::vector<uint8_t>* bytes_out, std::vector<uint32_t>* ends_out,
    bool lengths_only = false, std::span<const uint32_t> selected_rows = {},
    bool* selected_rows_applied = nullptr);

// Direct single-subregion decoders used by PaxCompressedJit for universal
// 68-scheme compressed-domain execution (both PaxChunk and PaxNativeBlock).
// Returns true when `scheme` supports O(1) random-access point lookup without
// sequentially decoding the full sub-region.
[[nodiscard]] bool IsPaxSchemeFastRandomAccess(
    PaxChunk::Scheme scheme) noexcept;

// Sub-region-aware sparse gather gate: inspects inner format metadata (such as
// ALP's inner backend and exception count) in addition to `scheme` and
// selectivity (`alive` / `n`).
[[nodiscard]] bool IsPaxSubRegionFastRandomAccess(const char* region,
                                                  size_t region_len,
                                                  PaxChunk::Scheme scheme,
                                                  uint32_t n,
                                                  uint32_t alive) noexcept;

// Gathers `row_indices` (local row indices in [0, n)) from a single numeric
// sub-region into `dst[0..row_indices.size()-1]` using point lookup. Returns
// false when `scheme` is not fast random-access or the region is malformed.
[[nodiscard]] bool GatherPaxSubRegionNumeric(
    const char* region, size_t region_len, PaxChunk::Scheme scheme,
    uint32_t param, uint32_t n, std::span<const uint32_t> row_indices,
    int64_t* dst);

[[nodiscard]] bool DecodePaxSubRegionNumeric(const char* region,
                                             size_t region_len,
                                             PaxChunk::Scheme scheme,
                                             uint32_t param, uint32_t n,
                                             int64_t* dst);

// Matches a VARCHAR sub-region against `needles` and writes the resulting row
// bitmask into `mask_words`. When `decompressed_bytes_out != nullptr`, writes
// the decoded string payload length in bytes (excluding the temporary `ends`
// offset array).
[[nodiscard]] bool MatchPaxSubRegionVarcharIn(
    const char* region, size_t region_len, PaxChunk::Scheme scheme,
    uint32_t param, uint32_t n, const std::string* needles, size_t num_needles,
    bool and_mode, uint64_t* mask_words, uint32_t* alive_out,
    uint64_t* decompressed_bytes_out = nullptr);

[[nodiscard]] std::array<uint64_t, kPaxSchemeCount>
GetPaxNativeSchemeHistogram() noexcept;

void ResetPaxNativeSchemeHistogram() noexcept;

}  // namespace tinylamb

#endif  // TINYLAMB_PAX_CHUNK_HPP
