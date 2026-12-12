/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <map>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/endian.hpp"
#include "expression/pax_jit.hpp"
#include "table/pax_chunk/pax_chunk.hpp"
#include "table/sorted_run/sorted_run.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace {

using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;
using tinylamb::AggPlan;
using tinylamb::AggTerm;
using tinylamb::Column;
using tinylamb::ColumnName;
using tinylamb::Constraint;
using tinylamb::PaxChunk;
using tinylamb::PaxCompressedJit;
using tinylamb::PaxIntRangePred;
using tinylamb::PaxJitQ1Group;
using tinylamb::PaxVarcharInPred;
using tinylamb::Row;
using tinylamb::ScanOp;
using tinylamb::Schema;
using tinylamb::slot_t;
using tinylamb::SortedRun;
using tinylamb::StrScanOp;
using tinylamb::Value;
using tinylamb::ValueType;

const char* SchemeName(PaxChunk::Scheme s) {
  switch (s) {
    case PaxChunk::Scheme::kPlain:
      return "Plain";
    case PaxChunk::Scheme::kConst:
      return "Const";
    case PaxChunk::Scheme::kRle:
      return "Rle";
    case PaxChunk::Scheme::kForBp:
      return "ForBp";
    case PaxChunk::Scheme::kDict:
      return "Dict";
    case PaxChunk::Scheme::kDeltaFp:
      return "DeltaFp";
    case PaxChunk::Scheme::kBitmap:
      return "Bitmap";
    case PaxChunk::Scheme::kXorFor:
      return "XorFor";
    case PaxChunk::Scheme::kBitWeave:
      return "BitWeave";
    case PaxChunk::Scheme::kEliasFano:
      return "EliasFano";
    case PaxChunk::Scheme::kWavelet:
      return "Wavelet";
    case PaxChunk::Scheme::kDeltaFor:
      return "DeltaFor";
    case PaxChunk::Scheme::kDeltaBitweave:
      return "DeltaBitweave";
    case PaxChunk::Scheme::kByteSlice:
      return "ByteSlice";
    case PaxChunk::Scheme::kGorilla:
      return "Gorilla";
    case PaxChunk::Scheme::kFsst:
      return "Fsst";
    case PaxChunk::Scheme::kPfor:
      return "Pfor";
    case PaxChunk::Scheme::kDdRice:
      return "DdRice";
    case PaxChunk::Scheme::kChimp:
      return "Chimp";
    case PaxChunk::Scheme::kDeltaVarint:
      return "DeltaVarint";
    case PaxChunk::Scheme::kAlp:
      return "Alp";
    case PaxChunk::Scheme::kFrontCode:
      return "FrontCode";
    case PaxChunk::Scheme::kOpDict:
      return "OpDict";
    case PaxChunk::Scheme::kRleDict:
      return "RleDict";
    case PaxChunk::Scheme::kFreq:
      return "Freq";
    case PaxChunk::Scheme::kRleX:
      return "RleX";
    case PaxChunk::Scheme::kDictX:
      return "DictX";
    case PaxChunk::Scheme::kArith:
      return "Arith";
    case PaxChunk::Scheme::kSparse:
      return "Sparse";
    case PaxChunk::Scheme::kAnsFor:
      return "AnsFor";
    case PaxChunk::Scheme::kOpRle:
      return "OpRle";
    case PaxChunk::Scheme::kXorForC:
      return "XorForC";
    case PaxChunk::Scheme::kGorillaC:
      return "GorillaC";
    case PaxChunk::Scheme::kChimpC:
      return "ChimpC";
    case PaxChunk::Scheme::kPBitS:
      return "PBitS";
    case PaxChunk::Scheme::kInterp:
      return "Interp";
    case PaxChunk::Scheme::kRleBp:
      return "RleBp";
    case PaxChunk::Scheme::kDeltaPfor:
      return "DeltaPfor";
    case PaxChunk::Scheme::kWaveletR:
      return "WaveletR";
    case PaxChunk::Scheme::kQpp:
      return "Qpp";
    case PaxChunk::Scheme::kBp128:
      return "Bp128";
    case PaxChunk::Scheme::kRle8:
      return "Rle8";
    case PaxChunk::Scheme::kRleDelta:
      return "RleDelta";
    case PaxChunk::Scheme::kChimp128:
      return "Chimp128";
    case PaxChunk::Scheme::kAlpRdTans:
      return "AlpRdTans";
    case PaxChunk::Scheme::kPatas:
      return "Patas";
    case PaxChunk::Scheme::kWah:
      return "Wah";
    case PaxChunk::Scheme::kPla:
      return "Pla";
    case PaxChunk::Scheme::kSimple8b:
      return "Simple8b";
    case PaxChunk::Scheme::kRleIdx:
      return "RleIdx";
    case PaxChunk::Scheme::kStreamVByte:
      return "StreamVByte";
    case PaxChunk::Scheme::kHuffDict:
      return "HuffDict";
    case PaxChunk::Scheme::kD2Pfor:
      return "D2Pfor";
    case PaxChunk::Scheme::kSimdFor:
      return "SimdFor";
    case PaxChunk::Scheme::kDeltaSimd:
      return "DeltaSimd";
    case PaxChunk::Scheme::kS4:
      return "S4";
    case PaxChunk::Scheme::kTopk:
      return "Topk";
    case PaxChunk::Scheme::kSfor:
      return "Sfor";
    case PaxChunk::Scheme::kMod:
      return "Mod";
    case PaxChunk::Scheme::kTileDict:
      return "TileDict";
    case PaxChunk::Scheme::kExpFor:
      return "ExpFor";
    case PaxChunk::Scheme::kSortDict:
      return "SortDict";
    case PaxChunk::Scheme::kLane:
      return "Lane";
    case PaxChunk::Scheme::kPostings:
      return "Postings";
    case PaxChunk::Scheme::kTemplate:
      return "Template";
    case PaxChunk::Scheme::kDStream:
      return "DStream";
    case PaxChunk::Scheme::kFastPfor:
      return "FastPfor";
    case PaxChunk::Scheme::kDeltaFastPfor:
      return "DeltaFastPfor";
  }
  return "Unknown";
}

enum class FieldKind : uint8_t { kInteger, kScaled2, kString, kDate };

struct ColSpec {
  const char* name;
  FieldKind kind;
  bool is_pk{false};
};

struct TableSpec {
  const char* name;
  std::vector<ColSpec> cols;
};

int64_t ParseInt64(std::string_view sv) {
  if (sv.empty()) {
    throw std::runtime_error("empty INT64 field in .tbl input");
  }
  int64_t v = 0;
  const auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), v);
  if (ec != std::errc{} || ptr != sv.data() + sv.size()) {
    throw std::runtime_error("invalid INT64 field in .tbl input: '" +
                             std::string(sv) + "'");
  }
  return v;
}

int64_t ParseScaled2(std::string_view sv) {
  const std::string_view orig = sv;
  bool neg = false;
  if (!sv.empty() && sv.front() == '-') {
    neg = true;
    sv.remove_prefix(1);
  }
  if (sv.empty()) {
    throw std::runtime_error("empty scaled decimal field in .tbl input");
  }
  int64_t whole = 0;
  int64_t frac = 0;
  const size_t dot = sv.find('.');
  const std::string_view whole_sv =
      dot == std::string_view::npos ? sv : sv.substr(0, dot);
  if (whole_sv.empty()) {
    throw std::runtime_error("invalid scaled decimal field in .tbl input: '" +
                             std::string(orig) + "'");
  }
  const auto [wptr, wec] = std::from_chars(
      whole_sv.data(), whole_sv.data() + whole_sv.size(), whole);
  if (wec != std::errc{} || wptr != whole_sv.data() + whole_sv.size() ||
      whole < 0) {
    throw std::runtime_error("invalid scaled decimal field in .tbl input: '" +
                             std::string(orig) + "'");
  }
  if (dot != std::string_view::npos) {
    const std::string_view f = sv.substr(dot + 1);
    if (f.empty() || f.size() > 2) {
      throw std::runtime_error(
          "invalid scaled decimal fraction in .tbl input: '" +
          std::string(orig) + "'");
    }
    for (const char ch : f) {
      if (ch < '0' || ch > '9') {
        throw std::runtime_error(
            "invalid scaled decimal fraction in .tbl input: '" +
            std::string(orig) + "'");
      }
    }
    if (f.size() == 1) {
      frac = int64_t{f[0] - '0'} * 10;
    } else {
      frac = (int64_t{f[0] - '0'} * 10) + int64_t{f[1] - '0'};
    }
  }
  const int64_t res = (whole * 100) + frac;
  return neg ? -res : res;
}

int64_t ParseDateDays(std::string_view sv) {
  return Value::Date(sv).value.int_value;
}

Schema BuildSchema(const TableSpec& spec) {
  std::vector<Column> cols;
  cols.reserve(spec.cols.size());
  uint16_t pk = 0;
  for (size_t i = 0; i < spec.cols.size(); ++i) {
    const ValueType vt = spec.cols[i].kind == FieldKind::kString
                             ? ValueType::kVarChar
                             : ValueType::kInt64;
    if (spec.cols[i].is_pk) {
      pk = static_cast<uint16_t>(i);
      cols.emplace_back(ColumnName(spec.cols[i].name), vt,
                        Constraint(Constraint::kPrimaryKey));
    } else {
      cols.emplace_back(ColumnName(spec.cols[i].name), vt);
    }
  }
  return {spec.name, std::move(cols), pk, 1};
}

struct LoadedTable {
  std::string name;
  Schema schema;
  PaxChunk chunk;
  size_t raw_bytes{0};
  double encode_ms{0.0};
  bool from_cache{false};
  // Uncompressed columnar copy for raw-array baseline comparison.
  std::vector<std::vector<int64_t>> raw_ints;
  std::vector<std::vector<std::string>> raw_strs;
};

std::string ComputePaxCacheKey(const fs::path& tbl_path,
                               const TableSpec& spec) {
  uint64_t h = 14695981039346656037ULL;
  auto mix_bytes = [&](const void* data, size_t len) {
    const auto* p = static_cast<const unsigned char*>(data);
    for (size_t i = 0; i < len; ++i) {
      h ^= p[i];
      h *= 1099511628211ULL;
    }
  };
  auto mix_str = [&](std::string_view s) {
    const uint64_t len = s.size();
    mix_bytes(&len, sizeof(len));
    mix_bytes(s.data(), s.size());
  };
  std::error_code ec;
  const fs::path abs_path = fs::weakly_canonical(tbl_path, ec);
  mix_str("pax-cache-v1");
  mix_str((ec ? tbl_path : abs_path).string());
  const uint64_t file_size = fs::file_size(tbl_path, ec);
  mix_bytes(&file_size, sizeof(file_size));
  const auto mtime =
      fs::last_write_time(tbl_path, ec).time_since_epoch().count();
  mix_bytes(&mtime, sizeof(mtime));
  mix_str(spec.name);
  for (const ColSpec& col : spec.cols) {
    mix_str(col.name);
    const auto kind = static_cast<uint8_t>(col.kind);
    const uint8_t is_pk = col.is_pk ? 1 : 0;
    mix_bytes(&kind, sizeof(kind));
    mix_bytes(&is_pk, sizeof(is_pk));
  }
  std::ostringstream oss;
  oss << std::hex << std::setfill('0') << std::setw(16) << h;
  return oss.str();
}

LoadedTable LoadAndEncodeTable(const fs::path& tbl_path, const TableSpec& spec,
                               const fs::path& cache_dir, bool rebuild) {
  Schema sc = BuildSchema(spec);
  std::ifstream ifs(tbl_path);
  if (!ifs) {
    throw std::runtime_error("cannot open " + tbl_path.string());
  }

  LoadedTable out;
  out.name = spec.name;
  out.schema = sc;
  out.raw_ints.resize(spec.cols.size());
  out.raw_strs.resize(spec.cols.size());

  const fs::path cache_file =
      cache_dir / (std::string(spec.name) + "." +
                   ComputePaxCacheKey(tbl_path, spec) + ".pax");
  bool use_cache = !rebuild && fs::is_regular_file(cache_file);

  std::vector<char> blob;
  std::vector<SortedRun::Entry> index;
  std::vector<Value> vals;
  vals.reserve(spec.cols.size());
  std::vector<char> row_buf;
  if (!use_cache) {
    blob.reserve(size_t{64} * 1024 * 1024);
  }

  std::string line;
  size_t line_no = 0;
  size_t loaded_rows = 0;
  size_t raw_bytes = 0;
  while (std::getline(ifs, line)) {
    ++line_no;
    if (!line.empty() && line.back() == '\r') {
      line.pop_back();
    }
    if (line.empty()) {
      continue;
    }
    if (!use_cache) {
      vals.clear();
    }
    size_t pos = 0;
    for (size_t c = 0; c < spec.cols.size(); ++c) {
      const size_t sep = line.find('|', pos);
      if (sep == std::string_view::npos && c + 1 < spec.cols.size()) {
        throw std::runtime_error("truncated line " + std::to_string(line_no) +
                                 " in " + tbl_path.string() + ": expected " +
                                 std::to_string(spec.cols.size()) +
                                 " columns, got " + std::to_string(c + 1));
      }
      const std::string_view field =
          sep == std::string_view::npos
              ? std::string_view(line).substr(pos)
              : std::string_view(line).substr(pos, sep - pos);
      pos = sep == std::string_view::npos ? line.size() : sep + 1;
      switch (spec.cols[c].kind) {
        case FieldKind::kInteger: {
          const int64_t v = ParseInt64(field);
          out.raw_ints[c].push_back(v);
          if (!use_cache) {
            vals.emplace_back(v);
          }
          raw_bytes += 8;
          break;
        }
        case FieldKind::kScaled2: {
          const int64_t v = ParseScaled2(field);
          out.raw_ints[c].push_back(v);
          if (!use_cache) {
            vals.emplace_back(v);
          }
          raw_bytes += 8;
          break;
        }
        case FieldKind::kDate: {
          const int64_t v = ParseDateDays(field);
          out.raw_ints[c].push_back(v);
          if (!use_cache) {
            vals.emplace_back(v);
          }
          raw_bytes += 8;
          break;
        }
        case FieldKind::kString: {
          std::string s(field);
          out.raw_strs[c].push_back(s);
          if (!use_cache) {
            vals.emplace_back(std::move(s));
          }
          raw_bytes += 4 + field.size();
          break;
        }
      }
    }
    ++loaded_rows;
    if (!use_cache) {
      Row row(vals);
      const std::string key = row.EncodeKeyMemcomparableFormat(sc);
      const auto key_off = static_cast<uint32_t>(blob.size());
      const uint32_t be_len = htobe32(static_cast<uint32_t>(key.size()));
      const size_t old_sz = blob.size();
      blob.resize(old_sz + sizeof(be_len) + key.size());
      std::memcpy(blob.data() + old_sz, &be_len, sizeof(be_len));
      std::memcpy(blob.data() + old_sz + sizeof(be_len), key.data(),
                  key.size());

      const auto row_off = static_cast<uint32_t>(blob.size());
      row_buf.resize(row.Size());
      row.Serialize(row_buf.data());
      blob.insert(blob.end(), row_buf.begin(), row_buf.end());
      index.emplace_back(key_off, row_off, false);
    }
  }
  out.raw_bytes = raw_bytes;

  if (use_cache) {
    const auto t0 = Clock::now();
    std::ifstream cf(cache_file, std::ios::binary | std::ios::ate);
    const auto sz = cf.tellg();
    cf.seekg(0);
    std::vector<char> bytes(static_cast<size_t>(sz));
    cf.read(bytes.data(), sz);
    auto chunk_or = PaxChunk::Deserialize(std::move(bytes));
    if (!chunk_or.HasValue()) {
      throw std::runtime_error("PaxChunk::Deserialize failed for " +
                               cache_file.string());
    }
    out.chunk = chunk_or.MoveValue();
    if (out.chunk.TotalRowCount() != loaded_rows) {
      throw std::runtime_error("stale PAX cache " + cache_file.string() +
                               ": row count mismatch (cache=" +
                               std::to_string(out.chunk.TotalRowCount()) +
                               ", tbl=" + std::to_string(loaded_rows) + ")");
    }
    out.encode_ms =
        std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
    out.from_cache = true;
    return out;
  }

  SortedRun run(std::move(blob), std::move(index), 1);
  const auto t0 = Clock::now();
  auto chunk_or = PaxChunk::BuildFromSortedRun(run, sc, false);
  out.encode_ms =
      std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
  if (!chunk_or.HasValue()) {
    throw std::runtime_error("PaxChunk::BuildFromSortedRun failed for " +
                             std::string(spec.name) + ": " +
                             chunk_or.GetStatus().GetMessage());
  }
  out.chunk = chunk_or.MoveValue();

  std::error_code ec;
  fs::create_directories(cache_dir, ec);
  std::ofstream cf(cache_file, std::ios::binary | std::ios::trunc);
  if (cf) {
    const auto& bytes = out.chunk.Data();
    cf.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  }
  return out;
}

template <class Fn, class Expected>
double MeasureMedianMs(Fn fn, size_t reps, Expected expected, uint64_t& sink) {
  constexpr size_t kSamples = 7;
  std::vector<double> times;
  times.reserve(kSamples);
  const auto check_val = [&](auto got) {
    if (got != expected) {
      throw std::runtime_error("timed benchmark iteration result mismatch");
    }
    return static_cast<uint64_t>(got);
  };
  // Warmup (also compiles/caches JIT kernels before timing steady-state).
  sink += check_val(fn());
  for (size_t s = 0; s < kSamples; ++s) {
    const auto t0 = Clock::now();
    uint64_t acc = 0;
    for (size_t r = 0; r < reps; ++r) {
      asm volatile("" ::: "memory");
      acc += check_val(fn());
    }
    const double ms =
        std::chrono::duration<double, std::milli>(Clock::now() - t0).count() /
        static_cast<double>(reps);
    sink += acc;
    times.push_back(ms);
  }
  std::sort(times.begin(), times.end());
  return times[times.size() / 2];
}

// Uncompressed AOT baselines (noinline so the compiler cannot fold across
// calls).
[[gnu::noinline]] std::pair<uint64_t, __int128_t> RawRangeFilterSum(
    const int64_t* col, size_t n, int64_t lo, int64_t hi) {
  uint64_t cnt = 0;
  __int128_t sum = 0;
  for (size_t i = 0; i < n; ++i) {
    const int64_t v = col[i];
    if (v >= lo && v <= hi) {
      ++cnt;
      sum += v;
    }
  }
  return {cnt, sum};
}

[[gnu::noinline]] std::pair<uint64_t, __int128_t> RawTpchQ6(
    const int64_t* shipdate, const int64_t* discount, const int64_t* quantity,
    const int64_t* extprice, size_t n, int64_t d_lo, int64_t d_hi,
    int64_t disc_lo, int64_t disc_hi, int64_t qty_lt) {
  uint64_t cnt = 0;
  __int128_t sum = 0;
  for (size_t i = 0; i < n; ++i) {
    if (shipdate[i] >= d_lo && shipdate[i] < d_hi && discount[i] >= disc_lo &&
        discount[i] <= disc_hi && quantity[i] < qty_lt) {
      ++cnt;
      sum += static_cast<__int128_t>(extprice[i]) * discount[i];
    }
  }
  return {cnt, sum};
}

[[gnu::noinline]] std::pair<uint64_t, __int128_t> RawTpchQ14Scan(
    const int64_t* shipdate, const int64_t* discount, const int64_t* extprice,
    size_t n, int64_t d_lo, int64_t d_hi) {
  uint64_t cnt = 0;
  __int128_t sum = 0;
  for (size_t i = 0; i < n; ++i) {
    if (shipdate[i] >= d_lo && shipdate[i] < d_hi) {
      ++cnt;
      sum += static_cast<__int128_t>(extprice[i]) * (100 - discount[i]);
    }
  }
  return {cnt, sum};
}

[[gnu::noinline]] std::pair<uint64_t, __int128_t> RawTpchQ12Scan(
    const std::string* shipmode, const int64_t* receiptdate,
    const int64_t* extprice, size_t n, int64_t d_lo, int64_t d_hi) {
  uint64_t cnt = 0;
  __int128_t sum = 0;
  for (size_t i = 0; i < n; ++i) {
    if (receiptdate[i] >= d_lo && receiptdate[i] < d_hi &&
        (shipmode[i] == "MAIL" || shipmode[i] == "SHIP")) {
      ++cnt;
      sum += extprice[i];
    }
  }
  return {cnt, sum};
}

[[gnu::noinline]] std::map<std::pair<std::string, std::string>, PaxJitQ1Group>
RawTpchQ1(const int64_t* shipdate, const std::string* rf, const std::string* ls,
          const int64_t* qty, const int64_t* ext, const int64_t* disc,
          const int64_t* tax, size_t n, int64_t sd_le) {
  std::map<std::pair<std::string, std::string>, PaxJitQ1Group> groups;
  for (size_t i = 0; i < n; ++i) {
    if (shipdate[i] > sd_le) {
      continue;
    }
    auto& g = groups[{rf[i], ls[i]}];
    if (g.count_order == 0) {
      g.returnflag = rf[i];
      g.linestatus = ls[i];
    }
    const __int128_t q = qty[i];
    const __int128_t e = ext[i];
    const __int128_t d = disc[i];
    const __int128_t t = tax[i];
    const __int128_t dp = e * (100 - d);
    g.sum_qty += q;
    g.sum_base_price += e;
    g.sum_disc_price += dp;
    g.sum_charge += dp * (100 + t);
    g.sum_disc += d;
    ++g.count_order;
  }
  return groups;
}

[[gnu::noinline]] std::map<std::pair<std::string, std::string>, PaxJitQ1Group>
AotPaxTpchQ1(const PaxChunk& chunk, const Schema& sc, int64_t sd_le) {
  std::map<std::pair<std::string, std::string>, PaxJitQ1Group> groups;
  const auto& f = chunk.GetFooter();
  std::vector<int64_t> sd, qty, ext, disc, tax;
  for (uint32_t g = 0; g < f.row_group_count; ++g) {
    const uint32_t n = f.row_counts[g];
    if (n == 0) {
      continue;
    }
    sd.resize(n);
    qty.resize(n);
    ext.resize(n);
    disc.resize(n);
    tax.resize(n);
    chunk.DecodeInt64ColumnRg(10, g, sd.data());
    chunk.DecodeInt64ColumnRg(4, g, qty.data());
    chunk.DecodeInt64ColumnRg(5, g, ext.data());
    chunk.DecodeInt64ColumnRg(6, g, disc.data());
    chunk.DecodeInt64ColumnRg(7, g, tax.data());
    const size_t base_row = static_cast<size_t>(g) * PaxChunk::kRowGroupSize;
    for (uint32_t i = 0; i < n; ++i) {
      if (sd[i] > sd_le) {
        continue;
      }
      auto rf_v = chunk.ReadColumnValue(base_row + i, 8, sc).MoveValue();
      auto ls_v = chunk.ReadColumnValue(base_row + i, 9, sc).MoveValue();
      std::string rf_s(rf_v.value.varchar_value);
      std::string ls_s(ls_v.value.varchar_value);
      auto& dst = groups[{rf_s, ls_s}];
      if (dst.count_order == 0) {
        dst.returnflag = rf_s;
        dst.linestatus = ls_s;
      }
      const __int128_t q = qty[i];
      const __int128_t e = ext[i];
      const __int128_t d = disc[i];
      const __int128_t t = tax[i];
      const __int128_t dp = e * (100 - d);
      dst.sum_qty += q;
      dst.sum_base_price += e;
      dst.sum_disc_price += dp;
      dst.sum_charge += dp * (100 + t);
      dst.sum_disc += d;
      ++dst.count_order;
    }
  }
  return groups;
}

void PrintBenchRow(std::string_view name, std::string_view schemes, size_t rows,
                   uint64_t hits, double raw_ms, double aot_ms, double jit_ms,
                   double compile_ms, const tinylamb::PaxJitStats& st) {
  const double vs_raw = raw_ms / std::max(1e-6, jit_ms);
  const double vs_aot = aot_ms / std::max(1e-6, jit_ms);
  const double mrows_s =
      (static_cast<double>(rows) / 1e6) / (std::max(1e-6, jit_ms) / 1e3);
  std::cout << std::left << std::setw(26) << name << " | " << std::setw(24)
            << schemes << " | " << std::right << std::setw(7) << hits << " | "
            << std::fixed << std::setprecision(3) << std::setw(7) << raw_ms
            << " | " << std::setw(7) << aot_ms << " | " << std::setw(7)
            << jit_ms << " | " << std::setprecision(2) << std::setw(5) << vs_raw
            << "x | " << std::setw(5) << vs_aot << "x | "
            << std::setprecision(1) << std::setw(7) << mrows_s << " | "
            << std::setprecision(2) << std::setw(6) << compile_ms << " | "
            << st.rgs_jit_executed << "/" << st.rgs_pruned_empty << "/"
            << st.rgs_pruned_full << "/" << st.rgs_fallback << "\n";
}

}  // namespace

int main(int argc, char** argv) try {
  fs::path data_dir = "/tmp/tpch-cold-sf01-bench/src/tpch.db.tpch-data";
  fs::path cache_dir = "/tmp/tpch-sf01-pax-cache";
  bool rebuild = false;
  auto print_usage = [](std::ostream& os) {
    os << "Usage: tinylamb_expression_jit_benchmark [--rebuild] "
          "[--cache-dir <dir>] [--data-dir <dir>] [data_dir]\n";
  };
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg(argv[i]);
    if (arg == "-h" || arg == "--help") {
      print_usage(std::cout);
      return 0;
    }
    if (arg == "--rebuild") {
      rebuild = true;
    } else if (arg == "--cache-dir") {
      if (i + 1 >= argc) {
        std::cerr << "Missing value for --cache-dir\n";
        print_usage(std::cerr);
        return 2;
      }
      cache_dir = argv[++i];
    } else if (arg == "--data-dir") {
      if (i + 1 >= argc) {
        std::cerr << "Missing value for --data-dir\n";
        print_usage(std::cerr);
        return 2;
      }
      data_dir = argv[++i];
    } else if (!arg.empty() && arg[0] == '-') {
      std::cerr << "Unknown option: " << arg << "\n";
      print_usage(std::cerr);
      return 2;
    } else if (!arg.empty()) {
      data_dir = arg;
    }
  }

  if (!PaxCompressedJit::IsAvailable()) {
    std::cerr << "LLVM ORC JIT is not enabled in this build.\n";
    return 1;
  }

  const std::vector<TableSpec> specs = {
      {"region",
       {{"r_regionkey", FieldKind::kInteger, true},
        {"r_name", FieldKind::kString},
        {"r_comment", FieldKind::kString}}},
      {"nation",
       {{"n_nationkey", FieldKind::kInteger, true},
        {"n_name", FieldKind::kString},
        {"n_regionkey", FieldKind::kInteger},
        {"n_comment", FieldKind::kString}}},
      {"supplier",
       {{"s_suppkey", FieldKind::kInteger, true},
        {"s_name", FieldKind::kString},
        {"s_address", FieldKind::kString},
        {"s_nationkey", FieldKind::kInteger},
        {"s_phone", FieldKind::kString},
        {"s_acctbal", FieldKind::kScaled2},
        {"s_comment", FieldKind::kString}}},
      {"customer",
       {{"c_custkey", FieldKind::kInteger, true},
        {"c_name", FieldKind::kString},
        {"c_address", FieldKind::kString},
        {"c_nationkey", FieldKind::kInteger},
        {"c_phone", FieldKind::kString},
        {"c_acctbal", FieldKind::kScaled2},
        {"c_mktsegment", FieldKind::kString},
        {"c_comment", FieldKind::kString}}},
      {"part",
       {{"p_partkey", FieldKind::kInteger, true},
        {"p_name", FieldKind::kString},
        {"p_mfgr", FieldKind::kString},
        {"p_brand", FieldKind::kString},
        {"p_type", FieldKind::kString},
        {"p_size", FieldKind::kInteger},
        {"p_container", FieldKind::kString},
        {"p_retailprice", FieldKind::kScaled2},
        {"p_comment", FieldKind::kString}}},
      {"partsupp",
       {{"ps_partkey", FieldKind::kInteger, true},
        {"ps_suppkey", FieldKind::kInteger},
        {"ps_availqty", FieldKind::kInteger},
        {"ps_supplycost", FieldKind::kScaled2},
        {"ps_comment", FieldKind::kString}}},
      {"orders",
       {{"o_orderkey", FieldKind::kInteger, true},
        {"o_custkey", FieldKind::kInteger},
        {"o_orderstatus", FieldKind::kString},
        {"o_totalprice", FieldKind::kScaled2},
        {"o_orderdate", FieldKind::kDate},
        {"o_orderpriority", FieldKind::kString},
        {"o_clerk", FieldKind::kString},
        {"o_shippriority", FieldKind::kInteger},
        {"o_comment", FieldKind::kString}}},
      {"lineitem",
       {{"l_orderkey", FieldKind::kInteger, true},
        {"l_partkey", FieldKind::kInteger},
        {"l_suppkey", FieldKind::kInteger},
        {"l_linenumber", FieldKind::kInteger},
        {"l_quantity", FieldKind::kScaled2},
        {"l_extendedprice", FieldKind::kScaled2},
        {"l_discount", FieldKind::kScaled2},
        {"l_tax", FieldKind::kScaled2},
        {"l_returnflag", FieldKind::kString},
        {"l_linestatus", FieldKind::kString},
        {"l_shipdate", FieldKind::kDate},
        {"l_commitdate", FieldKind::kDate},
        {"l_receiptdate", FieldKind::kDate},
        {"l_shipinstruct", FieldKind::kString},
        {"l_shipmode", FieldKind::kString},
        {"l_comment", FieldKind::kString}}},
  };

  std::unordered_map<std::string, LoadedTable> tables;
  size_t total_raw = 0;
  size_t total_enc = 0;
  std::map<PaxChunk::Scheme, size_t> global_schemes;

  std::cout << "=== TPC-H SF=0.1 LSTable (PaxChunk) Adaptive Encoding ===\n";
  for (const auto& spec : specs) {
    auto tbl = LoadAndEncodeTable(data_dir / (std::string(spec.name) + ".tbl"),
                                  spec, cache_dir, rebuild);
    const auto& f = tbl.chunk.GetFooter();
    const size_t enc_bytes = tbl.chunk.UncompressedRegionSize();
    total_raw += tbl.raw_bytes;
    total_enc += enc_bytes;
    for (unsigned char encoding : f.encodings) {
      global_schemes[static_cast<PaxChunk::Scheme>(encoding)]++;
    }
    std::cout << std::left << std::setw(10) << tbl.name
              << " rows=" << std::right << std::setw(7)
              << tbl.chunk.TotalRowCount() << " rgs=" << std::setw(3)
              << f.row_group_count << " raw=" << std::fixed
              << std::setprecision(1) << std::setw(7)
              << (static_cast<double>(tbl.raw_bytes) / 1024.0) << " KiB"
              << " enc=" << std::setw(7)
              << (static_cast<double>(enc_bytes) / 1024.0) << " KiB"
              << " ratio=" << std::setprecision(2)
              << (static_cast<double>(tbl.raw_bytes) /
                  static_cast<double>(std::max<size_t>(1, enc_bytes)))
              << "x (" << (tbl.from_cache ? "cached " : "encoded ")
              << std::setprecision(1) << tbl.encode_ms << " ms)\n";
    tables.emplace(tbl.name, std::move(tbl));
  }
  std::cout << "TOTAL      raw=" << std::fixed << std::setprecision(2)
            << (static_cast<double>(total_raw) / (1024.0 * 1024.0)) << " MiB"
            << " enc=" << (static_cast<double>(total_enc) / (1024.0 * 1024.0))
            << " MiB ratio="
            << (static_cast<double>(total_raw) /
                static_cast<double>(std::max<size_t>(1, total_enc)))
            << "x\n\n";

  std::cout << "Selected schemes across all 8 tables: ";
  bool first = true;
  for (const auto& [s, cnt] : global_schemes) {
    if (!first) {
      std::cout << ", ";
    }
    first = false;
    std::cout << SchemeName(s) << "=" << cnt;
  }
  std::cout << "\n\n";

  const auto& li = tables.at("lineitem");
  const auto& ord = tables.at("orders");
  const auto& part = tables.at("part");
  uint64_t sink = 0;

  std::cout
      << "=== Compressed-Domain LLVM ORC JIT Benchmark (TPC-H SF=0.1) ===\n"
      << "Query / Scan               | Compressed Schemes       |    Hits |  "
         "Raw ms |  AOT ms |  JIT ms | vsRaw  | vsAOT  | Mrows/s | CompMs | "
         "RG(jit/emp/ful/fb)\n"
      << "---------------------------+--------------------------+---------+----"
         "-----+---------+---------+--------+--------+---------+--------+------"
         "------------\n";

  // 1) TPC-H Q6: lineitem (600,572 rows)
  {
    const int64_t d_lo = ParseDateDays("1994-01-01");
    const int64_t d_hi = ParseDateDays("1995-01-01");
    const int64_t disc_lo = 5;    // 0.05
    const int64_t disc_hi = 7;    // 0.07
    const int64_t qty_lt = 2400;  // 24.00
    const std::vector<PaxIntRangePred> jit_preds = {
        {.col = 10,
         .has_lo = true,
         .lo = d_lo,
         .has_hi = true,
         .hi_inclusive = false,
         .hi = d_hi},
        {.col = 6,
         .has_lo = true,
         .lo = disc_lo,
         .has_hi = true,
         .hi = disc_hi},
        {.col = 4,
         .has_lo = false,
         .has_hi = true,
         .hi_inclusive = false,
         .hi = qty_lt},
    };
    const std::vector<AggTerm> terms = {{.coeff = 1, .cols = {5, 6}}};
    const AggPlan aot_plan{
        .preds = {{10, ScanOp::kGe, d_lo},
                  {10, ScanOp::kLt, d_hi},
                  {6, ScanOp::kGe, disc_lo},
                  {6, ScanOp::kLe, disc_hi},
                  {4, ScanOp::kLt, qty_lt}},
        .terms = terms,
    };

    const auto [raw_cnt, raw_sum] = RawTpchQ6(
        li.raw_ints[10].data(), li.raw_ints[6].data(), li.raw_ints[4].data(),
        li.raw_ints[5].data(), li.chunk.TotalRowCount(), d_lo, d_hi, disc_lo,
        disc_hi, qty_lt);
    const auto aot_res =
        PaxChunk::ScanAggregate(li.chunk, aot_plan, false, 0, 1, &li.schema)
            .MoveValue();
    const auto jit_first =
        PaxCompressedJit::FusedFilterAggregate(li.chunk, jit_preds, {}, terms);
    if (raw_cnt != aot_res.count || raw_sum != aot_res.sum ||
        raw_cnt != jit_first.count || raw_sum != jit_first.sum) {
      std::cerr << "TPC-H Q6 MISMATCH! raw=" << raw_cnt
                << " aot=" << aot_res.count << " jit=" << jit_first.count
                << "\n";
      return 2;
    }

    const double raw_ms = MeasureMedianMs(
        [&] {
          return RawTpchQ6(li.raw_ints[10].data(), li.raw_ints[6].data(),
                           li.raw_ints[4].data(), li.raw_ints[5].data(),
                           li.chunk.TotalRowCount(), d_lo, d_hi, disc_lo,
                           disc_hi, qty_lt)
              .second;
        },
        10, raw_sum, sink);
    const double aot_ms = MeasureMedianMs(
        [&] {
          return PaxChunk::ScanAggregate(li.chunk, aot_plan, false, 0, 1,
                                         &li.schema)
              .MoveValue()
              .sum;
        },
        5, raw_sum, sink);
    const double jit_ms = MeasureMedianMs(
        [&] {
          return PaxCompressedJit::FusedFilterAggregate(li.chunk, jit_preds, {},
                                                        terms)
              .sum;
        },
        10, raw_sum, sink);
    PrintBenchRow("TPC-H Q6 (Revenue)", "BW+BW+Dict -> ForBp*BW",
                  li.chunk.TotalRowCount(), raw_cnt, raw_ms, aot_ms, jit_ms,
                  jit_first.stats.compile_ms, jit_first.stats);
  }

  // 2) TPC-H Q1: lineitem (600,572 rows, GROUP BY 2 OpDict VARCHAR + 6 aggs)
  {
    const int64_t sd_le = ParseDateDays("1998-09-02");
    const auto raw_q1 = RawTpchQ1(
        li.raw_ints[10].data(), li.raw_strs[8].data(), li.raw_strs[9].data(),
        li.raw_ints[4].data(), li.raw_ints[5].data(), li.raw_ints[6].data(),
        li.raw_ints[7].data(), li.chunk.TotalRowCount(), sd_le);
    const auto aot_q1 = AotPaxTpchQ1(li.chunk, li.schema, sd_le);
    const auto jit_first =
        PaxCompressedJit::FusedTpchQ1(li.chunk, 10, sd_le, 8, 9, 4, 5, 6, 7);
    if (jit_first.groups.size() != raw_q1.size() ||
        aot_q1.size() != raw_q1.size()) {
      std::cerr << "TPC-H Q1 group count mismatch!\n";
      return 2;
    }
    uint64_t total_hits = 0;
    for (const auto& g : jit_first.groups) {
      const auto& exp = raw_q1.at({g.returnflag, g.linestatus});
      const auto& aot = aot_q1.at({g.returnflag, g.linestatus});
      if (g.count_order != exp.count_order || g.sum_qty != exp.sum_qty ||
          g.sum_base_price != exp.sum_base_price ||
          g.sum_disc_price != exp.sum_disc_price ||
          g.sum_charge != exp.sum_charge || g.sum_disc != exp.sum_disc ||
          aot.count_order != exp.count_order || aot.sum_qty != exp.sum_qty ||
          aot.sum_base_price != exp.sum_base_price ||
          aot.sum_disc_price != exp.sum_disc_price ||
          aot.sum_charge != exp.sum_charge || aot.sum_disc != exp.sum_disc) {
        std::cerr << "TPC-H Q1 value mismatch for (" << g.returnflag << ","
                  << g.linestatus << ")\n";
        return 2;
      }
      total_hits += g.count_order;
    }

    const double raw_ms = MeasureMedianMs(
        [&] {
          auto m =
              RawTpchQ1(li.raw_ints[10].data(), li.raw_strs[8].data(),
                        li.raw_strs[9].data(), li.raw_ints[4].data(),
                        li.raw_ints[5].data(), li.raw_ints[6].data(),
                        li.raw_ints[7].data(), li.chunk.TotalRowCount(), sd_le);
          uint64_t hits = 0;
          for (const auto& [k, v] : m) {
            hits += v.count_order;
          }
          return hits;
        },
        3, total_hits, sink);
    const double aot_ms = MeasureMedianMs(
        [&] {
          auto m = AotPaxTpchQ1(li.chunk, li.schema, sd_le);
          uint64_t hits = 0;
          for (const auto& [k, v] : m) {
            hits += v.count_order;
          }
          return hits;
        },
        2, total_hits, sink);
    const double jit_ms = MeasureMedianMs(
        [&] {
          auto res = PaxCompressedJit::FusedTpchQ1(li.chunk, 10, sd_le, 8, 9, 4,
                                                   5, 6, 7);
          uint64_t hits = 0;
          for (const auto& g : res.groups) {
            hits += g.count_order;
          }
          return hits;
        },
        5, total_hits, sink);
    PrintBenchRow("TPC-H Q1 (Pricing GrpBy)", "BW+OpDict*2+Dict+ForBp",
                  li.chunk.TotalRowCount(), total_hits, raw_ms, aot_ms, jit_ms,
                  jit_first.stats.compile_ms, jit_first.stats);
  }

  // 3) TPC-H Q14-scan: 1-month date range + 2-term monomial SUM
  {
    const int64_t d_lo = ParseDateDays("1995-09-01");
    const int64_t d_hi = ParseDateDays("1995-10-01");
    const std::vector<PaxIntRangePred> jit_preds = {
        {.col = 10,
         .has_lo = true,
         .lo = d_lo,
         .has_hi = true,
         .hi_inclusive = false,
         .hi = d_hi},
    };
    const std::vector<AggTerm> terms = {
        {.coeff = 100, .cols = {5}},
        {.coeff = -1, .cols = {5, 6}},
    };
    const AggPlan aot_plan{
        .preds = {{10, ScanOp::kGe, d_lo}, {10, ScanOp::kLt, d_hi}},
        .terms = terms,
    };

    const auto [raw_cnt, raw_sum] = RawTpchQ14Scan(
        li.raw_ints[10].data(), li.raw_ints[6].data(), li.raw_ints[5].data(),
        li.chunk.TotalRowCount(), d_lo, d_hi);
    const auto aot_res =
        PaxChunk::ScanAggregate(li.chunk, aot_plan, false, 0, 1, &li.schema)
            .MoveValue();
    const auto jit_first =
        PaxCompressedJit::FusedFilterAggregate(li.chunk, jit_preds, {}, terms);
    if (raw_cnt != aot_res.count || raw_sum != aot_res.sum ||
        raw_cnt != jit_first.count || raw_sum != jit_first.sum) {
      std::cerr << "TPC-H Q14-scan MISMATCH!\n";
      return 2;
    }

    const double raw_ms = MeasureMedianMs(
        [&] {
          return RawTpchQ14Scan(li.raw_ints[10].data(), li.raw_ints[6].data(),
                                li.raw_ints[5].data(), li.chunk.TotalRowCount(),
                                d_lo, d_hi)
              .second;
        },
        10, raw_sum, sink);
    const double aot_ms = MeasureMedianMs(
        [&] {
          return PaxChunk::ScanAggregate(li.chunk, aot_plan, false, 0, 1,
                                         &li.schema)
              .MoveValue()
              .sum;
        },
        5, raw_sum, sink);
    const double jit_ms = MeasureMedianMs(
        [&] {
          return PaxCompressedJit::FusedFilterAggregate(li.chunk, jit_preds, {},
                                                        terms)
              .sum;
        },
        10, raw_sum, sink);
    PrintBenchRow("TPC-H Q14-scan (Promo)", "BW -> ForBp*(100-BW)",
                  li.chunk.TotalRowCount(), raw_cnt, raw_ms, aot_ms, jit_ms,
                  jit_first.stats.compile_ms, jit_first.stats);
  }

  // 4) TPC-H Q12-scan: OpDict VARCHAR IN ('MAIL','SHIP') + BitWeave date ->
  // ForBp SUM
  {
    const int64_t d_lo = ParseDateDays("1994-01-01");
    const int64_t d_hi = ParseDateDays("1995-01-01");
    const std::vector<PaxIntRangePred> jit_preds = {
        {.col = 12,
         .has_lo = true,
         .lo = d_lo,
         .has_hi = true,
         .hi_inclusive = false,
         .hi = d_hi},
    };
    const std::vector<PaxVarcharInPred> str_preds = {
        {.col = 14, .values = {"MAIL", "SHIP"}},
    };
    const std::vector<AggTerm> terms = {{.coeff = 1, .cols = {5}}};

    const auto [raw_cnt, raw_sum] = RawTpchQ12Scan(
        li.raw_strs[14].data(), li.raw_ints[12].data(), li.raw_ints[5].data(),
        li.chunk.TotalRowCount(), d_lo, d_hi);
    const auto jit_first = PaxCompressedJit::FusedFilterAggregate(
        li.chunk, jit_preds, str_preds, terms);
    if (raw_cnt != jit_first.count || raw_sum != jit_first.sum) {
      std::cerr << "TPC-H Q12-scan MISMATCH! raw=" << raw_cnt
                << " jit=" << jit_first.count << "\n";
      return 2;
    }

    const double raw_ms = MeasureMedianMs(
        [&] {
          return RawTpchQ12Scan(li.raw_strs[14].data(), li.raw_ints[12].data(),
                                li.raw_ints[5].data(), li.chunk.TotalRowCount(),
                                d_lo, d_hi)
              .second;
        },
        10, raw_sum, sink);
    // AOT baseline using VarcharFilterSelection + DecodeInt64ColumnRg
    auto run_aot_q12 = [&]() -> __int128_t {
      auto sv1 = tinylamb::VarcharFilterSelection(li.chunk, 14, StrScanOp::kEq,
                                                  "MAIL", &li.schema);
      auto sv2 = tinylamb::VarcharFilterSelection(li.chunk, 14, StrScanOp::kEq,
                                                  "SHIP", &li.schema);
      __int128_t sum = 0;
      const auto& f = li.chunk.GetFooter();
      std::vector<int64_t> rd, ext;
      for (uint32_t g = 0; g < f.row_group_count; ++g) {
        const uint32_t n = f.row_counts[g];
        rd.resize(n);
        ext.resize(n);
        li.chunk.DecodeInt64ColumnRg(12, g, rd.data());
        li.chunk.DecodeInt64ColumnRg(5, g, ext.data());
        const size_t base = static_cast<size_t>(g) * PaxChunk::kRowGroupSize;
        for (uint32_t i = 0; i < n; ++i) {
          const size_t gi = base + i;
          const bool sm =
              (((sv1.bits[gi >> 6] | sv2.bits[gi >> 6]) >> (gi & 63)) & 1ULL) !=
              0;
          if (sm && rd[i] >= d_lo && rd[i] < d_hi) {
            sum += ext[i];
          }
        }
      }
      return sum;
    };
    const __int128_t aot_sum = run_aot_q12();
    if (aot_sum != raw_sum) {
      std::cerr << "TPC-H Q12-scan AOT MISMATCH!\n";
      return 2;
    }
    const double aot_ms = MeasureMedianMs(run_aot_q12, 3, raw_sum, sink);
    const double jit_ms = MeasureMedianMs(
        [&] {
          return PaxCompressedJit::FusedFilterAggregate(li.chunk, jit_preds,
                                                        str_preds, terms)
              .sum;
        },
        10, raw_sum, sink);
    PrintBenchRow("TPC-H Q12-scan (Shipmode)", "OpDict(str)+BW -> ForBp",
                  li.chunk.TotalRowCount(), raw_cnt, raw_ms, aot_ms, jit_ms,
                  jit_first.stats.compile_ms, jit_first.stats);
  }

  // 5) Single-column encoding-specific scans across TPC-H SF=0.1
  auto run_col_bench = [&](std::string_view label, std::string_view scheme_str,
                           const LoadedTable& tbl, slot_t col, int64_t lo,
                           int64_t hi) {
    const PaxIntRangePred pred{.col = col,
                               .has_lo = true,
                               .lo_inclusive = true,
                               .lo = lo,
                               .has_hi = true,
                               .hi_inclusive = true,
                               .hi = hi};
    const AggPlan aot_plan{
        .preds = {{col, ScanOp::kGe, lo}, {col, ScanOp::kLe, hi}},
        .terms = {{.coeff = 1, .cols = {col}}},
    };
    const auto [raw_cnt, raw_sum] = RawRangeFilterSum(
        tbl.raw_ints[col].data(), tbl.chunk.TotalRowCount(), lo, hi);
    const auto aot_res =
        PaxChunk::ScanAggregate(tbl.chunk, aot_plan, false, 0, 1, &tbl.schema)
            .MoveValue();
    const auto jit_first =
        PaxCompressedJit::FilterCountSumColumn(tbl.chunk, pred);
    if (raw_cnt != aot_res.count || raw_sum != aot_res.sum ||
        raw_cnt != jit_first.count || raw_sum != jit_first.sum) {
      std::cerr << label << " MISMATCH! raw=(" << raw_cnt << ") jit=("
                << jit_first.count << ")\n";
      return false;
    }
    const size_t reps = tbl.chunk.TotalRowCount() >= 100000 ? 15 : 40;
    const double raw_ms = MeasureMedianMs(
        [&] {
          return RawRangeFilterSum(tbl.raw_ints[col].data(),
                                   tbl.chunk.TotalRowCount(), lo, hi)
              .second;
        },
        reps, raw_sum, sink);
    const double aot_ms = MeasureMedianMs(
        [&] {
          return PaxChunk::ScanAggregate(tbl.chunk, aot_plan, false, 0, 1,
                                         &tbl.schema)
              .MoveValue()
              .sum;
        },
        std::max<size_t>(3, reps / 3), raw_sum, sink);
    const double jit_ms = MeasureMedianMs(
        [&] {
          return PaxCompressedJit::FilterCountSumColumn(tbl.chunk, pred).sum;
        },
        reps, raw_sum, sink);
    PrintBenchRow(label, scheme_str, tbl.chunk.TotalRowCount(), raw_cnt, raw_ms,
                  aot_ms, jit_ms, jit_first.stats.compile_ms, jit_first.stats);
    return true;
  };

  if (!run_col_bench("lineitem.l_orderkey", "EliasFano", li, 0, 100000,
                     199999) ||
      !run_col_bench("lineitem.l_extendedprice", "ForBp (3B/4B)", li, 5,
                     5000000, std::numeric_limits<int64_t>::max()) ||
      !run_col_bench("lineitem.l_quantity", "Dict (6-bit)", li, 4,
                     std::numeric_limits<int64_t>::min(), 2399) ||
      !run_col_bench("orders.o_orderkey", "Lane (8-lane)", ord, 0, 100000,
                     299999) ||
      !run_col_bench("orders.o_totalprice", "BitWeave", ord, 3, 20000000,
                     std::numeric_limits<int64_t>::max()) ||
      !run_col_bench("orders.o_shippriority", "Const", ord, 7, 0, 0) ||
      !run_col_bench("part.p_partkey", "Arith (a+i*d)", part, 0, 5000, 14999)) {
    return 2;
  }

  // 6) VARCHAR OpDict equality count on orders.o_orderpriority
  {
    const PaxVarcharInPred pred{.col = 5, .values = {"1-URGENT"}};
    uint64_t raw_cnt = 0;
    for (const auto& s : ord.raw_strs[5]) {
      if (s == "1-URGENT") {
        ++raw_cnt;
      }
    }
    const uint64_t aot_cnt = tinylamb::VarcharFilterCount(
        ord.chunk, 5, StrScanOp::kEq, "1-URGENT", &ord.schema);
    const auto jit_first =
        PaxCompressedJit::FilterCountVarcharIn(ord.chunk, pred);
    if (raw_cnt != aot_cnt || raw_cnt != jit_first.count) {
      std::cerr << "orders.o_orderpriority MISMATCH!\n";
      return 2;
    }
    const double raw_ms = MeasureMedianMs(
        [&] {
          uint64_t c = 0;
          for (const auto& s : ord.raw_strs[5]) {
            c += (s == "1-URGENT");
          }
          return c;
        },
        15, raw_cnt, sink);
    const double aot_ms = MeasureMedianMs(
        [&] {
          return tinylamb::VarcharFilterCount(ord.chunk, 5, StrScanOp::kEq,
                                              "1-URGENT", &ord.schema);
        },
        15, raw_cnt, sink);
    const double jit_ms = MeasureMedianMs(
        [&] {
          return PaxCompressedJit::FilterCountVarcharIn(ord.chunk, pred).count;
        },
        15, raw_cnt, sink);
    PrintBenchRow("orders.o_orderpriority", "OpDict (VARCHAR)",
                  ord.chunk.TotalRowCount(), raw_cnt, raw_ms, aot_ms, jit_ms,
                  jit_first.stats.compile_ms, jit_first.stats);
  }

  std::cerr << "checksum=" << sink << "\n";
  return 0;
} catch (const std::exception& e) {
  std::cerr << "Fatal error: " << e.what() << "\n";
  return 1;
}
