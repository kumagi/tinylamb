#include "common/fused_csv_parser.hpp"

#include <atomic>
#include <charconv>
#include <cstdlib>
#include <cstring>

#include "common/platform/process.hpp"

namespace tinylamb {

namespace {

std::atomic<bool> g_disable_parallel_csv_for_test{false};

bool EnvDisablesParallelCsv() {
  static const bool kDisabled = []() {
    const char* env = platform::GetEnv("TINYLAMB_DISABLE_FUSED_PARALLEL_CSV");
    return env != nullptr && env[0] != '\0' && std::strcmp(env, "0") != 0;
  }();
  return kDisabled;
}

// Fast quote-parity count over [begin, end).
bool CountQuoteParity(const char* ptr, std::size_t len, char quote) {
  std::size_t count = 0;
  std::size_t i = 0;
  for (; i + 8 <= len; i += 8) {
    count += static_cast<std::size_t>(ptr[i + 0] == quote);
    count += static_cast<std::size_t>(ptr[i + 1] == quote);
    count += static_cast<std::size_t>(ptr[i + 2] == quote);
    count += static_cast<std::size_t>(ptr[i + 3] == quote);
    count += static_cast<std::size_t>(ptr[i + 4] == quote);
    count += static_cast<std::size_t>(ptr[i + 5] == quote);
    count += static_cast<std::size_t>(ptr[i + 6] == quote);
    count += static_cast<std::size_t>(ptr[i + 7] == quote);
  }
  for (; i < len; ++i) {
    count += static_cast<std::size_t>(ptr[i] == quote);
  }
  return (count & 1U) != 0;
}

// Parses one RFC-4180 record starting at `pos` into `fields` (using `scratch`
// only when a quoted field contains escaped quotes). Advances `pos` to the
// first byte of the next record (past '\n' or to `len`).
void ParseOneRecord(const char* ptr, std::size_t len, std::size_t& pos,
                    char delim, char quote,
                    std::vector<std::string_view>& fields,
                    std::string& scratch,
                    std::vector<std::pair<std::size_t, std::size_t>>& scratch_spans) {
  fields.clear();
  scratch.clear();
  scratch_spans.clear();

  while (pos < len) {
    if (ptr[pos] == quote) {
      // Quoted field.
      ++pos;
      const std::size_t field_start = pos;
      bool has_escape = false;
      std::size_t scratch_start = 0;

      while (pos < len) {
        const char c = ptr[pos];
        if (c == quote) {
          if (pos + 1 < len && ptr[pos + 1] == quote) {
            if (!has_escape) {
              has_escape = true;
              scratch_start = scratch.size();
              scratch.append(ptr + field_start, pos - field_start);
            }
            scratch.push_back(quote);
            pos += 2;
            continue;
          }
          // Closing quote.
          const std::size_t field_end = pos;
          ++pos;
          if (!has_escape) {
            fields.emplace_back(ptr + field_start, field_end - field_start);
            scratch_spans.emplace_back(0, 0);
          } else {
            const std::size_t slen = scratch.size() - scratch_start;
            fields.emplace_back();
            scratch_spans.emplace_back(scratch_start + 1, slen);
          }
          break;
        }
        if (has_escape) {
          scratch.push_back(c);
        }
        ++pos;
      }

      // Skip any trailing characters before delimiter or newline (normally
      // immediately delimiter, '\r', '\n', or EOF).
      while (pos < len && ptr[pos] != delim && ptr[pos] != '\n' &&
             ptr[pos] != '\r') {
        ++pos;
      }
    } else {
      // Unquoted field: scan quickly for delimiter or newline.
      const std::size_t field_start = pos;
      while (pos < len) {
        const char c = ptr[pos];
        if (c == delim || c == '\n' || c == '\r') {
          break;
        }
        ++pos;
      }
      fields.emplace_back(ptr + field_start, pos - field_start);
      scratch_spans.emplace_back(0, 0);
    }

    if (pos < len && ptr[pos] == delim) {
      ++pos;
      // Trailing delimiter before EOL/EOF produces a final empty field.
      if (pos == len || ptr[pos] == '\n' ||
          (ptr[pos] == '\r' && (pos + 1 == len || ptr[pos + 1] == '\n'))) {
        fields.emplace_back();
        scratch_spans.emplace_back(0, 0);
        if (pos < len && ptr[pos] == '\r') {
          ++pos;
        }
        if (pos < len && ptr[pos] == '\n') {
          ++pos;
        }
        break;
      }
      continue;
    }

    if (pos < len && ptr[pos] == '\r') {
      ++pos;
    }
    if (pos < len && ptr[pos] == '\n') {
      ++pos;
    }
    break;
  }

  // Finalize any views backed by `scratch` now that `scratch` will not resize.
  if (!scratch.empty()) {
    const char* sdata = scratch.data();
    for (std::size_t i = 0; i < scratch_spans.size(); ++i) {
      if (scratch_spans[i].first != 0) {
        fields[i] = std::string_view(sdata + (scratch_spans[i].first - 1),
                                     scratch_spans[i].second);
      }
    }
  }
}

}  // namespace

bool CsvRowView::ParseInt64(std::string_view field, int64_t* out) {
  if (field.empty() || out == nullptr) {
    return false;
  }
  const char* p = field.data();
  const char* end = p + field.size();
  while (p < end && (*p == ' ' || *p == '\t')) {
    ++p;
  }
  while (end > p && (end[-1] == ' ' || end[-1] == '\t')) {
    --end;
  }
  if (p == end) {
    return false;
  }
  int64_t val = 0;
  auto res = std::from_chars(p, end, val);
  if (res.ec != std::errc{} || res.ptr != end) {
    return false;
  }
  *out = val;
  return true;
}

bool CsvRowView::ParseDouble(std::string_view field, double* out) {
  if (field.empty() || out == nullptr) {
    return false;
  }
  const char* p = field.data();
  const char* end = p + field.size();
  while (p < end && (*p == ' ' || *p == '\t')) {
    ++p;
  }
  while (end > p && (end[-1] == ' ' || end[-1] == '\t')) {
    --end;
  }
  if (p == end) {
    return false;
  }
  // Fast path for standard decimal numbers without exponent: [-+]?\d+(\.\d+)?
  bool neg = false;
  if (*p == '-') {
    neg = true;
    ++p;
  } else if (*p == '+') {
    ++p;
  }
  if (p == end) {
    return false;
  }
  uint64_t int_part = 0;
  uint64_t frac_part = 0;
  uint64_t frac_scale = 1;
  int digits = 0;
  bool fast_ok = true;
  while (p < end && *p >= '0' && *p <= '9') {
    if (digits < 18) {
      int_part = (int_part * 10) + static_cast<uint64_t>(*p - '0');
    } else {
      fast_ok = false;
      break;
    }
    ++digits;
    ++p;
  }
  if (fast_ok && p < end && *p == '.') {
    ++p;
    while (p < end && *p >= '0' && *p <= '9') {
      if (digits < 18 && frac_scale < 1000000000000000000ULL) {
        frac_part = (frac_part * 10) + static_cast<uint64_t>(*p - '0');
        frac_scale *= 10;
      } else {
        fast_ok = false;
        break;
      }
      ++digits;
      ++p;
    }
  }
  if (fast_ok && p == end && digits > 0) {
    double val =
        static_cast<double>(int_part) +
        (static_cast<double>(frac_part) / static_cast<double>(frac_scale));
    *out = neg ? -val : val;
    return true;
  }
  // Fallback for exponents / extreme precision.
  std::string tmp(field);
  char* str_end = nullptr;
  const double v = std::strtod(tmp.c_str(), &str_end);
  if (str_end == tmp.c_str()) {
    return false;
  }
  while (*str_end == ' ' || *str_end == '\t') {
    ++str_end;
  }
  if (*str_end != '\0') {
    return false;
  }
  *out = v;
  return true;
}

bool FusedCsvParser::IsParallelDisabled() {
  return g_disable_parallel_csv_for_test.load(std::memory_order_relaxed) ||
         EnvDisablesParallelCsv();
}

void FusedCsvParser::SetParallelDisabledForTest(bool disabled) {
  g_disable_parallel_csv_for_test.store(disabled, std::memory_order_relaxed);
}

void FusedCsvParser::ParseSequential(
    std::string_view data, const CsvParseOptions& options,
    const std::function<void(const CsvRowView&)>& on_row) {
  if (data.empty()) {
    return;
  }
  (void)ParseChunk(data, 0, data.size(), /*is_first_chunk=*/true,
                   /*start_in_quote=*/false, options, on_row);
}

bool FusedCsvParser::ParseChunk(
    std::string_view data, std::size_t chunk_begin, std::size_t chunk_end,
    bool is_first_chunk, bool start_in_quote, const CsvParseOptions& options,
    const std::function<void(const CsvRowView&)>& on_row) {
  const char* ptr = data.data();
  const std::size_t len = data.size();
  const char delim = options.delimiter;
  const char quote = options.quote;

  if (options.raw_fields) {
    // A record belongs to the chunk containing its first byte. No quote
    // parity pass or speculative replay is necessary in this dialect.
    std::size_t start = chunk_begin;
    if ((is_first_chunk && options.has_header) ||
        (start > 0 && data[start - 1] != '\n')) {
      const auto lf = data.find('\n', start);
      if (lf == std::string_view::npos) {
        return false;
      }
      start = lf + 1;
    }
    std::vector<std::string_view> columns;
    while (start < chunk_end && start < len) {
      const auto lf = data.find('\n', start);
      auto line = data.substr(start, lf - start);
      columns.clear();
      for (;;) {
        const auto sep = line.find(delim);
        columns.push_back(line.substr(0, sep));
        if (sep == std::string_view::npos ||
            columns.size() == options.max_fields) {
          break;
        }
        line.remove_prefix(sep + 1);
      }
      on_row(CsvRowView(columns.data(), columns.size()));
      if (lf == std::string_view::npos) {
        break;
      }
      start = lf + 1;
    }
    return false;
  }

  // Compute exact quote parity over [chunk_begin, chunk_end) for O(T)
  // reconciliation in the parallel driver.
  const bool parity =
      CountQuoteParity(ptr + chunk_begin, chunk_end - chunk_begin, quote);

  std::size_t pos = chunk_begin;
  std::vector<std::string_view> fields;
  fields.reserve(32);
  std::string scratch;
  scratch.reserve(256);
  std::vector<std::pair<std::size_t, std::size_t>> scratch_spans;
  scratch_spans.reserve(32);

  if (is_first_chunk) {
    if (options.has_header && pos < len) {
      ParseOneRecord(ptr, len, pos, delim, quote, fields, scratch,
                     scratch_spans);
    }
  } else {
    // Non-first chunk: find the first record starting in
    // [chunk_begin, chunk_end).
    // If the byte immediately before chunk_begin is an unquoted '\n', then
    // chunk_begin itself is the start of a new record. Note that '\n' != quote,
    // so quote state at chunk_begin - 1 equals start_in_quote.
    if (chunk_begin == 0 || ptr[chunk_begin - 1] != '\n' || start_in_quote) {
      bool in_q = start_in_quote;
      while (pos < chunk_end) {
        const char c = ptr[pos];
        if (c == quote) {
          in_q = !in_q;
        } else if (c == '\n' && !in_q) {
          ++pos;
          break;
        }
        ++pos;
      }
      // If we hit chunk_end without crossing an unquoted '\n', then no record
      // starts in [chunk_begin, chunk_end) — the entire chunk belongs to a
      // record that started in an earlier chunk.
      if (pos >= chunk_end) {
        return parity;
      }
    }
  }

  while (pos < chunk_end && pos < len) {
    ParseOneRecord(ptr, len, pos, delim, quote, fields, scratch, scratch_spans);
    if (!fields.empty()) {
      on_row(CsvRowView(fields.data(), fields.size()));
    }
  }

  return parity;
}

}  // namespace tinylamb
