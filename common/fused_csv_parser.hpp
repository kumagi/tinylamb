#ifndef TINYLAMB_COMMON_FUSED_CSV_PARSER_HPP
#define TINYLAMB_COMMON_FUSED_CSV_PARSER_HPP

#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace tinylamb {

struct CsvParseOptions {
  char delimiter = ',';
  char quote = '"';
  bool has_header = false;
  // 0 = auto (hardware_concurrency), 1 = single-threaded sequential.
  std::size_t num_threads = 0;
  // Minimum input size in bytes before enabling parallel chunked parsing.
  std::size_t min_parallel_bytes = std::size_t{64} * 1024;
  // Raw delimited files use LF alone as a record boundary, with no quoting.
  bool raw_fields = false;
  // In raw mode retain at most this many views (zero means unlimited).
  std::size_t max_fields = 0;
};

// Zero-copy view over a single parsed CSV record.
// Fields without escaped quotes point directly into the input buffer.
// Quoted fields containing escaped quotes ("" -> ") are unescaped into a
// thread-local scratch arena owned by the parser for the duration of the
// callback.
class CsvRowView {
 public:
  CsvRowView(const std::string_view* fields, std::size_t num_fields)
      : fields_(fields), num_fields_(num_fields) {}

  [[nodiscard]] std::size_t Size() const { return num_fields_; }
  [[nodiscard]] bool Empty() const { return num_fields_ == 0; }
  std::string_view operator[](std::size_t idx) const { return fields_[idx]; }

  // Fast locale-independent integer parser (avoids std::stoll overhead).
  static bool ParseInt64(std::string_view field, int64_t* out);
  // Fast locale-independent floating-point parser (avoids std::stod overhead).
  static bool ParseDouble(std::string_view field, double* out);

 private:
  const std::string_view* fields_;
  std::size_t num_fields_;
};

// PVLDB 2026: "One Pass to Parse Them All: Fused Parallel CSV Processing"
// (Ellmann & Neumann).
//
// Fuses RFC-4180 CSV parsing with an algebraic aggregation/consumer monoid
// (init_state, consume_row, merge_states) in a single parallel pass over the
// input buffer without materializing intermediate row vectors.
//
// Parallel chunks speculatively parse from the first candidate record boundary
// in each chunk and record their exact start and end byte offsets. An O(T)
// sequential reconciliation pass verifies each chunk's starting offset against
// the preceding chunk's exact ending offset, discarding or deterministically
// re-parsing any chunk whose speculative start differed so the result is
// bit-for-bit identical to sequential parsing (even for inputs with stray
// quotes in unquoted fields or multi-line quoted records).
class FusedCsvParser {
 public:
  // Runtime kill-switch (TINYLAMB_DISABLE_FUSED_PARALLEL_CSV=1) or test toggle.
  static bool IsParallelDisabled();
  static void SetParallelDisabledForTest(bool disabled);

  // Sequential single-pass parse (reference implementation and 1-thread path).
  static void ParseSequential(
      std::string_view data, const CsvParseOptions& options,
      const std::function<void(const CsvRowView&)>& on_row);

  // Parse a single chunk [chunk_begin, chunk_end) given its starting quote
  // state, invoking on_row for every record whose first byte lies in
  // [chunk_begin, chunk_end). Optionally writes the first record offset parsed
  // in this chunk (or chunk_end if none) and the byte offset past the last
  // parsed record (or chunk_end if none).
  static bool ParseChunk(std::string_view data, std::size_t chunk_begin,
                         std::size_t chunk_end, bool is_first_chunk,
                         bool start_in_quote, const CsvParseOptions& options,
                         const std::function<void(const CsvRowView&)>& on_row,
                         std::size_t* out_first_record = nullptr,
                         std::size_t* out_end_pos = nullptr);

  // Parse records whose first byte lies in [exact_start, chunk_end), where
  // `exact_start` is a known exact record boundary. Returns the byte offset
  // past the last parsed record.
  static std::size_t ParseChunkExact(
      std::string_view data, std::size_t exact_start, std::size_t chunk_end,
      const CsvParseOptions& options,
      const std::function<void(const CsvRowView&)>& on_row);

  // Fused parallel single-pass parse + reduce.
  // - init_state(): creates a thread-local accumulator State.
  // - consume_row(State&, const CsvRowView&): fuses each parsed row directly
  //   into the thread-local State.
  // - merge_states(State& dst, const State& src): merges chunk states in
  //   deterministic chunk order [0 .. T-1].
  template <typename State, typename InitFn, typename ConsumeFn,
            typename MergeFn>
  static State ParseFused(std::string_view data, const CsvParseOptions& options,
                          InitFn&& init_state, ConsumeFn&& consume_row,
                          MergeFn&& merge_states) {
    if (data.empty()) {
      return init_state();
    }

    std::size_t threads = options.num_threads;
    if (threads == 0) {
      const unsigned hw = std::thread::hardware_concurrency();
      threads = hw > 0 ? static_cast<std::size_t>(hw) : 1;
    }

    if (IsParallelDisabled() || threads <= 1 ||
        data.size() < options.min_parallel_bytes) {
      State state = init_state();
      ParseSequential(data, options,
                      [&](const CsvRowView& row) { consume_row(state, row); });
      return state;
    }

    const std::size_t max_chunks = data.size() / 4096;
    if (max_chunks <= 1) {
      State state = init_state();
      ParseSequential(data, options,
                      [&](const CsvRowView& row) { consume_row(state, row); });
      return state;
    }
    const std::size_t num_chunks = threads < max_chunks ? threads : max_chunks;

    std::vector<std::size_t> boundaries(num_chunks + 1, 0);
    for (std::size_t i = 1; i < num_chunks; ++i) {
      boundaries[i] = (data.size() * i) / num_chunks;
    }
    boundaries[num_chunks] = data.size();

    std::vector<State> chunk_states;
    chunk_states.reserve(num_chunks);
    for (std::size_t i = 0; i < num_chunks; ++i) {
      chunk_states.push_back(init_state());
    }
    std::vector<std::size_t> chunk_first_record(num_chunks, 0);
    std::vector<std::size_t> chunk_end_pos(num_chunks, 0);

    // Phase 1: Speculative single-pass parallel parse assuming start_in_quote
    // == false for every chunk, recording each chunk's first record offset and
    // end offset.
    {
      std::vector<std::thread> workers;
      workers.reserve(num_chunks - 1);
      auto run_chunk = [&](std::size_t idx) {
        State& st = chunk_states[idx];
        (void)ParseChunk(
            data, boundaries[idx], boundaries[idx + 1], idx == 0,
            /*start_in_quote=*/false, options,
            [&](const CsvRowView& row) { consume_row(st, row); },
            &chunk_first_record[idx], &chunk_end_pos[idx]);
      };
      for (std::size_t i = 1; i < num_chunks; ++i) {
        workers.emplace_back(run_chunk, i);
      }
      run_chunk(0);
      for (auto& w : workers) {
        w.join();
      }
    }

    // Phase 2: O(T) exact record-boundary reconciliation. Chunk 0 is always
    // exact; each subsequent chunk is verified against the true byte offset
    // produced by the preceding chunk.
    if (!options.raw_fields) {
      std::size_t true_pos = chunk_end_pos[0];
      for (std::size_t i = 1; i < num_chunks; ++i) {
        if (true_pos >= boundaries[i + 1]) {
          // A record from an earlier chunk spans all of chunk i.
          if (chunk_first_record[i] < boundaries[i + 1]) {
            chunk_states[i] = init_state();
          }
          continue;
        }
        if (chunk_first_record[i] == true_pos) {
          true_pos = chunk_end_pos[i];
          continue;
        }
        chunk_states[i] = init_state();
        State& st = chunk_states[i];
        true_pos = ParseChunkExact(
            data, true_pos, boundaries[i + 1], options,
            [&](const CsvRowView& row) { consume_row(st, row); });
      }
    }

    // Phase 3: Deterministic chunk-order merge.
    State total = std::move(chunk_states[0]);
    for (std::size_t i = 1; i < num_chunks; ++i) {
      merge_states(total, chunk_states[i]);
    }
    return total;
  }
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_FUSED_CSV_PARSER_HPP
