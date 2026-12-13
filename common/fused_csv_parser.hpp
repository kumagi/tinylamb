#ifndef TINYLAMB_COMMON_FUSED_CSV_PARSER_HPP
#define TINYLAMB_COMMON_FUSED_CSV_PARSER_HPP

#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/parallel_work.hpp"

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
// Parallel chunks speculatively start in the outside-quote state, track exact
// quote parity across each chunk in the same pass, and reconcile via an O(T)
// prefix-XOR. Any chunk whose true starting state was inside a multi-line
// quoted field is deterministically re-parsed with exact quote state so the
// result is bit-for-bit identical to sequential RFC-4180 parsing.
class FusedCsvParser {
 public:
  // Parallel speculative parsing is opt-in (default OFF). Enable via
  // TINYLAMB_ENABLE_FUSED_PARALLEL_CSV=1 (overridden by
  // TINYLAMB_DISABLE_FUSED_PARALLEL_CSV=1) or
  // SetParallelDisabledForTest(false).
  static bool IsParallelDisabled();
  static void SetParallelDisabledForTest(bool disabled);
  static void ResetParallelDisabledForTest();

  // Sequential single-pass parse (reference implementation and 1-thread path).
  static void ParseSequential(
      std::string_view data, const CsvParseOptions& options,
      const std::function<void(const CsvRowView&)>& on_row);

  // Parse a single chunk [chunk_begin, chunk_end) given its exact starting
  // quote state, invoking on_row for every record whose first byte lies in
  // [chunk_begin, chunk_end). Returns the quote parity (xor of '"' bytes)
  // over [chunk_begin, chunk_end).
  static bool ParseChunk(std::string_view data, std::size_t chunk_begin,
                         std::size_t chunk_end, bool is_first_chunk,
                         bool start_in_quote, const CsvParseOptions& options,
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

    const std::size_t max_chunks = data.size() / 4096;
    if (IsParallelDisabled() || data.size() < options.min_parallel_bytes ||
        max_chunks <= 1 || options.num_threads == 1) {
      State state = init_state();
      ParseSequential(data, options,
                      [&](const CsvRowView& row) { consume_row(state, row); });
      return state;
    }

    const std::size_t pool_limit = ParallelWorkerCount(max_chunks);
    const std::size_t requested =
        options.num_threads == 0
            ? pool_limit
            : (options.num_threads < pool_limit ? options.num_threads
                                                : pool_limit);
    const std::size_t num_chunks =
        requested < max_chunks ? requested : max_chunks;
    if (num_chunks <= 1) {
      State state = init_state();
      ParseSequential(data, options,
                      [&](const CsvRowView& row) { consume_row(state, row); });
      return state;
    }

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
    std::vector<uint8_t> chunk_parity(num_chunks, 0);
    std::vector<std::exception_ptr> chunk_errors(num_chunks);

    // Phase 1: Speculative parallel parse via the shared ParallelPool (no raw
    // std::thread spawning, exception-safe across worker callbacks).
    (void)RunParallelTasks(num_chunks, [&](std::size_t idx) {
      try {
        State& st = chunk_states[idx];
        const bool parity =
            ParseChunk(data, boundaries[idx], boundaries[idx + 1], idx == 0,
                       /*start_in_quote=*/false, options,
                       [&](const CsvRowView& row) { consume_row(st, row); });
        chunk_parity[idx] = parity ? 1 : 0;
      } catch (...) {
        chunk_errors[idx] = std::current_exception();
      }
    });
    for (const std::exception_ptr& err : chunk_errors) {
      if (err != nullptr) {
        std::rethrow_exception(err);
      }
    }

    // Phase 2: O(T) prefix-XOR reconciliation of true starting quote states.
    // Re-parse only chunks whose speculative start_in_quote == false was wrong.
    bool running_in_quote = false;
    std::vector<std::size_t> mispredicted_chunks;
    for (std::size_t i = 0; i < num_chunks; ++i) {
      if (i > 0 && running_in_quote) {
        mispredicted_chunks.push_back(i);
      }
      running_in_quote = (running_in_quote != (chunk_parity[i] != 0));
    }

    if (!mispredicted_chunks.empty()) {
      for (std::size_t idx : mispredicted_chunks) {
        chunk_states[idx] = init_state();
        State& st = chunk_states[idx];
        (void)ParseChunk(data, boundaries[idx], boundaries[idx + 1],
                         /*is_first_chunk=*/false,
                         /*start_in_quote=*/true, options,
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
