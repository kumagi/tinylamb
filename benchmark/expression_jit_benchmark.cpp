/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/value_type.hpp"
#include "executor/detail/high_program.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/jit.hpp"
#include "expression/lamb_scalar.hpp"
#include "expression/tile_view.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace {

using Clock = std::chrono::steady_clock;
using tinylamb::BinaryExpressionExp;
using tinylamb::BinaryOperation;
using tinylamb::BytecodeCompiler;
using tinylamb::BytecodeProgram;
using tinylamb::Column;
using tinylamb::ColumnName;
using tinylamb::ColumnValueExp;
using tinylamb::ColumnVector;
using tinylamb::ConstantValueExp;
using tinylamb::DataChunk;
using tinylamb::Expression;
using tinylamb::JitInt64Kernels;
using tinylamb::LambLiteralFrame;
using tinylamb::LambProjectionStage;
using tinylamb::LambScalar;
using tinylamb::Row;
using tinylamb::Schema;
using tinylamb::TileArena;
using tinylamb::TileArenaBilling;
using tinylamb::TileView;
using tinylamb::TileViewFromDataChunk;
using tinylamb::Value;
using tinylamb::ValueType;

template <class Fn>
double MeasureMedianMs(Fn&& fn, size_t reps, uint64_t expected,
                       uint64_t& sink) {
  constexpr size_t kSamples = 7;
  std::vector<double> times;
  times.reserve(kSamples);
  auto check = [&](uint64_t got) {
    if (got != expected) {
      throw std::runtime_error(
          "benchmark mismatch: got=" + std::to_string(got) +
          " expected=" + std::to_string(expected));
    }
    return got;
  };
  sink += check(fn());
  for (size_t s = 0; s < kSamples; ++s) {
    const auto t0 = Clock::now();
    uint64_t acc = 0;
    for (size_t r = 0; r < reps; ++r) {
      asm volatile("" ::: "memory");
      acc += check(fn());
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

void PrintRow(std::string_view label, size_t rows, uint64_t hits, double ast_ms,
              double bc_ms, double jit_ms, double compile_ms) {
  const double vs_ast = ast_ms / std::max(1e-6, jit_ms);
  const double vs_bc = bc_ms / std::max(1e-6, jit_ms);
  const double mrows_s =
      (static_cast<double>(rows) / 1e6) / (std::max(1e-6, jit_ms) / 1e3);
  std::cout << std::left << std::setw(28) << label << " | " << std::right
            << "flat | " << std::setw(8) << hits << " | " << std::fixed
            << std::setprecision(3) << std::setw(7) << ast_ms << " | "
            << std::setw(7) << bc_ms << " | " << std::setw(7) << jit_ms << " | "
            << std::setprecision(2) << std::setw(6) << vs_ast << "x | "
            << std::setw(5) << vs_bc << "x | " << std::setprecision(1)
            << std::setw(7) << mrows_s << " | " << std::setprecision(2)
            << std::setw(6) << compile_ms << "\n";
}

}  // namespace

int main(int argc, char** argv) try {
  size_t rows = 100000;
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg(argv[i]);
    if (arg == "-h" || arg == "--help") {
      std::cout << "Usage: tinylamb_expression_jit_benchmark [--rows N]\n";
      return 0;
    }
    if (arg == "--rows" && i + 1 < argc) {
      rows = std::stoull(argv[++i]);
    }
  }

  if (!JitInt64Kernels::Available()) {
    std::cerr << "LLVM ORC JIT is not enabled in this build.\n";
    return 1;
  }

  if (rows > UINT32_MAX) throw std::invalid_argument("too many filter rows");

  Schema schema("bench", {Column(ColumnName("a"), ValueType::kInt64),
                          Column(ColumnName("b"), ValueType::kInt64),
                          Column(ColumnName("c"), ValueType::kInt64)});
  std::vector<int64_t> a(rows);
  std::vector<int64_t> b(rows);
  std::vector<int64_t> c(rows);
  std::vector<Row> row_storage;
  row_storage.reserve(rows);
  for (size_t i = 0; i < rows; ++i) {
    a[i] = static_cast<int64_t>((i * 17U + 3U) % 1000U);
    b[i] = static_cast<int64_t>((i * 31U + 7U) % 500U);
    c[i] = static_cast<int64_t>((i * 13U + 11U) % 200U);
    row_storage.emplace_back(
        std::vector<Value>{Value(a[i]), Value(b[i]), Value(c[i])});
  }

  DataChunk chunk(schema, rows);
  chunk.ColumnAt(0).AppendIntBatch(ValueType::kInt64, false, a.data(), nullptr,
                                   rows);
  chunk.ColumnAt(1).AppendIntBatch(ValueType::kInt64, false, b.data(), nullptr,
                                   rows);
  chunk.ColumnAt(2).AppendIntBatch(ValueType::kInt64, false, c.data(), nullptr,
                                   rows);
  chunk.CommitBatchAppend(rows);
  TileArena tile_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  if (!TileViewFromDataChunk(chunk, tile_arena, &tile).ok())
    throw std::runtime_error("Failed to convert benchmark chunk to TileView");

  // Filter predicate: (a >= 250 AND b < 200) OR c = 42
  auto predicate = [](int64_t lower) -> Expression {
    return BinaryExpressionExp(
        BinaryExpressionExp(
            BinaryExpressionExp(ColumnValueExp(ColumnName("a")),
                                BinaryOperation::kGreaterThanEquals,
                                ConstantValueExp(Value(lower))),
            BinaryOperation::kAnd,
            BinaryExpressionExp(ColumnValueExp(ColumnName("b")),
                                BinaryOperation::kLessThan,
                                ConstantValueExp(Value(int64_t{200})))),
        BinaryOperation::kOr,
        BinaryExpressionExp(ColumnValueExp(ColumnName("c")),
                            BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{42}))));
  };
  const Expression pred = predicate(250);
  std::optional<BytecodeProgram> bc = BytecodeCompiler::Compile(
      pred, schema, BytecodeCompiler::Context::kFilter);
  auto elapsed_ms = [](Clock::time_point start) {
    return std::chrono::duration<double, std::milli>(Clock::now() - start)
        .count();
  };
  auto bind = [&](const Expression& expr) {
    LambLiteralFrame literals;
    auto item =
        LambProjectionStage::Match(std::nullopt, expr, schema, &literals);
    if (!item) throw std::runtime_error("Failed to bind filter stage");
    auto kernel = JitInt64Kernels::CompileStage(
        std::span<const LambScalar* const>{}, &item->program);
    if (!kernel) throw std::runtime_error("Failed to compile filter stage");
    std::vector<LambScalar::Input> inputs;
    if (!BindStageInputs(tile, *item, inputs))
      throw std::runtime_error("Failed to bind filter inputs");
    return std::pair{
        LambProjectionStage::Bound{std::move(*item), std::move(literals),
                                   std::move(kernel)},
        std::move(inputs)};
  };
  if (!bc) throw std::runtime_error("Failed to compile bytecode filter");

  auto run_ast = [&]() -> uint64_t {
    uint64_t hits = 0;
    for (const Row& r : row_storage) {
      Value v = pred->TryEvaluate(r, schema).MoveValue();
      if (!v.IsNull() && v.Truthy()) {
        ++hits;
      }
    }
    return hits;
  };
  auto run_bc = [&]() -> uint64_t {
    ColumnVector res = bc->TryEvaluateBatch(chunk).MoveValue();
    const auto& ints = res.IntegerData();
    uint64_t hits = 0;
    for (size_t i = 0; i < rows; ++i) {
      hits += static_cast<uint64_t>(ints[i] != 0);
    }
    return hits;
  };

  std::vector<uint32_t> selected(rows);
  auto execute = [&](const auto& binding) {
    const auto& [stage, inputs] = binding;
    auto hits = stage.kernel->RunStage(std::span<const LambScalar::Output>{},
                                       nullptr, rows, inputs.data(),
                                       stage.literals.data(), selected.data());
    if (hits > rows) throw std::runtime_error("JIT filter failed");
    return hits;
  };
  // Check the exact ordered selection outside the timed loop. Equal counts
  // alone would miss a stale binding that accepted a different set of rows.
  auto verify = [&](const Expression& expr, uint64_t hits) {
    size_t next = 0;
    for (size_t i = 0; i < rows; ++i) {
      auto v = expr->TryEvaluate(row_storage[i], schema).MoveValue();
      if (v.IsNull() || !v.Truthy()) continue;
      if (next >= hits || selected[next++] != i)
        throw std::runtime_error("JIT selection differs from AST at row " +
                                 std::to_string(i));
    }
    if (next != hits) throw std::runtime_error("Unexpected trailing JIT rows");
  };

  const uint64_t expected = run_ast();
  uint64_t sink = 0;
  const double ast_ms = MeasureMedianMs(run_ast, 3, expected, sink);
  const double bc_ms = MeasureMedianMs(run_bc, 5, expected, sink);
  // CompileStage materializes the kernel during binding. CompileMilliseconds
  // reports the resident module's compile cost even on a cache hit.
  const auto bind_start = Clock::now();
  auto cold = bind(pred);
  const double bind_ms = elapsed_ms(bind_start);
  const double compile_ms = cold.first.kernel->CompileMilliseconds();
  const auto first_start = Clock::now();
  const auto first_hits = execute(cold);
  const double first_ms = elapsed_ms(first_start);
  verify(pred, first_hits);
  const auto rebind_start = Clock::now();
  auto rebound = bind(pred);
  const double rebind_ms = elapsed_ms(rebind_start);
  const double cached_compile_ms = rebound.first.kernel->CompileMilliseconds();
  auto run_jit = [&] { return execute(rebound); };
  const double jit_ms = MeasureMedianMs(run_jit, 10, expected, sink);
  verify(pred, expected);

  // A different literal must not overwrite either live binding.
  const Expression changed = predicate(750);
  const auto alternate = bind(changed);
  verify(changed, execute(alternate));
  verify(pred, execute(cold));
  verify(pred, execute(rebound));

  std::cout << "Benchmark                    | Mode |     Hits |  AST ms |   "
               "BC ms |  "
               "JIT ms |  vsAST | vsBC  | Mrows/s | CompMs\n"
               "-----------------------------+------+----------+---------+-----"
               "----+--"
               "-------+--------+-------+---------+-------\n";
  PrintRow("Filter (a>=250&b<200) OR c=42", rows, expected, ast_ms, bc_ms,
           jit_ms, compile_ms);
  std::cout << std::fixed << std::setprecision(6) << "rows=" << rows
            << " bind_ms=" << bind_ms << " first_filter_ms=" << first_ms
            << " compile_ms=" << compile_ms << " rebind_ms=" << rebind_ms
            << " warm_filter_ms=" << jit_ms
            << " cached_compile_ms=" << cached_compile_ms << "\n";

  std::cerr << "checksum=" << sink << "\n";
  return 0;
} catch (const std::exception& e) {
  std::cerr << "Fatal error: " << e.what() << "\n";
  return 1;
}
