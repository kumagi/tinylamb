/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_BYTECODE_HPP
#define TINYLAMB_EXPRESSION_BYTECODE_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "common/status_or.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {

struct CompiledInConstantSet;

enum class BytecodeOp : uint8_t {
  kLoadColumn,
  kLoadConstant,
  kBinaryInt64,
  kBinaryDouble,
  kBinaryVarchar,
  kBinaryDate,
  kBinaryNumeric,
  kUnaryInt64,
  kUnaryDouble,
  kUnaryNumeric,
  kJumpIfFalse,
  kJumpIfTrue,
  kJumpIfNotNull,
  kJump,
  // EXTRACT(year|month|day|hour|minute|second FROM date|timestamp):
  // operand selects 0=year, 1=month, 2=day, 3=hour, 4=minute, 5=second.
  kExtractDatePart,
  // TIMESTAMP_TRUNC(ts, 'second'|'minute'|'hour'|'day') in default TZ:
  // operand selects 0=second, 1=minute, 2=hour, 3=day.
  kTimestampTrunc,
  kByteLength,
  kCharLength,
  kAbs,
  // Discards/dups stack element `operand` slots below top.
  kPop,
  kDup,
  kCast,
  // Lean proof: lean/TinylambOpt/PredicateAndRelationalLowering.lean
  //   (in_const_set_3vl_sound)
  kInStringSet,
  kInInt64Set,
  // Lean proof: lean/TinylambOpt/PredicateAndRelationalLowering.lean
  //   (ascii_substr_1based_slice_sound)
  kSubstr,
  // Lean proof: lean/TinylambOpt/SimdInRange.lean
  //   (simd_in_range_sound, int64_range_lowering)
  kInt64InRange,
  // Lean proof: lean/TinylambOpt/ResearchProofs/ReciprocalDivMod.lean
  //   (est_bounds, sound)
  kDivInt64Const,
  kModInt64Const,
  // Lean proof: lean/TinylambOpt/ResearchProofs/RowInMask.lean (sound)
  kRowInMask,
  kRound,
};

// Lean proof: lean/TinylambOpt/ResearchProofs/RowInMask.lean (sound)
struct RowInMaskSpec {
  struct Column {
    uint64_t null_mask{0};
    uint64_t non_null_mask{0};
    std::array<int64_t, 64> values{};
  };
  struct Chunk {
    uint64_t enabled{0};
    uint32_t count{0};
    std::vector<Column> columns;
  };
  uint32_t num_fields{0};
  std::vector<Chunk> chunks;
};

struct Int64RangeSpec {
  int64_t lo{0};
  int64_t hi{0};
  ValueType expected_type{ValueType::kInt64};

  // Callers must ensure lo <= hi; unsigned subtraction avoids signed overflow.
  [[nodiscard]] bool Contains(int64_t x) const noexcept {
    const auto ux = static_cast<uint64_t>(x);
    const auto ulo = static_cast<uint64_t>(lo);
    const uint64_t uwidth = static_cast<uint64_t>(hi) - ulo;
    return (ux - ulo) <= uwidth;
  }
};

struct ReciprocalDivModSpec {
  int64_t divisor{1};
  uint64_t abs_d{1};
  uint64_t recip{0};

  static ReciprocalDivModSpec FromDivisor(int64_t d) noexcept {
    const uint64_t ad = (d < 0) ? (uint64_t{0} - static_cast<uint64_t>(d))
                                : static_cast<uint64_t>(d);
    const uint64_t r =
        (ad >= 2)
            ? static_cast<uint64_t>(((__uint128_t{1} << 64) + ad - 1) / ad)
            : 0;
    return {.divisor = d, .abs_d = ad, .recip = r};
  }

  [[nodiscard]] uint64_t AbsQuot(uint64_t ax) const noexcept {
    auto q =
        static_cast<uint64_t>((static_cast<__uint128_t>(ax) * recip) >> 64);
    return (static_cast<__uint128_t>(q) * abs_d > ax) ? (q - 1) : q;
  }

  [[nodiscard]] int64_t Div(int64_t x) const noexcept {
    const bool x_neg = x < 0;
    const uint64_t ax = x_neg ? (uint64_t{0} - static_cast<uint64_t>(x))
                              : static_cast<uint64_t>(x);
    const uint64_t q = AbsQuot(ax);
    const bool q_neg = x_neg != (divisor < 0);
    return static_cast<int64_t>(q_neg ? (uint64_t{0} - q) : q);
  }

  [[nodiscard]] int64_t Mod(int64_t x) const noexcept {
    const bool x_neg = x < 0;
    const uint64_t ax = x_neg ? (uint64_t{0} - static_cast<uint64_t>(x))
                              : static_cast<uint64_t>(x);
    const uint64_t r = ax - (AbsQuot(ax) * abs_d);
    return static_cast<int64_t>(x_neg ? (uint64_t{0} - r) : r);
  }
};

struct StringSetSpec {
  struct Slot {
    uint64_t hash{0};
    uint32_t offset{std::numeric_limits<uint32_t>::max()};
    uint32_t len{0};
  };
  std::string arena;
  std::vector<Slot> table;
  uint32_t mask{0};
  bool has_null{false};
  bool non_empty{false};

  [[nodiscard]] static uint64_t HashView(std::string_view sv) noexcept {
    uint64_t h = 14695981039346656037ULL;
    for (const char c : sv) {
      h ^= static_cast<unsigned char>(c);
      h *= 1099511628211ULL;
    }
    h ^= h >> 33U;
    return h;
  }

  [[nodiscard]] bool Contains(std::string_view sv) const noexcept;
};

struct CastSpec {
  std::string target_type_name;
  ValueType target_value_type{ValueType::kNull};
  bool return_null_on_error{false};
};

struct RoundSpec {
  enum class Mode : uint8_t { kRound, kTrunc, kTruncate };
  int64_t digits{0};
  Mode mode{Mode::kRound};
};

struct BytecodeInstruction {
  BytecodeOp opcode;
  uint16_t operand{0};
  BinaryOperation binary{BinaryOperation::kAdd};
  UnaryOperation unary{UnaryOperation::kNot};
  // Relative jump target (D7): positive = forward, negative = backward.
  // Held in a dedicated int32_t field; only the control-flow ops read it.
  int32_t jump_target{0};
};

struct BytecodeColumnView {
  enum class Encoding : uint8_t {
    kFlat = 0,
    kConstant = 1,
    kFrameOfReference = 2,
    kDictionary = 3,
  };

  static constexpr uint32_t kNullDictCode = UINT32_MAX;
  static constexpr uint8_t kNarrowNullCode = 0xFFU;

  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
  bool is_interval{false};
  bool is_uniform{true};
  bool has_null{false};
  const uint8_t* nulls{nullptr};
  const int64_t* ints{nullptr};
  const double* doubles{nullptr};
  const int64_t* raw_double_bits{nullptr};
  const std::string_view* strings{nullptr};
  const Value* fallback{nullptr};

  // Zero-copy compressed / constant descriptors (encoding != Encoding::kFlat).
  Encoding encoding{Encoding::kFlat};
  // Encoding::kConstant state.
  bool const_is_null{true};
  int64_t const_int{0};
  double const_double{0.0};
  std::string_view const_string{};
  // Encoding::kFrameOfReference state (`nulls` carries optional borrowed
  // nulls).
  uint8_t for_width{0};
  int64_t for_base{0};
  const uint8_t* for_bytes{nullptr};
  // Encoding::kDictionary state (`nulls` carries optional borrowed nulls).
  const uint8_t* dict_codes_u8{nullptr};
  const uint32_t* dict_codes_u32{nullptr};
  size_t dict_code_count{0};
  size_t dict_entry_count{0};
  const int64_t* dict_ints{nullptr};
  const double* dict_doubles{nullptr};
  const std::string* dict_strings{nullptr};
  const uint64_t* dict_flat_str_offsets{nullptr};
  const char* dict_flat_str_bytes{nullptr};
  size_t dict_flat_str_bytes_size{0};

  [[nodiscard]] bool IsFlat() const noexcept {
    return encoding == Encoding::kFlat;
  }

  [[nodiscard]] int64_t ForIntAt(size_t row_idx) const noexcept {
    switch (for_width) {
      case 0:
        return for_base;
      case 1:
        return static_cast<int64_t>(static_cast<uint64_t>(for_base) +
                                    for_bytes[row_idx]);
      case 2: {
        uint16_t v = 0;
        std::memcpy(&v, for_bytes + (row_idx * sizeof(v)), sizeof(v));
        return static_cast<int64_t>(static_cast<uint64_t>(for_base) + v);
      }
      case 4: {
        uint32_t v = 0;
        std::memcpy(&v, for_bytes + (row_idx * sizeof(v)), sizeof(v));
        return static_cast<int64_t>(static_cast<uint64_t>(for_base) + v);
      }
      case 8: {
        int64_t v = 0;
        std::memcpy(&v, for_bytes + (row_idx * sizeof(v)), sizeof(v));
        return v;
      }
      default:
        return 0;
    }
  }

  [[nodiscard]] uint32_t CheckedDictCodeAt(size_t row_idx) const noexcept {
    if (row_idx >= dict_code_count) {
      return kNullDictCode;
    }
    uint32_t code = kNullDictCode;
    if (dict_codes_u8 != nullptr) {
      if (has_null && ((nulls != nullptr && nulls[row_idx] != 0) ||
                       dict_codes_u8[row_idx] == kNarrowNullCode)) {
        return kNullDictCode;
      }
      code = dict_codes_u8[row_idx];
    } else if (dict_codes_u32 != nullptr) {
      code = dict_codes_u32[row_idx];
    } else {
      return kNullDictCode;
    }
    return code < dict_entry_count ? code : kNullDictCode;
  }

  [[nodiscard]] std::string_view DictStringAt(uint32_t code) const noexcept {
    if (code >= dict_entry_count) {
      return {};
    }
    if (dict_flat_str_offsets != nullptr) {
      const uint64_t b = dict_flat_str_offsets[code];
      const uint64_t e = dict_flat_str_offsets[code + 1];
      if (b >= e || e > dict_flat_str_bytes_size) {
        return {};
      }
      return {dict_flat_str_bytes + b, static_cast<size_t>(e - b)};
    }
    if (dict_strings != nullptr) {
      return dict_strings[code];
    }
    return {};
  }
};

struct BytecodeColumnSink {
  size_t initial_rows{0};
  ValueType type{ValueType::kNull};
  bool is_uniform{true};
  bool is_unsigned{false};
  bool is_interval{false};
  bool has_null{false};
  bool may_borrow_constant_strings{false};
  std::vector<uint8_t>* nulls{nullptr};
  std::vector<int64_t>* ints{nullptr};
  std::vector<double>* doubles{nullptr};
  std::vector<std::string_view>* strings{nullptr};
  std::vector<Value>* fallback{nullptr};
};

class BytecodeProgram {
 public:
  [[nodiscard]] StatusOr<ColumnVector> TryEvaluateBatch(
      const DataChunk& input) const;
  [[nodiscard]] ColumnVector EvaluateBatch(const DataChunk& input) const;
  [[nodiscard]] StatusOr<Value> TryEvaluateRow(const Row& row) const;
  [[nodiscard]] Value EvaluateRow(const Row& row) const;

  enum class FastEval { kDone, kUnsupported, kError };
  // Boxing-free row interpreter; kUnsupported falls back to canonical VM.
  // An optional second row extends the slot space without copying either row.
  [[nodiscard]] FastEval TryEvaluateRowFast(const Row& row, Value* out,
                                            Status* error,
                                            const Row* tail = nullptr) const;
  // Probe two logical positions without collecting unreferenced columns.
  // Absence requests the normal evaluator, including its error policy.
  [[nodiscard]] std::optional<bool> TryMatchPair(const DataChunk& left,
                                                 size_t left_row,
                                                 const DataChunk& right,
                                                 size_t right_row) const;
  // Vectorized SoA columnar evaluation; restores sink sizes on non-kDone.
  [[nodiscard]] FastEval TryEvaluateColumnarBatch(
      std::span<const BytecodeColumnView> cols, const uint32_t* sel,
      size_t row_count, BytecodeColumnSink* sink, Status* error) const;
  [[nodiscard]] bool FastInterpretable() const { return fast_interpretable_; }
  [[nodiscard]] const std::vector<BytecodeInstruction>& Instructions() const {
    return instructions_;
  }
  [[nodiscard]] const std::vector<Value>& Constants() const {
    return constants_;
  }
  [[nodiscard]] ValueType ResultType() const { return result_type_; }
  void AddInstruction(BytecodeInstruction instruction) {
    instructions_.push_back(instruction);
  }
  // D7: the compiler emits a conditional jump before knowing the target,
  // then patches it once the short-circuit label is reached.
  [[nodiscard]] size_t Size() const { return instructions_.size(); }
  // Returns false (leaving the program unchanged) for an out-of-range index,
  // e.g. when a compiler bug patches a label before emitting its instruction.
  bool SetJumpTarget(size_t index, int32_t relative_offset) {
    if (index >= instructions_.size()) {
      return false;
    }
    instructions_[index].jump_target = relative_offset;
    return true;
  }
  bool AddConstant(Value value, uint16_t* offset) {
    const bool is_text =
        value.type == ValueType::kVarChar || value.type == ValueType::kBytes;
    if (!AppendSideTable(&constants_, std::move(value), offset)) {
      return false;
    }
    has_varchar_constant_ = has_varchar_constant_ || is_text;
    return true;
  }
  bool AddCast(CastSpec spec, uint16_t* offset) {
    return AppendSideTable(&casts_, std::move(spec), offset);
  }
  [[nodiscard]] const std::vector<CastSpec>& Casts() const { return casts_; }
  bool AddStringSet(StringSetSpec spec, uint16_t* offset) {
    return AppendSideTable(&string_sets_, std::move(spec), offset);
  }
  [[nodiscard]] const std::vector<StringSetSpec>& StringSets() const {
    return string_sets_;
  }
  bool AddIntSet(std::shared_ptr<const CompiledInConstantSet> spec,
                 uint16_t* offset) {
    return spec != nullptr &&
           AppendSideTable(&int_sets_, std::move(spec), offset);
  }
  [[nodiscard]] const std::vector<std::shared_ptr<const CompiledInConstantSet>>&
  IntSets() const {
    return int_sets_;
  }
  void MarkHasSubstr() { has_substr_ = true; }
  [[nodiscard]] bool HasSubstr() const { return has_substr_; }
  bool AddInt64Range(Int64RangeSpec spec, uint16_t* offset) {
    return AppendSideTable(&int64_ranges_, spec, offset);
  }
  [[nodiscard]] const std::vector<Int64RangeSpec>& Int64Ranges() const {
    return int64_ranges_;
  }
  bool AddReciprocal(ReciprocalDivModSpec spec, uint16_t* offset) {
    return AppendSideTable(&reciprocals_, spec, offset);
  }
  [[nodiscard]] const std::vector<ReciprocalDivModSpec>& Reciprocals() const {
    return reciprocals_;
  }
  bool AddRowInMask(RowInMaskSpec spec, uint16_t* offset) {
    return AppendSideTable(&row_in_masks_, std::move(spec), offset);
  }
  [[nodiscard]] const std::vector<RowInMaskSpec>& RowInMasks() const {
    return row_in_masks_;
  }
  bool AddRound(RoundSpec spec, uint16_t* offset) {
    return AppendSideTable(&rounds_, spec, offset);
  }
  [[nodiscard]] const std::vector<RoundSpec>& Rounds() const { return rounds_; }
  void SetResultType(ValueType type) { result_type_ = type; }
  void SetFastInterpretable(bool fast) { fast_interpretable_ = fast; }

 private:
  friend class BytecodeCompiler;
  template <typename T>
  static bool AppendSideTable(std::vector<T>* vec, T item, uint16_t* offset) {
    if (vec->size() >= std::numeric_limits<uint16_t>::max()) {
      return false;
    }
    vec->push_back(std::move(item));
    *offset = static_cast<uint16_t>(vec->size() - 1);
    return true;
  }
  template <typename LoadColumnFn>
  [[nodiscard]] Status EvaluateCanonicalRow(std::vector<Value>* stack,
                                            LoadColumnFn&& load_col) const;
  [[nodiscard]] bool TryEvaluateBatchVectorized(const DataChunk& input,
                                                ColumnVector* out) const;
  std::vector<BytecodeInstruction> instructions_;
  std::vector<Value> constants_;
  bool has_varchar_constant_{false};
  std::vector<CastSpec> casts_;
  std::vector<StringSetSpec> string_sets_;
  std::vector<std::shared_ptr<const CompiledInConstantSet>> int_sets_;
  std::vector<Int64RangeSpec> int64_ranges_;
  std::vector<ReciprocalDivModSpec> reciprocals_;
  std::vector<RowInMaskSpec> row_in_masks_;
  std::vector<RoundSpec> rounds_;
  ValueType result_type_{ValueType::kNull};
  bool fast_interpretable_{false};
  bool has_substr_{false};
};

// Exact schema/operator/current-literal identity for bounded, context-free
// scalar caches. Unsupported/context-bearing trees decline. A retained AST
// must snapshot its literals with FreezeScalarBindings first.
[[nodiscard]] std::optional<std::string> ScalarExpressionCacheKey(
    const std::vector<Expression>& expressions, const Schema& schema);
[[nodiscard]] Expression FreezeScalarBindings(const Expression& expression);

class BytecodeCompiler {
 public:
  // Context partitions CompileRowCached; both keep truthiness-only rules off.
  enum class Context { kValue, kFilter };
  [[nodiscard]] static std::optional<BytecodeProgram> Compile(
      const Expression& expression, const Schema& schema,
      Context context = Context::kValue);
  [[nodiscard]] static std::optional<BytecodeProgram> CompileRowCached(
      const Expression& expression, const Schema& schema,
      Context context = Context::kValue);
};

[[nodiscard]] uint8_t BytecodeOptToggleBits() noexcept;
[[nodiscard]] bool BytecodeEnabled();
// Thread-safe runtime toggle; prefer over setenv/unsetenv during queries.
void SetBytecodeDisabledForProcess(bool disabled);
[[nodiscard]] StatusOr<Value> TryEvaluateRowAuto(const BytecodeProgram& program,
                                                 const Row& row);
[[nodiscard]] bool AuditIsErrorFreePredicateForOrdering(const Expression& expr,
                                                        const Schema& schema);

}  // namespace tinylamb
#endif
