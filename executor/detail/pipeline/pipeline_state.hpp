/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_PIPELINE_PIPELINE_STATE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_PIPELINE_PIPELINE_STATE_HPP

#include <variant>

#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"

namespace tinylamb {
struct PipelineSlots;

// Prototypes are symbols during lowering. Slot zero denotes an absent
// operand. Each activation allocates one dense array, not a new symbol table.
struct PipelineStatePlan {
  using State = std::variant<
      std::monostate, std::shared_ptr<PipelineSource>,
      std::shared_ptr<PipelineOperator>, std::shared_ptr<PipelineSink>,
      std::shared_ptr<OocHashJoinContext>, std::shared_ptr<OocCrossJoinContext>,
      std::shared_ptr<OocSetOpCoordinator>, std::shared_ptr<OocSharedCteState>,
      std::shared_ptr<OocFreeJoinState>>;
  struct Stage {
    size_t source{}, sink{}, output{};
    std::vector<size_t> operators;
    uint64_t producer{};
  };
  struct Init {
    uint64_t producer;
    std::function<void(PipelineSlots&)> run;
  };
  std::unordered_map<State, size_t> symbols;
  std::vector<Init> initialize;
  std::vector<Stage> bindings;
  uint64_t current_producer{};

  size_t Declare(State prototype) {
    return symbols.try_emplace(std::move(prototype), symbols.size() + 1)
        .first->second;
  }
  template <class T>
  size_t Index(const std::shared_ptr<T>& p) const {
    if (!p) return 0;
    auto it = symbols.find(p);
    return it == symbols.end() ? std::numeric_limits<size_t>::max()
                               : it->second;
  }
  void Add(std::function<void(PipelineSlots&)> init) {
    initialize.push_back({current_producer, std::move(init)});
  }
  void BindStage(const PipelineStage& stage);
};

struct PipelineSlots {
  TransactionContext& txn;
  const std::shared_ptr<const PipelineFrame>& frame;
  const PipelineStatePlan& plan;
  std::vector<PipelineStatePlan::State> values;
  Status status{Status::kSuccess};

  template <class T>
  std::shared_ptr<T> Read(size_t index) {
    if (index == 0) return {};
    if (index < values.size()) {
      if (const auto* ptr = std::get_if<std::shared_ptr<T>>(&values[index]);
          ptr && *ptr)
        return *ptr;
    }
    status =
        StatusError(StatusCode::kInvalidArgument, "unbound Pipeline IR state");
    return {};
  }
  template <class T>
  std::shared_ptr<T> Get(const std::shared_ptr<T>& prototype) {
    // A symbol is assigned to exactly one constructor of the same type.
    const auto id = plan.Index(prototype);
    if constexpr (std::derived_from<T, PipelineSource>)
      return std::static_pointer_cast<T>(Read<PipelineSource>(id));
    else if constexpr (std::derived_from<T, PipelineOperator>)
      return std::static_pointer_cast<T>(Read<PipelineOperator>(id));
    else if constexpr (std::derived_from<T, PipelineSink>)
      return std::static_pointer_cast<T>(Read<PipelineSink>(id));
    else
      return Read<T>(id);
  }
  Expression Bind(const Expression& e);
  // Only immutable operands can be captured by value. Mutable inputs refer
  // to slots, including streams nested in joins and set operations.
  template <class T>
  std::shared_ptr<T> Bind(const std::shared_ptr<T>& v) {
    if constexpr (std::is_const_v<T>)
      return v;
    else
      return Get(v);
  }
  template <class T>
  T Bind(T v) {
    if constexpr (std::same_as<T, NamedExpression> ||
                  std::same_as<T, OocSortSink::KeySpec>)
      v.expression = Bind(v.expression);
    else if constexpr (std::same_as<T, OocSetOpInputStream>) {
      v.source = Get(v.source);
      v.operators = Bind(std::move(v.operators));
    } else if constexpr (std::same_as<T, std::optional<OocSetOpInputStream>>) {
      if (v) *v = Bind(std::move(*v));
    }
    return v;
  }
  template <class T>
  std::vector<T> Bind(std::vector<T> items) {
    if constexpr (!std::is_arithmetic_v<T>)
      for (auto& item : items) item = Bind(std::move(item));
    return items;
  }
};
}  // namespace tinylamb
#endif
