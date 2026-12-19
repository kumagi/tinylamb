/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/high_program.hpp"

#include <algorithm>
#include <sstream>
#include <unordered_map>
#include <utility>

#include "common/join_kind.hpp"
#include "executor/detail/high_access.hpp"
#include "executor/detail/high_utils.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/statement.hpp"
namespace tinylamb {
namespace {
using Mask = HighProgram::Mask;
const char* OpName(HighOp op) {
  switch (op) {
    case HighOp::kCommand:
      return "command";
    case HighOp::kVectorScan:
      return "vector_scan";
    case HighOp::kInvalid:
      return "invalid";
    case HighOp::kScan:
      return "scan";
    case HighOp::kIndexScan:
      return "indexscan";
    case HighOp::kIndexOnlyScan:
      return "indexonlyscan";
    case HighOp::kIndexSkipScan:
      return "indexskipscan";
    case HighOp::kBitmapScan:
      return "bitmapscan";
    case HighOp::kMultiIndexCoveringScan:
      return "multiindexcoveringscan";
    case HighOp::kMinMaxIndex:
      return "minmaxindex";
    case HighOp::kDelta:
      return "delta";
    case HighOp::kValues:
      return "values";
    case HighOp::kDummyScan:
      return "dummyscan";
    case HighOp::kEmpty:
      return "empty";
    case HighOp::kFilter:
      return "filter";
    case HighOp::kMap:
      return "map";
    case HighOp::kAlias:
      return "alias";
    case HighOp::kSlice:
      return "slice";
    case HighOp::kOrder:
      return "order";
    case HighOp::kIncrementalSort:
      return "incrementalsort";
    case HighOp::kTopN:
      return "topn";
    case HighOp::kDistinct:
      return "distinct";
    case HighOp::kUniqueAdjacent:
      return "uniqueadjacent";
    case HighOp::kSkipScanDistinct:
      return "skipscandistinct";
    case HighOp::kReduce:
      return "reduce";
    case HighOp::kWindow:
      return "window";
    case HighOp::kJoin:
      return "join";
    case HighOp::kMergeJoin:
      return "mergejoin";
    case HighOp::kBandJoin:
      return "bandjoin";
    case HighOp::kZigZagJoin:
      return "zigzagjoin";
    case HighOp::kLateMaterializationJoin:
      return "latematerializationjoin";
    case HighOp::kSet:
      return "set";
    case HighOp::kSample:
      return "sample";
    case HighOp::kUnnest:
      return "unnest";
    case HighOp::kApply:
      return "apply";
    case HighOp::kRecursiveCte:
      return "recursivecte";
  }
  return "invalid";
}
void All(Mask& mask) { std::ranges::fill(mask, uint8_t{1}); }

bool Opaque(const Expression& e, bool bound) {
  return e &&
         ((!bound && e->Type() == TypeTag::kQueryExp) ||
          e->Type() == TypeTag::kLambdaExp ||
          std::ranges::any_of(ExpressionChildren(e), [bound](const auto& kid) {
            return Opaque(kid, bound);
          }));
}

void Require(Mask& mask, const Schema& schema, const ColumnName& name) {
  const int offset = schema.Offset(name);
  if (offset < 0 || std::cmp_greater_equal(offset, mask.size())) {
    All(mask);
  } else {
    mask[static_cast<size_t>(offset)] = 1;
  }
}

void Read(Mask& mask, const Schema& schema, const Expression& e,
          const HighProgram::Node& node) {
  if (!e) return;
  if (Opaque(e, !node.regions.empty())) {
    All(mask);
    return;
  }
  for (const auto& col : e->TouchedColumns()) Require(mask, schema, col);
  for (const auto& r : node.regions) {
    for (auto slot : r.captures) {
      if (slot >= mask.size()) {
        All(mask);
        return;
      }
      mask[slot] = 1;
    }
  }
}

bool ValidOperands(const HighProgram::Node& n) {
  const auto arity = n.inputs.size();
  if (n.op != HighOp::kCommand && n.command) return false;
  switch (n.op) {
    case HighOp::kCommand: {
      if (arity || !n.command || n.schema.ColumnCount()) return false;
      const auto [op, mode] = *n.command;
      if (StatementTypeName(op) == "Unknown") return false;
      const bool write = op == StatementType::kInsert ||
                         op == StatementType::kUpdate ||
                         op == StatementType::kDelete;
      switch (mode) {
        case HighCommand::Mode::kStatement:
        case HighCommand::Mode::kExplain:
          // The SQL binder reports unsupported EXPLAIN targets without
          // performing their effects.
          return true;
        case HighCommand::Mode::kReplay:
          return write || op == StatementType::kSelect;
      }
      return false;
    }
    case HighOp::kVectorScan:
      return !arity && n.scan && n.scan->table && n.scan->vector_search &&
             n.scan->vector_search->query.IsVector() &&
             !n.scan->vector_search->index_name.empty() &&
             n.scan->vector_search->top_k;
    case HighOp::kIndexScan:
    case HighOp::kIndexOnlyScan:
    case HighOp::kSkipScanDistinct:
      if (!n.scan || !n.scan->index) return false;
      [[fallthrough]];
    case HighOp::kScan:
    case HighOp::kBitmapScan:
    case HighOp::kMultiIndexCoveringScan:
      return !arity && n.scan && n.scan->table &&
             std::ranges::all_of(n.scan->ranges, [](const auto& r) {
               return r.index != nullptr;
             });
    case HighOp::kValues:
      return !arity && n.rows;
    case HighOp::kInvalid:
      return false;
    case HighOp::kDelta:
      return !arity && !n.label.empty();
    case HighOp::kDummyScan:
    case HighOp::kEmpty:
      return !arity;
    case HighOp::kJoin:
      return n.join && (arity == 2 || (arity == 1 && n.join->table));
    case HighOp::kMergeJoin:
      return arity == 2;
    case HighOp::kBandJoin:
    case HighOp::kZigZagJoin:
      return arity == 2 && n.join;
    case HighOp::kLateMaterializationJoin:
      return arity == 1 && n.join;
    case HighOp::kAlias:
      return arity == 1 && n.source;
    case HighOp::kSample:
      return arity == 1 && n.source && n.source->sample;
    case HighOp::kUnnest:
      return arity <= 1 && n.source;
    case HighOp::kApply:
      return n.source &&
             arity == size_t(n.source->has_outer) + n.source->has_inner;
    case HighOp::kRecursiveCte:
      return n.source && arity <= 2;
    case HighOp::kSet:
      return true;
    default:
      return arity == 1;
  }
}
}  // namespace

HighProgram::HighProgram(std::vector<Node> instructions)
    : nodes_(std::move(instructions)) {
  if (nodes_.empty()) return;
  size_t index = 0;
  for (auto& n : nodes_) {
    auto fail = [&](const std::string& reason) {
      status_ = StatusError(StatusCode::kInvalidArgument,
                            "HighIR %" + std::to_string(index) + " " +
                                OpName(n.op) + ": " + reason);
    };
    if (!n.regions.empty() || n.feedback || n.recursion) {
      fail("region edges must be bound by the program");
      return;
    }
    if (n.op == HighOp::kCommand && nodes_.size() != 1) {
      fail("a statement effect must be the entire program");
      return;
    }
    if (!ValidOperands(n)) {
      fail("invalid input count or missing binding");
      return;
    }
    n.projection.clear();
    n.live.assign(n.schema.ColumnCount(), 0);
    for (auto& edge : n.inputs) {
      if (edge.producer >= index) {
        fail("input does not precede its use");
        return;
      }
      edge.keys.clear();
      edge.required.assign(nodes_[edge.producer].schema.ColumnCount(), 0);
    }
    if (auto st = BindOperands(n); !st.ok()) {
      fail(st.GetMessage());
      return;
    }
    ++index;
  }
  output_.producer = nodes_.size() - 1;
  EliminateRedundantFilters();
  AnalyzeLiveness();
}

namespace {

Expression CanonicalizeSlotExpr(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Schema& schema) {
  if (!expr) {
    return nullptr;
  }
  switch (expr->Type()) {
    case TypeTag::kQueryExp:
    case TypeTag::kAggregateExp:
    case TypeTag::kWindowFunctionExp:
      return nullptr;
    case TypeTag::kColumnValue: {
      if (expr->AsColumnValue().GetColumnName().schema == "__tinylamb_param") {
        return nullptr;
      }
      const auto slot = high_detail::ResolveColumnExprOffset(schema, expr);
      if (!slot || *slot >= schema.ColumnCount()) {
        return nullptr;
      }
      return ColumnValueExp(ColumnName("", "#" + std::to_string(*slot)));
    }
    default:
      break;
  }
  auto kids = ExpressionChildren(expr);
  if (kids.empty()) {
    return expr;
  }
  for (Expression& kid : kids) {
    kid = CanonicalizeSlotExpr(kid, schema);
    if (!kid) {
      return nullptr;
    }
  }
  return WithExpressionChildren(expr, std::move(kids));
}

Expression ShiftSlotExpr(  // NOLINT(misc-no-recursion)
    const Expression& expr, size_t offset) {
  if (!expr || offset == 0) {
    return expr;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const auto& col = expr->AsColumnValue().GetColumnName();
    if (!col.name.empty() && col.name[0] == '#') {
      const size_t slot = std::stoull(col.name.substr(1));
      return ColumnValueExp(
          ColumnName("", "#" + std::to_string(slot + offset)));
    }
    return expr;
  }
  auto kids = ExpressionChildren(expr);
  if (kids.empty()) {
    return expr;
  }
  for (Expression& kid : kids) {
    kid = ShiftSlotExpr(kid, offset);
  }
  return WithExpressionChildren(expr, std::move(kids));
}

}  // namespace

void HighProgram::EliminateRedundantFilters() {
  using PredMap = std::unordered_map<std::string, Expression>;
  std::vector<PredMap> guaranteed(nodes_.size());

  auto add_pred = [](PredMap& dst, const Expression& slot_expr) {
    if (!slot_expr) {
      return;
    }
    dst.emplace(slot_expr->ToString(), slot_expr);
  };

  for (size_t i = 0; i < nodes_.size(); ++i) {
    Node& n = nodes_[i];
    PredMap& cur = guaranteed[i];
    switch (n.op) {
      case HighOp::kFilter: {
        if (n.inputs.empty()) {
          break;
        }
        const size_t src = n.inputs[0].producer;
        if (nodes_[src].schema.ColumnCount() != n.schema.ColumnCount()) {
          break;
        }
        cur = guaranteed[src];
        if (!n.predicate) {
          break;
        }
        std::vector<Expression> conjuncts = SplitConjuncts(n.predicate);
        std::vector<Expression> kept;
        kept.reserve(conjuncts.size());
        bool dropped_any = false;
        for (const Expression& c : conjuncts) {
          if (!c) {
            continue;
          }
          Expression canon = nullptr;
          if (!ContainsVolatileCall(c)) {
            canon = CanonicalizeSlotExpr(c, n.schema);
          }
          if (canon) {
            const std::string key = canon->ToString();
            if (!n.predicate_enforced && cur.contains(key)) {
              dropped_any = true;
              continue;
            }
            cur.emplace(key, canon);
          }
          kept.push_back(c);
        }
        if (dropped_any && !n.predicate_enforced) {
          if (kept.empty()) {
            n.predicate = nullptr;
            n.predicate_enforced = true;
          } else {
            n.predicate = CombineConjuncts(std::move(kept));
          }
        }
        break;
      }
      case HighOp::kJoin:
      case HighOp::kMergeJoin:
      case HighOp::kBandJoin:
      case HighOp::kZigZagJoin:
      case HighOp::kLateMaterializationJoin: {
        if (n.inputs.size() != 2) {
          break;
        }
        const size_t lsrc = n.inputs[0].producer;
        const size_t rsrc = n.inputs[1].producer;
        const size_t lwidth = nodes_[lsrc].schema.ColumnCount();
        const size_t rwidth = nodes_[rsrc].schema.ColumnCount();
        const bool is_semi_or_anti =
            (n.join_kind == JoinKind::kSemi || n.join_kind == JoinKind::kAnti ||
             n.join_kind == JoinKind::kNullAwareAnti);
        if (is_semi_or_anti) {
          if (n.schema.ColumnCount() == lwidth) {
            cur = guaranteed[lsrc];
          }
          break;
        }
        if (n.join_kind == JoinKind::kMark) {
          if (n.schema.ColumnCount() == lwidth + 1) {
            cur = guaranteed[lsrc];
          }
          break;
        }
        if (n.schema.ColumnCount() != lwidth + rwidth) {
          break;
        }
        if (n.join_kind == JoinKind::kInner ||
            n.join_kind == JoinKind::kLeftOuter ||
            n.join_kind == JoinKind::kSingle) {
          for (const auto& [k, e] : guaranteed[lsrc]) {
            cur.emplace(k, e);
          }
        }
        if (n.join_kind == JoinKind::kInner ||
            n.join_kind == JoinKind::kRightOuter) {
          for (const auto& [k, e] : guaranteed[rsrc]) {
            add_pred(cur, ShiftSlotExpr(e, lwidth));
          }
        }
        if (n.predicate && n.join_kind == JoinKind::kInner) {
          for (const Expression& c : SplitConjuncts(n.predicate)) {
            if (c && !ContainsVolatileCall(c)) {
              add_pred(cur, CanonicalizeSlotExpr(c, n.schema));
            }
          }
        }
        break;
      }
      case HighOp::kAlias:
      case HighOp::kSlice:
      case HighOp::kOrder:
      case HighOp::kIncrementalSort:
      case HighOp::kTopN:
      case HighOp::kDistinct:
      case HighOp::kUniqueAdjacent: {
        if (!n.inputs.empty() &&
            nodes_[n.inputs[0].producer].schema.ColumnCount() ==
                n.schema.ColumnCount()) {
          cur = guaranteed[n.inputs[0].producer];
        }
        break;
      }
      default:
        break;
    }
  }
}

void HighProgram::AnalyzeLiveness() {
  for (auto& n : nodes_) {
    n.projection.clear();
    std::ranges::fill(n.live, uint8_t{0});
    for (auto& e : n.inputs) std::ranges::fill(e.required, uint8_t{0});
  }
  auto& live_out = nodes_[output_.producer].live;
  All(live_out);
  output_.required = output_.last_use = live_out;
  // A call returns a relation. Its caller may inspect arity and every field.
  for (const auto& n : nodes_)
    for (const auto& r : n.regions)
      if (r.error.ok()) All(nodes_[r.root].live);
  // Postorder IDs guarantee every consumer has contributed before a shared
  // producer is visited, including uses on different branches of the DAG.
  for (auto it = nodes_.rbegin(); it != nodes_.rend(); ++it) {
    Propagate(*it);
    for (auto& edge : it->inputs) {
      auto& live = nodes_[edge.producer].live;
      edge.last_use.resize(live.size());
      for (size_t i = 0; i < live.size(); ++i) {
        edge.last_use[i] = edge.required[i] && !live[i];
        live[i] |= edge.required[i];
      }
    }
  }
}

// Like RelProgram's verifier, resolve operands in producer scope before
// deriving liveness. A physical batch may subsequently have a different layout.
Status HighProgram::BindOperands(Node& n) {
  auto invalid = [](const std::string& why) {
    return StatusError(StatusCode::kInvalidArgument, why);
  };
  const auto& input = n.inputs.empty() || n.op == HighOp::kSet
                          ? n.schema
                          : nodes_[n.inputs[0].producer].schema;
  if (n.op == HighOp::kSet || n.op == HighOp::kAlias) {
    for (const auto& edge : n.inputs)
      if (nodes_[edge.producer].schema.ColumnCount() != n.schema.ColumnCount())
        return invalid("input width differs from output");
  }
  for (auto* terms : {&n.order, &n.suffix}) {
    for (auto& term : *terms) {
      if (!term.column_slot)
        term.column_slot =
            high_detail::ResolveColumnExprOffset(input, term.expression);
      if (term.column_slot && *term.column_slot >= input.ColumnCount())
        return invalid("order slot outside input");
      if (!term.column_slot && !term.expression)
        return invalid("missing order operand");
    }
  }
  for (auto slot : n.key_slots)
    if (slot >= input.ColumnCount())
      return invalid("distinct slot outside input");
  if (n.inputs.size() == 2 &&
      (n.op == HighOp::kJoin || n.op == HighOp::kMergeJoin ||
       n.op == HighOp::kBandJoin || n.op == HighOp::kZigZagJoin)) {
    if (n.left_keys.size() != n.right_keys.size())
      return invalid("different join key counts");
    if (n.op == HighOp::kBandJoin && n.left_keys.size() != 1)
      return invalid("band join needs one key");
    if (n.op == HighOp::kZigZagJoin && n.left_keys.empty())
      return invalid("missing zigzag join key");
    for (size_t i = 0; i < 2; ++i) {
      auto& edge = n.inputs[i];
      const auto& src = nodes_[edge.producer].schema;
      if (!high_detail::ResolveKeyOffsets(
              src, i == 0 ? n.left_keys : n.right_keys, &edge.keys))
        return invalid("unbound join key on input " + std::to_string(i));
    }
  }
  if (n.op == HighOp::kWindow) {
    if (n.schema.ColumnCount() != input.ColumnCount() + n.columns.size())
      return invalid("window output width mismatch");
    for (const auto& item : n.columns) {
      if (!item.expression ||
          item.expression->Type() != TypeTag::kWindowFunctionExp)
        return invalid("window output is not a window call");
      auto st = relational_detail::ValidateWindowFunctionCall(
          item.expression->AsWindowFunctionCallExpression());
      if (!st.ok()) return st;
    }
  }
  return Status::kSuccess;
}

void HighProgram::Propagate(Node& node) {
  if (node.inputs.empty()) return;

  auto& in = node.inputs.front().required;
  const Schema& schema = nodes_[node.inputs.front().producer].schema;
  auto read_all = [&](const auto& expressions) {
    for (const auto& e : expressions) Read(in, schema, e.expression, node);
  };
  switch (node.op) {
    case HighOp::kMap: {
      const auto& cols = node.columns;
      // Only a total ordinal mapping may discard a dead output. Mixed
      // projections retain their evaluation order and observable errors.
      for (const auto& col : cols) {
        const auto& e = col.expression;
        if (!e || e->Type() != TypeTag::kColumnValue) break;
        const int i = schema.Offset(e->AsColumnValue().GetColumnName());
        if (i < 0 || std::cmp_greater_equal(i, in.size())) break;
        node.projection.push_back(static_cast<size_t>(i));
      }
      if (node.projection.size() != cols.size() ||
          cols.size() != node.live.size()) {
        node.projection.clear();
        read_all(cols);
      } else {
        for (size_t i = 0; i < cols.size(); ++i)
          if (node.live[i]) in[node.projection[i]] = 1;
      }
      return;
    }
    case HighOp::kWindow: {
      if (node.live.size() < in.size()) break;
      std::copy_n(node.live.begin(), in.size(), in.begin());
      read_all(node.columns);
      return;
    }
    case HighOp::kSet: {
      if (node.set_operation != SetOperationKind::kUnionAll ||
          !node.order.empty())
        break;
      for (const auto& edge : node.inputs) {
        const auto& src = nodes_[edge.producer].schema;
        if (edge.required.size() != node.live.size()) {
          for (auto& input : node.inputs) All(input.required);
          return;
        }
        for (size_t i = 0; i < node.live.size(); ++i) {
          const auto& col = src.GetColumn(i);
          const auto& target = node.schema.GetColumn(i);
          if (col.Type() == ValueType::kNull || col.Type() != target.Type() ||
              col.IsUnsigned() != target.IsUnsigned() ||
              col.IsInterval() != target.IsInterval() ||
              src.Offset(col.Name()) != static_cast<int>(i)) {
            for (auto& input : node.inputs) All(input.required);
            return;
          }
        }
      }
      for (auto& edge : node.inputs) edge.required = node.live;
      return;
    }
    case HighOp::kReduce: {
      read_all(node.groups);
      read_all(node.columns);
      if (node.predicate ||
          std::ranges::none_of(in, [](uint8_t v) { return v; }))
        All(in);
      return;
    }
    case HighOp::kJoin: {
      if (node.inputs.size() != 2 ||
          (node.join_kind != JoinKind::kInner &&
           node.join_kind != JoinKind::kLeftOuter &&
           node.join_kind != JoinKind::kRightOuter &&
           node.join_kind != JoinKind::kFullOuter) ||
          node.predicate)
        break;
      auto& right = node.inputs[1].required;
      if (node.live.size() != in.size() + right.size()) break;
      std::copy_n(node.live.begin(), in.size(), in.begin());
      std::copy_n(node.live.begin() + static_cast<ptrdiff_t>(in.size()),
                  right.size(), right.begin());
      for (auto& edge : node.inputs)
        for (auto key : edge.keys) edge.required[key] = 1;
      return;
    }
    case HighOp::kFilter:
    case HighOp::kAlias:
    case HighOp::kSlice:
    case HighOp::kSample:
    case HighOp::kOrder:
    case HighOp::kIncrementalSort:
    case HighOp::kTopN:
      if (node.live.size() != in.size()) break;
      in = node.live;
      Read(in, schema, node.predicate, node);
      for (const auto* terms : {&node.order, &node.suffix})
        for (const auto& term : *terms) {
          if (term.column_slot)
            in[*term.column_slot] = 1;
          else
            Read(in, schema, term.expression, node);
        }
      return;
    default:
      break;
  }
  // Opaque or multiplicity-sensitive boundary, e.g. DISTINCT and set ops.
  for (auto& edge : node.inputs) All(edge.required);
}

Status HighProgram::AppendRegion(size_t caller, Region region,
                                 HighProgram body) {
  RETURN_IF_FAIL(body.GetStatus());
  if (!region.statement || caller >= nodes_.size() || body.nodes_.empty() ||
      body.nodes_.front().op == HighOp::kCommand)
    return Status::kInvalidArgument;
  for (auto slot : region.captures)
    if (slot >= region.outer.ColumnCount()) return Status::kInvalidArgument;
  region.caller = caller;
  region.begin = nodes_.size();
  region.root = region.begin + body.output_.producer;
  for (auto& n : body.nodes_) {
    for (auto& edge : n.inputs) edge.producer += region.begin;
    if (n.feedback) *n.feedback += region.begin;
    for (auto& call : n.regions) {
      call.caller += region.begin;
      if (!call.error.ok()) continue;
      call.begin += region.begin;
      call.root += region.begin;
    }
    nodes_.push_back(std::move(n));
  }
  nodes_[caller].regions.push_back(std::move(region));
  return Status::kSuccess;
}

std::string HighProgram::Explain() const {
  if (!Valid()) return status_.GetMessage() + "\n";
  std::ostringstream out;
  for (size_t i = 0; i < nodes_.size(); ++i) {
    const auto& n = nodes_[i];
    out << "HighIR %" << i << " live=" << std::ranges::count(n.live, 1) << "/"
        << n.live.size();
    for (const auto& e : n.inputs) {
      out << " %" << e.producer << "[";
      bool first = true;
      for (size_t j = 0; j < e.required.size(); ++j)
        if (e.required[j]) {
          if (!first) out << ",";
          out << j;
          if (e.last_use[j]) out << '!';
          first = false;
        }
      out << "]";
    }
    out << " op=" << OpName(n.op);
    if (n.command) {
      out << " " << StatementTypeName(n.command->opcode);
      if (n.command->mode == HighCommand::Mode::kReplay) out << " replay";
      if (n.command->mode == HighCommand::Mode::kExplain) out << " explain";
    }
    if (n.feedback) out << " feedback=%" << *n.feedback;
    for (const auto& region : n.regions) {
      if (!region.error.ok()) {
        out << " deferred_error";
        continue;
      }
      out << (region.kind == Region::Kind::kAnchor ? " anchor=%"
              : region.kind == Region::Kind::kStep ? " step=%"
                                                   : " call=%")
          << region.root;
      if (!region.captures.empty()) {
        out << " capture=[";
        for (size_t j = 0; j < region.captures.size(); ++j) {
          if (j) out << ",";
          out << region.captures[j];
        }
        out << "]";
      }
    }
    out << "\n";
  }
  return out.str();
}
}  // namespace tinylamb
