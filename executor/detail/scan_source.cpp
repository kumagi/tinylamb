/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/container_util.hpp"
#include "common/fulltext_analyzer.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/search_predicate.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/proto_text.hpp"
#include "index/index_scan_iterator.hpp"
#include "page/page_manager.hpp"
#include "table/lstable_bridge.hpp"
#include "table/search_index.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

namespace {

namespace rg = std::ranges;
using BO = BinaryOperation;
using Expr = Expression;
using Exprs = std::vector<Expression>;
using RT = ExecutionRuntime;
using Str = std::string;
using SV = std::string_view;
using TT = TypeTag;
using Txn = TransactionContext;
using VT = ValueType;
template <typename T>
using Opt = std::optional<T>;
template <typename T>
using Vec = std::vector<T>;

bool EnvOff(const char* name) { return ::tinylamb::platform::EnvTruthy(name); }
const Str& SrcQual(const SelectSource& s) {
  return s.alias.empty() ? s.table : s.alias;
}
Schema QualifyIfNonEmpty(const Schema& schema, const Str& qual) {
  return qual.empty() ? schema : QualifySchema(schema, qual);
}

Vec<std::pair<Str, Str>> ParseDeclaredStructFields(SV elem_sql_type) {
  Vec<std::pair<Str, Str>> out;
  const size_t open = elem_sql_type.find('<');
  if (elem_sql_type.empty() || elem_sql_type.back() != '>' ||
      open == SV::npos) {
    return out;
  }
  const auto trim = [](SV s) {
    const size_t b = s.find_first_not_of(" \t");
    return b == SV::npos ? Str{}
                         : Str(s.substr(b, s.find_last_not_of(" \t") - b + 1));
  };
  int bracket = 0;
  Str current;
  current.reserve(elem_sql_type.size() - open - 1);
  const auto flush = [&]() {
    const Str t = trim(current);
    current.clear();
    if (t.empty()) {
      return;
    }
    const size_t sp = t.find_first_of(" \t");
    if (sp == Str::npos) {
      out.emplace_back(Str{}, t);
    } else {
      out.emplace_back(t.substr(0, sp), trim(SV(t).substr(sp + 1)));
    }
  };
  for (size_t i = open + 1; i < elem_sql_type.size(); ++i) {
    const char c = elem_sql_type[i];
    if (c == '<' || c == '(') {
      ++bracket;
    } else if (c == '>' || c == ')') {
      if (--bracket < 0) {
        break;
      }
    } else if (c == ',' && bracket == 0) {
      flush();
      continue;
    }
    current.push_back(c);
  }
  flush();
  return out;
}

Value CoerceUnnestJsonMember(const Str& member_text, SV declared_type) {
  Value parsed;
  if (!JsonTextToValue(member_text, &parsed)) {
    char* end = nullptr;
    const double number = std::strtod(member_text.c_str(), &end);
    parsed = (end != member_text.c_str() && *end == '\0')
                 ? Value(number)
                 : Value(Str(member_text));
  }
  if (!declared_type.empty() && parsed.type == VT::kVarChar) {
    Str text(parsed.value.varchar_value);
    int y = 0, m = 0, d = 0;
    // NOLINTNEXTLINE(cert-err34-c)
    const bool has_ymd = std::sscanf(text.c_str(), "%d-%d-%d", &y, &m, &d) == 3;
    if (has_ymd && (declared_type == "DATE" || declared_type == "date")) {
      if (StatusOr<Value> dv = Value::TryDate(text); dv.HasValue()) {
        return dv.MoveValue();
      }
    } else if (has_ymd &&
               (declared_type == "TIMESTAMP" || declared_type == "timestamp" ||
                declared_type == "DATETIME")) {
      return Value(std::move(text));
    }
  }
  return parsed;
}

Relation UnnestProtoElements(const SelectSource& source, const Str& col_name,
                             Vec<Value> elements) {
  Relation result;
  Vec<Column> cols{Column(col_name, VT::kVarChar)};
  Vec<Str> field_names;
  for (const Value& element : elements) {
    if (element.IsNull() || element.type != VT::kVarChar) {
      continue;
    }
    Vec<ProtoTextEntry> parsed;
    if (!ParseProtoTextEntries(Str(element.value.varchar_value), &parsed)) {
      continue;
    }
    for (const ProtoTextEntry& entry : parsed) {
      if (rg::find(field_names, entry.name) == field_names.end()) {
        field_names.push_back(entry.name);
      }
    }
  }
  Vec<Vec<Value>> field_values(elements.size(), Vec<Value>(field_names.size()));
  for (size_t f = 0; f < field_names.size(); ++f) {
    VT type = VT::kNull;
    for (size_t r = 0; r < elements.size(); ++r) {
      if (elements[r].IsNull() || elements[r].type != VT::kVarChar) {
        continue;
      }
      Value field;
      if (ProtoTextExtractField(elements[r].value.varchar_value, field_names[f],
                                &field)) {
        field_values[r][f] = field;
        if (!field.IsNull()) {
          type = field.type;
        }
      }
    }
    cols.emplace_back(col_name + "." + field_names[f], type);
  }
  if (!source.offset_alias.empty()) {
    cols.emplace_back(source.offset_alias, VT::kInt64);
  }
  result.schema = Schema("", std::move(cols));
  for (size_t r = 0; r < elements.size(); ++r) {
    Vec<Value> row_vals;
    row_vals.push_back(std::move(elements[r]));
    for (Value& fv : field_values[r]) {
      row_vals.push_back(std::move(fv));
    }
    if (!source.offset_alias.empty()) {
      row_vals.emplace_back(static_cast<int64_t>(r));
    }
    result.AddRow(Row(std::move(row_vals)));
  }
  return result;
}

Relation UnnestStructElements(const SelectSource& source, const Str& col_name,
                              VT elem_type, SV elem_sql_type,
                              Vec<Value> elements) {
  Relation result;
  const bool declared_struct = elem_sql_type.starts_with("STRUCT");
  const bool keep_element = !source.alias.empty() && source.alias != "unnest";
  const auto declared_fields = declared_struct
                                   ? ParseDeclaredStructFields(elem_sql_type)
                                   : Vec<std::pair<Str, Str>>{};
  const bool declared_named = declared_struct && !declared_fields.empty() &&
                              rg::none_of(declared_fields, [](const auto& f) {
                                return f.first.empty();
                              });
  Vec<std::pair<Str, VT>> fields;
  struct ParsedElement {
    Vec<std::pair<size_t, Value>> cells;
    bool null_row{false};
  };
  int align_mode = -1;
  Vec<ParsedElement> parsed_rows(elements.size());
  const auto resolve_alignment = [&](const auto& member_pairs) {
    const bool row_named =
        declared_named && rg::all_of(member_pairs, [&](const auto& member) {
          return rg::any_of(declared_fields, [&](const auto& field) {
            return field.first == member.first;
          });
        });
    if (align_mode < 0) {
      align_mode = row_named ? 1 : 0;
    }
    return (align_mode == 1) && row_named;
  };
  const auto find_declared = [&](const Str& key) {
    return static_cast<size_t>(
        rg::find(declared_fields, key, [](const auto& f) { return f.first; }) -
        declared_fields.begin());
  };
  const auto init_fields_from = [&](const auto& member_pairs) {
    if (align_mode == 1 || !fields.empty()) {
      return;
    }
    for (const auto& [key, unused_val] : member_pairs) {
      (void)unused_val;
      fields.emplace_back(key, VT::kNull);
    }
    if (declared_fields.size() == fields.size()) {
      for (size_t i = 0; i < declared_fields.size(); ++i) {
        if (!declared_fields[i].first.empty()) {
          fields[i].first = declared_fields[i].first;
        }
      }
    }
  };
  for (size_t r = 0; r < elements.size(); ++r) {
    const Value& element = elements[r];
    if (element.IsNull()) {
      parsed_rows[r].null_row = true;
      continue;
    }
    if (element.type == VT::kStruct) {
      const auto& sfields = element.StructFields();
      const bool aligned = resolve_alignment(sfields);
      for (const auto& [key, val] : sfields) {
        const size_t idx =
            aligned ? find_declared(key) : parsed_rows[r].cells.size();
        parsed_rows[r].cells.emplace_back(idx, val);
      }
      init_fields_from(sfields);
      continue;
    }
    if (element.type != VT::kVarChar) {
      parsed_rows[r].null_row = true;
      continue;
    }
    const Str text(element.value.varchar_value);
    if (text.size() < 2 || text.front() != '{' || text.back() != '}') {
      parsed_rows[r].null_row = true;
      continue;
    }
    const auto members =
        SplitJsonObjectMembers(text.substr(1, text.size() - 2));
    const bool aligned = resolve_alignment(members);
    for (const auto& [key, member_text] : members) {
      size_t idx = parsed_rows[r].cells.size();
      Str decl_type;
      if (aligned) {
        idx = find_declared(key);
        decl_type = declared_fields[idx].second;
      } else if (declared_fields.size() == members.size()) {
        decl_type = declared_fields[idx].second;
      }
      parsed_rows[r].cells.emplace_back(
          idx, CoerceUnnestJsonMember(member_text, decl_type));
    }
    init_fields_from(members);
  }
  if (align_mode == 1) {
    for (const auto& declared : declared_fields) {
      fields.emplace_back(declared.first, VT::kNull);
    }
  }
  for (const ParsedElement& pr : parsed_rows) {
    for (const auto& [idx, val] : pr.cells) {
      if (idx < fields.size() && !val.IsNull() &&
          fields[idx].second == VT::kNull) {
        fields[idx].second = val.type;
      }
    }
  }
  Vec<Column> cols;
  cols.reserve(fields.size() + (keep_element ? 1 : 0) +
               (!source.offset_alias.empty() ? 1 : 0));
  for (const auto& [fname, ftype] : fields) {
    cols.emplace_back(fname, ftype);
  }
  if (keep_element) {
    cols.emplace_back(col_name,
                      elem_type == VT::kStruct ? VT::kStruct : VT::kVarChar);
  }
  if (!source.offset_alias.empty()) {
    cols.emplace_back(source.offset_alias, VT::kInt64);
  }
  result.schema = Schema("", std::move(cols));
  for (size_t r = 0; r < parsed_rows.size(); ++r) {
    Vec<Value> row_vals(fields.size(), Value());
    if (!parsed_rows[r].null_row) {
      for (const auto& [idx, val] : parsed_rows[r].cells) {
        if (idx < fields.size()) {
          row_vals[idx] = val;
        }
      }
    }
    if (keep_element) {
      row_vals.push_back(elements[r]);
    }
    if (!source.offset_alias.empty()) {
      row_vals.emplace_back(static_cast<int64_t>(r));
    }
    result.AddRow(Row(std::move(row_vals)));
  }
  return result;
}

}  // namespace

Relation UnnestValueToRelation(const SelectSource& source,
                               const Value& array_val) {
  const Str col_name = source.alias.empty() ? "unnest" : source.alias;
  VT elem_type = VT::kNull;
  Vec<Value> elements;
  if (array_val.IsArray()) {
    elements = array_val.ArrayElements();
    for (const Value& element : elements) {
      if (!element.IsNull()) {
        elem_type = element.type;
        break;
      }
    }
  } else if (!array_val.IsNull()) {
    elements.push_back(array_val);
    elem_type = array_val.type;
  }
  const Str elem_sql_type =
      array_val.IsArray() ? array_val.ArrayElementSqlType() : "";
  if (elem_sql_type == "PROTO") {
    return UnnestProtoElements(source, col_name, std::move(elements));
  }
  const bool declared_struct = elem_sql_type.starts_with("STRUCT");
  bool object_shaped = false;
  if (!declared_struct && (elem_sql_type.empty() || elem_sql_type == "INT64")) {
    for (const Value& element : elements) {
      if (element.IsNull()) {
        continue;
      }
      if (element.type == VT::kStruct) {
        object_shaped = true;
      } else if (element.type == VT::kVarChar) {
        const SV t(element.value.varchar_value);
        object_shaped = t.size() >= 2 && t.front() == '{' && t.back() == '}';
      }
      break;
    }
  }
  if (declared_struct || object_shaped) {
    return UnnestStructElements(source, col_name, elem_type, elem_sql_type,
                                std::move(elements));
  }
  Relation result;
  Vec<Column> cols{Column(col_name, elem_type)};
  if (!source.offset_alias.empty()) {
    cols.emplace_back(source.offset_alias, VT::kInt64);
  }
  result.schema = Schema("", std::move(cols));
  for (size_t r = 0; r < elements.size(); ++r) {
    if (!source.offset_alias.empty()) {
      result.AddRow(
          Row({std::move(elements[r]), Value(static_cast<int64_t>(r))}));
    } else {
      result.AddRow(Row({std::move(elements[r])}));
    }
  }
  return result;
}

namespace {

bool ContainsReentrantQueryIn(const Expr& expression, SV table);

bool RejectByRuntimeFilter(const ScanRuntimeFilter* rf, const Row& row,
                           RT* counter_rt, bool check_primary,
                           bool check_extra) {
  if (rf == nullptr || !rf->enabled()) {
    return false;
  }
  const auto check_one = [&](const ScanRuntimeFilter& f, bool count_null) {
    if (!f.enabled() || f.column >= row.Count()) {
      return false;
    }
    const Value& key = row[f.column];
    if (!f.Reject(static_cast<int8_t>(key.type), key.IsNull(),
                  key.value.int_value)) {
      return false;
    }
    if (counter_rt != nullptr) {
      ++counter_rt->key_filter_rejected;
      if (count_null && key.IsNull()) {
        ++counter_rt->key_filter_null_rejected;
      }
    }
    return true;
  };
  return (check_primary && check_one(*rf, true)) ||
         (check_extra && rg::any_of(rf->extra, [&](const ScanRuntimeFilter& e) {
            return check_one(e, false);
          }));
}

Status PopulatePageOrdinalMap(Txn& context, const Table& table,
                              const size_t* bytes, size_t max_bytes,
                              std::unordered_map<page_id_t, size_t>* out,
                              bool* overflow) {
  Status morsel_status = Status::kSuccess;
  const auto morsels = table.BuildScanMorsels(context.txn_, 8, &morsel_status);
  RETURN_IF_FAIL(morsel_status);
  size_t ordinal = 0;
  for (const auto& morsel : morsels) {
    for (page_id_t page : morsel) {
      if (overflow != nullptr && (out->size() * 64) + *bytes > max_bytes) {
        *overflow = true;
        return Status::kSuccess;
      }
      out->emplace(page, ordinal++);
    }
  }
  return Status::kSuccess;
}

bool ComputeIndexRangeFraction(const Index& index, const Schema& table_schema,
                               const TableStatistics& statistics,
                               const Schema& filter_schema,
                               const Vec<slot_t>* projection,
                               const CompiledScanFilter& filter,
                               double* out_fraction, Vec<Value>* out_begin,
                               Vec<Value>* out_end) {
  double fraction = 1.0;
  bool has_bound = false;
  for (unsigned short key_col : index.sc_.key_) {
    const Column& col_def = table_schema.GetColumn(key_col);
    if (col_def.IsUnsigned() ||
        (col_def.Type() != VT::kInt64 && col_def.Type() != VT::kDate) ||
        key_col >= statistics.Columns()) {
      break;
    }
    Opt<Value> lower, upper;
    for (const auto& p : filter.simple) {
      if (p.column_payload || p.column >= filter_schema.ColumnCount()) {
        continue;
      }
      const slot_t full_col =
          projection != nullptr ? (*projection)[p.column] : p.column;
      if (full_col != key_col || p.constant.IsNull() ||
          p.constant.type != col_def.Type() || p.constant.IsUnsigned()) {
        continue;
      }
      const BO op = p.op;
      if ((op == BO::kEquals || op == BO::kGreaterThan ||
           op == BO::kGreaterThanEquals) &&
          (!lower || p.constant.value.int_value > lower->value.int_value)) {
        lower = p.constant;
      }
      if ((op == BO::kEquals || op == BO::kLessThan ||
           op == BO::kLessThanEquals) &&
          (!upper || p.constant.value.int_value < upper->value.int_value)) {
        upper = p.constant;
      }
    }
    if (!lower && !upper) {
      break;
    }
    has_bound = true;
    const double col_frac =
        statistics.Column(key_col).EstimateRange(lower, true, upper, true) /
        static_cast<double>(statistics.Rows());
    if (col_frac < 0) {
      return false;
    }
    fraction *= std::clamp(col_frac, 0.0, 1.0);
    if (out_begin != nullptr && lower) {
      out_begin->push_back(*lower);
    }
    if (out_end != nullptr && upper) {
      out_end->push_back(*upper);
    }
    if (!lower || !upper || lower->value.int_value != upper->value.int_value) {
      break;
    }
  }
  *out_fraction = fraction;
  return has_bound;
}

// Keep physical table order so floating-point aggregates and stable ties retain
// the full-scan contract.
struct PositionedRow {
  Row row;
  size_t page_ordinal{0};
  RowPosition position{};
};

StatusOr<Row> ProjectRowChecked(const Row& src, const Vec<slot_t>& projection,
                                const char* out_of_bounds_msg) {
  Vec<Value> vals;
  vals.reserve(projection.size());
  for (const slot_t slot : projection) {
    if (slot >= src.Count()) {
      return StatusError(StatusCode::kCorrupt, out_of_bounds_msg);
    }
    vals.push_back(src[slot]);
  }
  return Row(std::move(vals));
}

void SortPositionedRows(Vec<PositionedRow>& rows) {
  std::stable_sort(rows.begin(), rows.end(),
                   [](const PositionedRow& a, const PositionedRow& b) {
                     return a.page_ordinal != b.page_ordinal
                                ? a.page_ordinal < b.page_ordinal
                                : a.position.slot < b.position.slot;
                   });
}

void RecordScanRow(RT* rt, size_t avail, size_t decoded) {
  if (rt != nullptr) {
    ++rt->scan_rows;
    rt->scan_values_available += avail;
    rt->scan_values_decoded += decoded;
  }
}

template <typename Pred>
Status FilterRelationByPredicate(RT* rt, Relation& rel, Pred&& keep) {
  RETURN_IF_FAIL(rel.FinishSpill());
  RETURN_IF_FAIL(rel.GetStatus());
  Relation filtered(rt);
  filtered.schema = rel.schema;
  CopyExecutionStats(&filtered, rel);
  RETURN_IF_FAIL(rel.ForEachRow([&](const Row& row) {
    if (keep(row)) {
      filtered.AddRow(row);
    }
  }));
  RETURN_IF_FAIL(filtered.FinishSpill());
  RETURN_IF_FAIL(filtered.GetStatus());
  rel = std::move(filtered);
  return Status::kSuccess;
}

StatusOr<bool> TrySelectiveIndexSource(
    Txn& context, const Table& table, const TableStatistics& statistics,
    const Schema& filter_schema, const Vec<slot_t>* projection,
    const CompiledScanFilter& filter, const ScanRuntimeFilter* runtime_filter,
    const Scope* outer, const CteMap& ctes, Relation* result) {
  if (table.IndexCount() == 0 || statistics.Rows() < 1024) {
    return false;
  }
  const bool pure_range =
      !filter.simple.empty() && !filter.compile_decided_reject &&
      filter.prefix_in.empty() && filter.prebuilt_membership.empty() &&
      filter.prebuilt_scalar_compare.empty() &&
      filter.disjunctive_branches.empty() && !filter.needs_unsigned_tagging;
  const auto* exact = (runtime_filter != nullptr) && runtime_filter->enabled()
                          ? runtime_filter->group->ExactKeys()
                          : nullptr;
  const auto local_expr = [](const auto& self, const Expr& e) -> bool {
    if (!e) {
      return true;
    }
    switch (e->Type()) {
      case TT::kColumnValue:
      case TT::kConstantValue:
      case TT::kBinaryExp:
      case TT::kUnaryExp:
      case TT::kCaseExp:
      case TT::kInExp:
        return rg::all_of(ExpressionChildren(e),
                          [&](const Expr& child) { return self(self, child); });
      default:
        return false;
    }
  };
  const auto local_preds = [&](const auto& preds) {
    return rg::all_of(preds,
                      [&](const Expr& p) { return local_expr(local_expr, p); });
  };
  const bool safe_range =
      pure_range && rg::all_of(filter.residual, [&](const Expr& e) {
        if (!e || e->Type() != TT::kBinaryExp) {
          return false;
        }
        const auto& bin = e->AsBinaryExpression();
        if ((bin.Op() != BO::kLike && bin.Op() != BO::kNotLike) ||
            !bin.Left() || !bin.Right() ||
            bin.Left()->Type() != TT::kColumnValue ||
            bin.Right()->Type() != TT::kConstantValue) {
          return false;
        }
        const auto off = LocalColumnOffset(
            filter_schema, bin.Left()->AsColumnValue().GetColumnName());
        return off && filter_schema.GetColumn(*off).Type() == VT::kVarChar &&
               bin.Right()->AsConstantValue().GetValue().type == VT::kVarChar;
      });
  if ((exact != nullptr) &&
      (exact->size() > 1024 || !local_preds(filter.residual) ||
       !rg::all_of(filter.disjunctive_branches,
                   [&](const auto& br) { return local_preds(br.residual); }))) {
    exact = nullptr;
  }
  if (!safe_range && exact == nullptr) {
    return false;
  }
  const Index* selected = nullptr;
  Vec<Value> begin, end;
  const Vec<int64_t>* selected_keys = nullptr;
  double best = 0.05;
  const Schema& schema = table.GetSchema();
  for (size_t i = 0; i < table.IndexCount(); ++i) {
    const Index& index = table.GetIndex(i);
    if (index.sc_.key_.empty()) {
      continue;
    }
    const slot_t key = index.sc_.key_.front();
    const Column& column = schema.GetColumn(key);
    if (column.IsUnsigned() ||
        (column.Type() != VT::kInt64 && column.Type() != VT::kDate) ||
        key >= statistics.Columns()) {
      continue;
    }
    if ((exact != nullptr) &&
        runtime_filter->column < filter_schema.ColumnCount()) {
      const slot_t runtime_col = projection != nullptr
                                     ? (*projection)[runtime_filter->column]
                                     : runtime_filter->column;
      if (runtime_col == key && runtime_filter->type == column.Type()) {
        double matches = 0;
        for (int64_t raw : *exact) {
          if (runtime_filter->group->Reject(raw)) {
            continue;
          }
          Value value(raw);
          value.type = column.Type();
          matches += statistics.Column(key).EstimateEqual(value);
        }
        const double fraction =
            matches / static_cast<double>(statistics.Rows());
        if (fraction >= 0 && fraction < best) {
          selected = &index;
          selected_keys = exact;
          best = fraction;
        }
      }
    }
    if (!safe_range) {
      continue;
    }
    Vec<Value> cand_begin, cand_end;
    double fraction = 1.0;
    if (ComputeIndexRangeFraction(index, schema, statistics, filter_schema,
                                  projection, filter, &fraction, &cand_begin,
                                  &cand_end) &&
        fraction >= 0 && fraction < best) {
      selected = &index;
      selected_keys = nullptr;
      begin = std::move(cand_begin);
      end = std::move(cand_end);
      best = fraction;
    }
  }
  if (selected == nullptr ||
      context.txn_.IndexKeysMayBeStale(selected->Root())) {
    return false;
  }
  constexpr size_t kMaxRows = 8192;
  constexpr size_t kBytes = size_t{4} * 1024 * 1024;
  auto charge = TryReserveQueryMemory(kBytes);
  if (!charge) {
    return false;
  }
  auto guard = context.txn_.AcquireIndexReadGuard(selected->Root());
  if (context.txn_.IndexKeysMayBeStale(selected->Root())) {
    return false;
  }
  Exprs early_memberships;
  early_memberships.reserve(filter.residual.size());
  if (!filter.needs_unsigned_tagging) {
    for (const auto& e : filter.residual) {
      if (!e || e->Type() != TT::kInExp) {
        continue;
      }
      const auto& in = e->AsInExpression();
      if (in.child_ && in.child_->Type() == TT::kColumnValue &&
          rg::all_of(in.list_, [](const Expr& v) {
            return v && v->Type() == TT::kConstantValue;
          })) {
        early_memberships.push_back(e);
      }
    }
  }
  Vec<PositionedRow> rows;
  rows.reserve(kMaxRows);
  size_t bytes = 0, visited = 0;
  const size_t scans = selected_keys != nullptr ? selected_keys->size() : 1;
  for (size_t seek = 0; seek < scans; ++seek) {
    if (selected_keys != nullptr) {
      const int64_t raw = (*selected_keys)[seek];
      if (runtime_filter->group->Reject(raw)) {
        continue;
      }
      Value value(raw);
      value.type = schema.GetColumn(selected->sc_.key_.front()).Type();
      begin = end = Vec<Value>{value};
    }
    IndexScanIterator iterator(table, *selected, context.txn_, begin, end, true,
                               false, &guard);
    const bool manual_project =
        projection != nullptr && selected->RetainsDeletedEntries();
    if (projection != nullptr && !manual_project) {
      RETURN_IF_FAIL(iterator.SetProjection(*projection));
    }
    while (iterator.IsValid()) {
      if (++visited > kMaxRows) {
        return false;
      }
      const Row& raw_row = *iterator;
      RETURN_IF_FAIL(iterator.GetStatus());
      if (!raw_row.IsValid()) {
        ++iterator;
        continue;
      }
      Row projected_row;
      if (manual_project) {
        ASSIGN_OR_RETURN(
            Row, proj,
            ProjectRowChecked(raw_row, *projection,
                              "indexed source projection out of bounds"));
        projected_row = std::move(proj);
      }
      const Row& row = manual_project ? projected_row : raw_row;
      if (row.Count() != filter_schema.ColumnCount()) {
        return StatusError(StatusCode::kCorrupt,
                           "indexed source row width mismatch");
      }
      bool matches = true;
      if (!filter.needs_unsigned_tagging) {
        matches = rg::all_of(filter.simple, [&](const auto& p) {
          return MatchSimpleCompare(row, p);
        });
        if (matches && !filter.disjunctive_branches.empty()) {
          matches = rg::any_of(filter.disjunctive_branches, [&](const auto& b) {
            return rg::all_of(b.simple,
                              [&](const auto& p) {
                                return MatchSimpleCompare(row, p);
                              }) &&
                   rg::all_of(
                       b.prefix_in,
                       [&](const auto& p) { return MatchPrefixIn(row, p); }) &&
                   rg::all_of(b.prebuilt_membership, [&](const auto& p) {
                     return MatchPrebuiltMembership(row, p);
                   });
          });
        }
      }
      for (const auto& membership : early_memberships) {
        if (!matches) {
          break;
        }
        const auto value = membership->TryEvaluate(row, filter_schema);
        // Errors stay on the ordered canonical path.
        if (value.HasValue() &&
            (value.Value().IsNull() || !value.Value().Truthy())) {
          matches = false;
        }
      }
      if (matches &&
          RejectByRuntimeFilter(runtime_filter, row, nullptr, true, true)) {
        matches = false;
      }
      if (matches) {
        bytes += (row.values_.capacity() * sizeof(Value)) +
                 (sizeof(RowPosition) * 4) + (sizeof(Row) * 2);
        for (const Value& value : row.values_) {
          if (value.type == VT::kVarChar) {
            bytes += (2 * value.value.varchar_value.size()) + 32;
          }
        }
        if (bytes > kBytes / 2) {
          return false;
        }
        rows.push_back(PositionedRow{.row = manual_project
                                                ? std::move(projected_row)
                                                : std::move(*iterator),
                                     .page_ordinal = 0,
                                     .position = iterator.Position()});
      }
      ++iterator;
    }
    RETURN_IF_FAIL(iterator.GetStatus());
  }
  if (rows.size() > 1) {
    const page_id_t first_page = rows.front().position.page_id;
    const bool all_same_page = rg::all_of(rows, [&](const PositionedRow& r) {
      return r.position.page_id == first_page;
    });
    if (!all_same_page) {
      std::unordered_map<page_id_t, size_t> page_order;
      bool overflow = false;
      RETURN_IF_FAIL(PopulatePageOrdinalMap(context, table, &bytes, kBytes,
                                            &page_order, &overflow));
      if (overflow) {
        return false;
      }
      for (auto& row : rows) {
        const auto found = page_order.find(row.position.page_id);
        if (found == page_order.end()) {
          return false;
        }
        row.page_ordinal = found->second;
      }
    }
    SortPositionedRows(rows);
  }
  Status eval_error{Status::kSuccess};
  size_t emitted = 0;
  for (auto& row : rows) {
    if (MatchScanFilter(row.row, filter_schema, filter, outer, context, ctes,
                        &eval_error)) {
      result->AddRow(std::move(row.row));
      ++emitted;
    }
    RETURN_IF_FAIL(eval_error);
  }
  RETURN_IF_FAIL(result->GetStatus());
  if (RT* runtime = context.execution_runtime()) {
    ++runtime->selective_index_scans;
    runtime->selective_index_rows += visited;
    runtime->scan_rows += visited;
    runtime->scan_values_available += visited * schema.ColumnCount();
    runtime->scan_values_decoded += visited * filter_schema.ColumnCount();
    runtime->scan_output_rows += emitted;
  }
  return true;
}

constexpr size_t kLikeCandidateShare = 50;

StatusOr<bool> TrySearchIndexSource(
    Txn& context, const Table& table, const TableStatistics* statistics,
    const Schema& filter_schema, const Vec<slot_t>* projection,
    const Exprs& predicates, const CompiledScanFilter& filter,
    const Scope* outer, const CteMap& ctes, Relation* result) {
  if (table.SearchIndexCount() == 0 ||
      EnvOff("TINYLAMB_DISABLE_SEARCH_INDEX")) {
    return false;
  }
  const Index* selected = nullptr;
  Str query;
  size_t selected_column = 0;
  bool exact_search = false;
  for (const Expr& predicate : predicates) {
    Opt<SearchIndexPredicate> matched = MatchSearchIndexPredicate(predicate);
    if (!matched) {
      continue;
    }
    const auto offset = LocalColumnOffset(filter_schema, matched->column);
    if (!offset || (projection != nullptr && *offset >= projection->size())) {
      continue;
    }
    const slot_t column = projection != nullptr ? (*projection)[*offset]
                                                : static_cast<slot_t>(*offset);
    if (!matched->exact &&
        table.GetSchema().GetColumn(column).GetCollation() != 0) {
      continue;
    }
    for (size_t i = 0; i < table.SearchIndexCount(); ++i) {
      const Index& index = table.GetSearchIndex(i);
      if (index.sc_.key_.front() == column &&
          !context.txn_.IndexKeysMayBeStale(index.Root())) {
        selected = &index;
        query = std::move(matched->query);
        selected_column = column;
        exact_search = matched->exact;
        break;
      }
    }
    if (selected != nullptr) {
      break;
    }
  }
  if (selected == nullptr) {
    return false;
  }
  const size_t rows = statistics != nullptr ? statistics->Rows() : 0;
  const size_t budget =
      !exact_search && rows != 0
          ? std::max<size_t>(rows / kLikeCandidateShare * 4, 4096)
          : std::max<size_t>(size_t{1} << 16, rows);
  auto guard = context.txn_.AcquireIndexReadGuard(selected->Root());
  if (context.txn_.IndexKeysMayBeStale(selected->Root())) {
    return false;
  }
  const auto collect_begin = std::chrono::steady_clock::now();
  ASSIGN_OR_RETURN(
      SearchCandidates, candidates,
      CollectSearchCandidates(context.txn_, *selected, query, budget));
  const auto fetch_begin = std::chrono::steady_clock::now();
  RT* runtime = context.execution_runtime();
  if (runtime != nullptr) {
    runtime->search_index_postings += candidates.postings_read;
    runtime->search_index_posting_ms += ElapsedMs(collect_begin);
  }
  if (!exact_search && rows != 0 &&
      candidates.positions.size() * kLikeCandidateShare > rows) {
    candidates.over_budget = true;
  }
  if (candidates.over_budget) {
    if (runtime != nullptr) {
      ++runtime->search_index_fallbacks;
    }
    return false;
  }
  Vec<PositionedRow> rows_out;
  std::shared_ptr<const TableChainOrdinals> cached_order;
  std::unordered_map<page_id_t, size_t> snapshot_order;
  const std::unordered_map<page_id_t, size_t>* page_order = &snapshot_order;
  if (!candidates.positions.empty()) {
    ASSIGN_OR_RETURN(std::shared_ptr<const TableChainOrdinals>, ordinals,
                     table.ChainOrdinals(context.txn_));
    cached_order = std::move(ordinals);
    page_order = &cached_order->ordinal;
  }
  bool restart = false;
  do {
    restart = false;
    rows_out.clear();
    Status eval_error{Status::kSuccess};
    const bool search_only = exact_search && predicates.size() == 1;
    for (const RowPosition& pos : candidates.positions) {
      const auto chain_page = page_order->find(pos.page_id);
      if (chain_page == page_order->end()) {
        continue;
      }
      if (page_order != &snapshot_order &&
          context.txn_.GetPageManager()->CheckTableTailPage(
              context.txn_.ID(), table.FirstPageId(), pos.page_id) !=
              Status::kSuccess) {
        size_t dummy_bytes = 0;
        RETURN_IF_FAIL(PopulatePageOrdinalMap(context, table, &dummy_bytes, 0,
                                              &snapshot_order, nullptr));
        page_order = &snapshot_order;
        restart = true;
        break;
      }
      StatusOr<Row> read = table.Read(context.txn_, pos);
      if (!read.HasValue()) {
        if (read.GetStatus() == Status::kNotExists) {
          continue;
        }
        return read.GetStatus();
      }
      Row full = read.MoveValue();
      if (search_only) {
        if (selected_column >= full.Count()) {
          return StatusError(StatusCode::kCorrupt,
                             "search index source column out of bounds");
        }
        const Value& text = full[selected_column];
        if (text.IsNull() || text.type != VT::kVarChar ||
            !fulltext::MatchesAllTerms(text.value.varchar_value, query)) {
          continue;
        }
      }
      Row row;
      if (projection != nullptr) {
        ASSIGN_OR_RETURN(
            Row, proj,
            ProjectRowChecked(full, *projection,
                              "search index source projection out of bounds"));
        row = std::move(proj);
      } else {
        row = std::move(full);
      }
      if (row.Count() != filter_schema.ColumnCount()) {
        return StatusError(StatusCode::kCorrupt,
                           "search index source row width mismatch");
      }
      if (!search_only && !MatchScanFilter(row, filter_schema, filter, outer,
                                           context, ctes, &eval_error)) {
        RETURN_IF_FAIL(eval_error);
        continue;
      }
      RETURN_IF_FAIL(eval_error);
      rows_out.push_back(PositionedRow{.row = std::move(row),
                                       .page_ordinal = chain_page->second,
                                       .position = pos});
    }
  } while (restart);
  SortPositionedRows(rows_out);
  for (PositionedRow& row : rows_out) {
    result->AddRow(std::move(row.row));
  }
  RETURN_IF_FAIL(result->GetStatus());
  if (runtime != nullptr) {
    runtime->search_index_fetch_ms += ElapsedMs(fetch_begin);
    ++runtime->search_index_scans;
    runtime->search_index_candidates += candidates.positions.size();
    runtime->scan_rows += candidates.positions.size();
    runtime->scan_output_rows += rows_out.size();
  }
  return true;
}

}  // namespace

bool HasSelectiveIndexRange(Txn& context, const Table& table,
                            const TableStatistics& statistics,
                            const Schema& filter_schema,
                            const Vec<slot_t>* projection,
                            const Exprs& predicates) {
  if (table.IndexCount() == 0 || statistics.Rows() < 1024 ||
      predicates.empty()) {
    return false;
  }
  const CompiledScanFilter filter =
      CompileScanFilter(predicates, filter_schema);
  if (filter.simple.empty() || filter.compile_decided_reject ||
      !filter.prefix_in.empty() || !filter.prebuilt_membership.empty() ||
      !filter.prebuilt_scalar_compare.empty() ||
      !filter.disjunctive_branches.empty() || filter.needs_unsigned_tagging ||
      !filter.residual.empty()) {
    return false;
  }
  const Schema& schema = table.GetSchema();
  constexpr double kThreshold = 0.05;
  for (size_t i = 0; i < table.IndexCount(); ++i) {
    const Index& index = table.GetIndex(i);
    if (index.sc_.key_.empty() ||
        context.txn_.IndexKeysMayBeStale(index.Root())) {
      continue;
    }
    double fraction = 1.0;
    if (ComputeIndexRangeFraction(index, schema, statistics, filter_schema,
                                  projection, filter, &fraction, nullptr,
                                  nullptr) &&
        fraction >= 0 && fraction < kThreshold) {
      return true;
    }
  }
  return false;
}

namespace {

void MaterializeSingleArenaRow(const BaseRelationArena& arena,
                               const Schema& schema, size_t index, Row* row) {
  const size_t stride = arena.stride;
  const int64_t* cells = arena.cells.data() + (index * stride);
  row->values_.resize(stride);
  for (size_t c = 0; c < stride; ++c) {
    Value& dst = row->values_[c];
    if (arena.IsNull(index, c)) [[unlikely]] {
      if (dst.type != VT::kNull) {
        dst = Value();
      }
      continue;
    }
    const VT type = arena.slot_types.size() == stride
                        ? arena.slot_types[c]
                        : schema.GetColumn(c).Type();
    if (type == VT::kVarChar) {
      const SV sv = arena.Varchar(index, c);
      dst.type = VT::kVarChar;
      dst.owned_data.assign(sv);
      dst.value.varchar_value = dst.owned_data;
    } else if (type == VT::kDouble) {
      dst.type = VT::kDouble;
      dst.value.double_value = std::bit_cast<double>(cells[c]);
    } else {
      dst.type = type;
      dst.value.int_value = cells[c];
      if (type == VT::kInt64 && schema.ColumnCount() > c &&
          schema.GetColumn(c).IsUnsigned()) [[unlikely]] {
        dst.SetUnsigned();
      }
    }
  }
}

Opt<bool> TryMatchSimpleCompareArena(const BaseRelationArena& arena, size_t row,
                                     const SimpleComparePredicate& pred) {
  const size_t stride = arena.stride;
  if (pred.column >= stride || arena.slot_types.size() != stride) {
    return std::nullopt;
  }
  const int64_t* row_cells = arena.cells.data() + (row * stride);
  const VT lt = arena.slot_types[pred.column];
  if (pred.column_payload) {
    if (pred.right_column >= stride) {
      return std::nullopt;
    }
    if (arena.IsNull(row, pred.column) ||
        arena.IsNull(row, pred.right_column)) {
      return false;
    }
    const VT rt = arena.slot_types[pred.right_column];
    if ((lt == VT::kInt64 || lt == VT::kDate) &&
        (rt == VT::kInt64 || rt == VT::kDate)) {
      return ComparePositional(pred.op, row_cells[pred.column],
                               row_cells[pred.right_column]);
    }
    if (lt == VT::kDouble && rt == VT::kDouble) {
      return ComparePositional(
          pred.op, std::bit_cast<double>(row_cells[pred.column]),
          std::bit_cast<double>(row_cells[pred.right_column]));
    }
    if (lt == VT::kVarChar && rt == VT::kVarChar) {
      const SV lhs = arena.Varchar(row, pred.column);
      const SV rhs = arena.Varchar(row, pred.right_column);
      if (LooksLikeTimestampText(lhs) && LooksLikeTimestampText(rhs)) {
        return std::nullopt;
      }
      return ComparePositional(pred.op, lhs, rhs);
    }
    return std::nullopt;
  }
  if (arena.IsNull(row, pred.column) || pred.constant.IsNull()) {
    return false;
  }
  if (pred.int_payload && !pred.constant.IsUnsigned() &&
      (lt == VT::kInt64 || lt == VT::kDate)) {
    return ComparePositional(pred.op, row_cells[pred.column],
                             pred.int_constant);
  }
  if (pred.double_payload && lt == VT::kDouble) {
    return ComparePositional(pred.op,
                             std::bit_cast<double>(row_cells[pred.column]),
                             pred.double_constant);
  }
  if (lt == VT::kVarChar && pred.constant.type == VT::kVarChar &&
      !pred.constant.IsCaseInsensitive()) {
    const SV l = arena.Varchar(row, pred.column);
    const SV r = pred.constant.value.varchar_value;
    if (pred.op == BO::kLike || pred.op == BO::kNotLike) {
      const bool matched = FastLikeMatch(l, r);
      return pred.op == BO::kLike ? matched : !matched;
    }
    if (pred.plain_string_payload) {
      return ComparePositional(pred.op, l, r);
    }
  }
  return std::nullopt;
}

}  // namespace

bool TryFilterArenaCache(Txn& context, const BaseRelationArena& arena,
                         const Schema& cached_schema,
                         const CompiledScanFilter* filter,
                         const Schema* filter_view, const Scope* outer,
                         const CteMap& ctes,
                         const ScanRuntimeFilter* runtime_filter,
                         Relation* result, Status* error) {
  if (arena.rows == 0 || arena.slot_types.size() != arena.stride) {
    return false;
  }
  for (size_t c = 0; c < cached_schema.ColumnCount(); ++c) {
    if (cached_schema.GetColumn(c).IsUnsigned()) {
      return false;
    }
  }
  if (filter != nullptr && filter->compile_decided_reject) {
    return true;
  }
  const bool has_non_simple =
      filter != nullptr &&
      (filter->needs_unsigned_tagging || !filter->prefix_in.empty() ||
       !filter->prebuilt_membership.empty() ||
       !filter->prebuilt_scalar_compare.empty() || !filter->residual.empty() ||
       !filter->disjunctive_branches.empty());
  const WorkerScanFilterPrograms programs =
      (filter != nullptr && has_non_simple && filter_view != nullptr)
          ? CompileWorkerFilter(*filter, *filter_view)
          : WorkerScanFilterPrograms{};
  constexpr size_t kMinParallelFilterRows = 32768;
  const size_t workers =
      (!EnvOff("TINYLAMB_DISABLE_PARALLEL_RELATION_FILTER") &&
       arena.rows >= kMinParallelFilterRows &&
       (!has_non_simple || programs.complete))
          ? ParallelWorkerCount(arena.rows / 8192)
          : 1;

  auto row_passes_precheck = [&](size_t r, size_t* key_rej,
                                 size_t* key_null_rej,
                                 bool* all_simple_decided) -> bool {
    if (runtime_filter != nullptr && runtime_filter->enabled() &&
        runtime_filter->column < arena.stride) {
      const slot_t col = runtime_filter->column;
      const bool is_null = arena.IsNull(r, col);
      const int64_t val = is_null ? 0 : arena.cells[(r * arena.stride) + col];
      if (runtime_filter->Reject(static_cast<int8_t>(arena.slot_types[col]),
                                 is_null, val)) {
        ++(*key_rej);
        if (is_null) {
          ++(*key_null_rej);
        }
        return false;
      }
    }
    *all_simple_decided = true;
    if (filter != nullptr) {
      for (const SimpleComparePredicate& pred : filter->simple) {
        const Opt<bool> verdict = TryMatchSimpleCompareArena(arena, r, pred);
        if (!verdict.has_value()) {
          *all_simple_decided = false;
        } else if (!*verdict) {
          return false;
        }
      }
    }
    return true;
  };

  if (workers > 1) {
    Vec<Relation> shards(workers);
    struct DeferredRow {
      size_t preceding_rows;
      Row row;
    };
    Vec<Vec<DeferredRow>> deferred(workers);
    std::atomic<size_t> key_rejected{0}, key_null_rejected{0};
    const size_t chunk_rows = (arena.rows + workers - 1) / workers;
    const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
    std::atomic<bool> timed_out{false};
    const Status error_ex = RunParallelTasks(workers, [&](size_t w) {
      Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
      auto& local = shards[w];
      size_t local_key_rej = 0, local_key_null_rej = 0, accepted_rows = 0;
      const size_t begin = w * chunk_rows;
      const size_t end = std::min(arena.rows, begin + chunk_rows);
      Row row;
      auto accept_row = [&]() {
        ++accepted_rows;
        local.AddRow(std::move(row));
        row = Row();
      };
      auto defer_row = [&]() {
        deferred[w].push_back({accepted_rows, std::move(row)});
        row = Row();
      };
      for (size_t r = begin; r < end; ++r) {
        if (((r - begin) & 4095U) == 0) {
          if (timed_out.load(std::memory_order_relaxed)) {
            return;
          }
          if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
            timed_out.store(true, std::memory_order_relaxed);
            return;
          }
        }
        bool all_simple_decided = true;
        if (!row_passes_precheck(r, &local_key_rej, &local_key_null_rej,
                                 &all_simple_decided)) {
          continue;
        }
        MaterializeSingleArenaRow(arena, cached_schema, r, &row);
        if (!has_non_simple && all_simple_decided) {
          accept_row();
          continue;
        }
        if (filter != nullptr && filter_view != nullptr && programs.complete) {
          const int verdict =
              MatchScanFilterWorker(row, *filter_view, *filter, programs);
          if (verdict == 1) {
            accept_row();
          } else if (verdict != 0) {
            defer_row();
          }
        } else {
          defer_row();
        }
      }
      key_rejected.fetch_add(local_key_rej, std::memory_order_relaxed);
      key_null_rejected.fetch_add(local_key_null_rej,
                                  std::memory_order_relaxed);
    });
    const auto record_error = [&](Status status) {
      if (error != nullptr && error->ok() && status != Status::kSuccess) {
        *error = std::move(status);
      }
    };
    if (timed_out.load(std::memory_order_relaxed)) {
      record_error(Transaction::CheckThreadStatementTimeout());
      return true;
    }
    if (error_ex != Status::kSuccess) {
      record_error(error_ex);
      return true;
    }
    for (size_t w = 0; w < workers; ++w) {
      record_error(shards[w].FinishSpill());
      if (deferred[w].empty() && !shards[w].HasSpill()) {
        result->MergeInMemoryShard(std::move(shards[w]));
      } else {
        size_t accepted_rows = 0, deferred_index = 0;
        const auto emit_deferred = [&] {
          while (deferred_index < deferred[w].size() &&
                 deferred[w][deferred_index].preceding_rows == accepted_rows) {
            Row& row = deferred[w][deferred_index++].row;
            Status deferred_error{Status::kSuccess};
            if (filter == nullptr ||
                MatchScanFilter(row, *filter_view, *filter, outer, context,
                                ctes, &deferred_error)) {
              result->AddRow(std::move(row));
            }
            record_error(std::move(deferred_error));
          }
        };
        const auto emit_row = [&](auto&& row) {
          emit_deferred();
          result->AddRow(std::forward<decltype(row)>(row));
          ++accepted_rows;
        };
        if (shards[w].HasSpill()) {
          record_error(shards[w].ForEachRow(emit_row));
        } else {
          for (Row& row : shards[w].rows) {
            emit_row(std::move(row));
          }
        }
        emit_deferred();
      }
      deferred[w].clear();
      record_error(shards[w].GetStatus());
      shards[w].ResetContents();
    }
    if (RT* rt = context.execution_runtime()) {
      rt->key_filter_rejected += key_rejected.load();
      rt->key_filter_null_rejected += key_null_rejected.load();
    }
    return true;
  }

  size_t key_rej = 0, key_null_rej = 0;
  for (size_t r = 0; r < arena.rows; ++r) {
    if (error != nullptr && !error->ok()) {
      break;
    }
    bool all_simple_decided = true;
    if (!row_passes_precheck(r, &key_rej, &key_null_rej, &all_simple_decided)) {
      continue;
    }
    Row row;
    MaterializeSingleArenaRow(arena, cached_schema, r, &row);
    if ((!has_non_simple && all_simple_decided) || filter == nullptr ||
        MatchScanFilter(row, *filter_view, *filter, outer, context, ctes,
                        error)) {
      result->AddRow(std::move(row));
    }
  }
  if (RT* rt = context.execution_runtime()) {
    rt->key_filter_rejected += key_rej;
    rt->key_filter_null_rejected += key_null_rej;
  }
  return true;
}

namespace {

const BaseRelationArena* FindUnboxedArena(RT* runtime,
                                          const Relation& cached_relation,
                                          const Str& cache_key) {
  if (runtime == nullptr || !cached_relation.rows.empty() ||
      cached_relation.HasSpill() || cached_relation.HasSharedRowsOnly() ||
      cached_relation.HasVirtualNullRowsOnly()) {
    return nullptr;
  }
  const auto it = runtime->base_relation_arenas.find(cache_key);
  return (it != runtime->base_relation_arenas.end() && it->second != nullptr &&
          it->second->rows > 0 && it->second->published_rowsless &&
          !it->second->rows_boxed)
             ? it->second.get()
             : nullptr;
}

Status EnsureCachedRelationRows(const BaseRelationArena* unboxed_arena,
                                const Str& cache_key, Relation* cached_relation,
                                RT* runtime) {
  if (unboxed_arena != nullptr && unboxed_arena->rows >= 32768) {
    return MaterializeCacheRowsParallel(cache_key, cached_relation, runtime);
  }
  MaterializeCacheRowsIfNeeded(cache_key, cached_relation, runtime);
  return Status::kSuccess;
}

Status LoadFromCachedBase(Txn& context, const SelectSource& source,
                          const Scope* outer, const CteMap& ctes,
                          const Exprs* scan_predicates,
                          const ScanRuntimeFilter* int_runtime_filter,
                          const Str& cache_key, const Str& load_qualifier,
                          Relation* cached_entry, Relation* result) {
  RT* runtime = context.execution_runtime();
  Relation& cached_relation = *cached_entry;
  result->schema = cached_relation.schema;
  RETURN_IF_FAIL(cached_relation.FinishSpill());
  RETURN_IF_FAIL(cached_relation.GetStatus());
  const BaseRelationArena* unboxed_arena =
      FindUnboxedArena(runtime, cached_relation, cache_key);
  const bool rf_active =
      int_runtime_filter != nullptr && int_runtime_filter->enabled();
  if (scan_predicates == nullptr || scan_predicates->empty()) {
    Status key_error{Status::kSuccess};
    if (cached_relation.HasSharedRowsOnly() && !rf_active) {
      result->SetSharedRows(cached_relation.shared_rows,
                            cached_relation.uniform_cell_types);
    } else if (cached_relation.HasVirtualNullRowsOnly() && !rf_active) {
      result->SetVirtualNullRows(cached_relation.virtual_null_rows);
    } else if (unboxed_arena != nullptr && rf_active &&
               TryFilterArenaCache(context, *unboxed_arena,
                                   cached_relation.schema, nullptr, nullptr,
                                   outer, ctes, int_runtime_filter, result,
                                   &key_error)) {
      RETURN_IF_FAIL(key_error);
    } else {
      RETURN_IF_FAIL(EnsureCachedRelationRows(unboxed_arena, cache_key,
                                              &cached_relation, runtime));
      RETURN_IF_FAIL(cached_relation.ForEachRow([&](const Row& row) {
        if (!RejectByRuntimeFilter(int_runtime_filter, row, runtime, true,
                                   true)) {
          result->AddRow(row);
        }
      }));
    }
    ++runtime->base_scan_cache_hits;
    return Status::kSuccess;
  }
  const auto filter_begin = std::chrono::steady_clock::now();
  const Exprs folded_scan_preds =
      FoldRowIndependentSubqueries(context, *scan_predicates, outer, ctes);
  if (unboxed_arena != nullptr && unboxed_arena->rows_boxed) {
    unboxed_arena = nullptr;
  }
  const Exprs& effective_preds =
      folded_scan_preds.empty() ? *scan_predicates : folded_scan_preds;
  const Schema filter_view =
      QualifyIfNonEmpty(cached_relation.schema, load_qualifier);
  const FilterCompileEnv compile_env{
      .context = &context,
      .outer = outer,
      .ctes = &ctes,
      .input_rows = unboxed_arena != nullptr ? unboxed_arena->rows
                                             : cached_relation.TotalRows()};
  const CompiledScanFilter scan_filter =
      CompileScanFilter(effective_preds, filter_view, &compile_env);
  Status eval_error{Status::kSuccess};
  const bool needs_snapshot = rg::any_of(*scan_predicates, [&](const Expr& p) {
    return ContainsReentrantQueryIn(p, source.table);
  });
  if (!needs_snapshot && unboxed_arena != nullptr &&
      TryFilterArenaCache(context, *unboxed_arena, cached_relation.schema,
                          &scan_filter, &filter_view, outer, ctes,
                          int_runtime_filter, result, &eval_error)) {
    RETURN_IF_FAIL(eval_error);
  } else {
    RETURN_IF_FAIL(EnsureCachedRelationRows(unboxed_arena, cache_key,
                                            &cached_relation, runtime));
    auto emit_filtered = [&](const Relation& source_rel) -> Status {
      Status iteration = source_rel.ForEachRow([&](const Row& row) {
        if (!eval_error.ok() || RejectByRuntimeFilter(int_runtime_filter, row,
                                                      runtime, true, true)) {
          return;
        }
        if (MatchScanFilter(row, filter_view, scan_filter, outer, context, ctes,
                            &eval_error)) {
          result->AddRow(row);
        }
      });
      return iteration != Status::kSuccess ? iteration : source_rel.GetStatus();
    };
    if (needs_snapshot) {
      ASSIGN_OR_RETURN(Relation, snapshot,
                       MaterializeRelation(cached_relation));
      RETURN_IF_FAIL(snapshot.FinishSpill());
      RETURN_IF_FAIL(snapshot.GetStatus());
      RETURN_IF_FAIL(emit_filtered(snapshot));
    } else {
      RETURN_IF_FAIL(emit_filtered(cached_relation));
    }
    RETURN_IF_FAIL(eval_error);
  }
  runtime->filter_ms += ElapsedMs(filter_begin);
  ++runtime->base_scan_cache_hits;
  return Status::kSuccess;
}

Str MakeKeyedCacheKey(const Str& table_name, slot_t full_key_col,
                      VT filter_type, const RuntimeFilterGroup& fg) {
  const Vec<int64_t>& exact_keys = *fg.ExactKeys();
  uint64_t h_sum = 0, h_xor = 0;
  for (int64_t k : exact_keys) {
    const uint64_t m = SplitMix64(static_cast<uint64_t>(k));
    h_sum += m;
    h_xor ^= m;
  }
  Str key = "__keyed__:" + table_name + ":";
  for (int64_t v :
       {static_cast<int64_t>(full_key_col), static_cast<int64_t>(filter_type),
        static_cast<int64_t>(exact_keys.size()), fg.Lo(), fg.Hi()}) {
    AppendInteger(key, v);
    key.push_back(':');
  }
  AppendInteger(key, h_sum);
  key.push_back(':');
  AppendInteger(key, h_xor);
  Vec<int64_t> sorted_keys(exact_keys);
  rg::sort(sorted_keys);
  ::tinylamb::ReserveGeometric(key, sorted_keys.size() * sizeof(int64_t));
  for (int64_t k : sorted_keys) {
    std::array<char, sizeof(k)> k_bytes{};
    std::memcpy(k_bytes.data(), &k, sizeof(k));
    key.append(k_bytes.data(), k_bytes.size());
  }
  return key;
}

bool TryReadKeyedCache(RT* runtime, const Str& cache_key,
                       const SelectSource& source, Relation* result) {
  const auto k_it = runtime->base_relations.find(cache_key);
  if (k_it == runtime->base_relations.end() || k_it->second == nullptr ||
      k_it->second->HasSpill()) {
    return false;
  }
  const Relation& cached_k = *k_it->second;
  Vec<slot_t> col_map;
  col_map.reserve(result->schema.ColumnCount());
  for (size_t ci = 0; ci < result->schema.ColumnCount(); ++ci) {
    const Column& wcol = result->schema.GetColumn(ci);
    Opt<slot_t> found_ci;
    for (size_t cci = 0; cci < cached_k.schema.ColumnCount(); ++cci) {
      const Column& ccol = cached_k.schema.GetColumn(cci);
      if (ccol.Name().name == wcol.Name().name && ccol.Type() == wcol.Type()) {
        found_ci = static_cast<slot_t>(cci);
        break;
      }
    }
    if (!found_ci.has_value()) {
      return false;
    }
    col_map.push_back(*found_ci);
  }
  const std::span<const Row> cached_rows = cached_k.InMemoryRows();
  result->rows.reserve(cached_rows.size());
  const size_t ncols = col_map.size();
  for (const Row& src_row : cached_rows) {
    Row dst_row;
    dst_row.values_.resize(ncols);
    for (size_t ci = 0; ci < ncols; ++ci) {
      dst_row.values_[ci] = src_row[col_map[ci]];
      if (result->schema.GetColumn(ci).IsUnsigned() &&
          dst_row.values_[ci].type == VT::kInt64) {
        dst_row.values_[ci].SetUnsigned();
      }
    }
    result->AddRow(std::move(dst_row));
  }
  ++runtime->base_scan_cache_hits;
  result->schema = QualifyIfNonEmpty(result->schema, SrcQual(source));
  return true;
}

Status LoadBaseTableSource(Txn& context, const SelectSource& source,
                           const Scope* outer, const CteMap& ctes,
                           const Vec<slot_t>* projection,
                           const Exprs* scan_predicates,
                           const ScanRuntimeFilter* int_runtime_filter,
                           Relation* out) {
  RT* rt = context.execution_runtime();
  bool reusable =
      rt != nullptr && rt->reusable_base_relations.contains(source.table);
  const bool reusable_table = reusable;
  const Str cache_key = BaseRelationCacheKey(source.table, projection);
  const Str load_qualifier = SrcQual(source);
  RelationPtr cached_entry;
  SharedBaseRelationCache* const shared_cache =
      rt != nullptr ? rt->shared_base_cache.get() : nullptr;
  struct SharedBaseSlotGuard {
    SharedBaseRelationCache* cache{nullptr};
    Str key;
    bool active{false};
    SharedBaseSlotGuard(SharedBaseRelationCache* c, Str k)
        : cache(c), key(std::move(k)) {}
    SharedBaseSlotGuard(const SharedBaseSlotGuard&) = delete;
    SharedBaseSlotGuard& operator=(const SharedBaseSlotGuard&) = delete;
    SharedBaseSlotGuard(SharedBaseSlotGuard&&) = delete;
    SharedBaseSlotGuard& operator=(SharedBaseSlotGuard&&) = delete;
    ~SharedBaseSlotGuard() {
      if (active && cache != nullptr) {
        cache->AbandonBase(key);
      }
    }
  } shared_base_guard(shared_cache, cache_key);
  if (reusable) {
    if (const auto cached = rt->base_relations.find(cache_key);
        cached != rt->base_relations.end()) {
      cached_entry = cached->second;
    }
    StatusOr<std::shared_ptr<Table>> table_chk = context.GetTable(source.table);
    const bool large_lstable =
        table_chk.HasValue() &&
        table_chk.Value()->BackingColumnarRowCount() > 131072;
    if (!cached_entry && !large_lstable && int_runtime_filter == nullptr &&
        shared_cache != nullptr && !cache_key.empty()) {
      RelationPtr shared_hit;
      if (!shared_cache->AcquireBaseSlot(cache_key, &shared_hit)) {
        if (shared_hit) {
          rt->base_relations.emplace(cache_key, shared_hit);
          cached_entry = std::move(shared_hit);
        }
      } else {
        shared_base_guard.active = true;
      }
    }
    if (cached_entry && cached_entry->rows.empty() &&
        !cached_entry->HasSpill() && !cached_entry->HasSharedRowsOnly() &&
        !cached_entry->HasVirtualNullRowsOnly()) {
      const auto arena_it = rt->base_relation_arenas.find(cache_key);
      const bool has_arena = arena_it != rt->base_relation_arenas.end() &&
                             arena_it->second != nullptr &&
                             arena_it->second->rows > 0;
      if (!has_arena) {
        ++rt->base_scan_cache_hits;
        cached_entry.reset();
        reusable = false;
      }
    } else if (!cached_entry && large_lstable) {
      rt->base_relations.emplace(cache_key, std::make_shared<Relation>(rt));
      reusable = false;
    } else if (!cached_entry && int_runtime_filter != nullptr) {
      reusable = false;
    }
  }
  const bool filter_during_scan =
      !reusable && scan_predicates != nullptr && !scan_predicates->empty();
  if (cached_entry) {
    return LoadFromCachedBase(context, source, outer, ctes, scan_predicates,
                              int_runtime_filter, cache_key, load_qualifier,
                              cached_entry.get(), out);
  }
  ASSIGN_OR_RETURN(std::shared_ptr<Table>, table,
                   context.GetTable(source.table));
  const Schema& table_schema = table->GetSchema();
  out->schema = projection != nullptr ? ProjectSchema(table_schema, *projection)
                                      : table_schema;
  size_t table_input_rows = 0;
  if (!context.txn_.HasAnyPageVersionChains()) {
    std::shared_ptr<const LSTableStore> lst_store = GetOrBuildLSTableStore(
        context.txn_, *table, true, projection, /*allow_block_lazy=*/true);
    if (lst_store != nullptr && lst_store->uncommitted_owner_txn == 0 &&
        lst_store->layout_generation == table->LayoutGeneration() &&
        lst_store->first_pid == table->FirstPageId()) {
      table_input_rows = lst_store->total_rows;
      bool any_promoted = false;
      Vec<Column> cols;
      cols.reserve(out->schema.ColumnCount());
      for (size_t ci = 0; ci < out->schema.ColumnCount(); ++ci) {
        Column col = out->schema.GetColumn(ci);
        const slot_t full_c =
            projection != nullptr ? (*projection)[ci] : static_cast<slot_t>(ci);
        if (col.GetConstraint().ctype == Constraint::kNothing &&
            full_c < lst_store->column_is_unique_nonnull.size() &&
            lst_store->column_is_unique_nonnull[full_c] != 0) {
          col = Column(col.Name(), col.Type(),
                       Constraint(Constraint::kPrimaryKey));
          any_promoted = true;
        }
        cols.push_back(std::move(col));
      }
      if (any_promoted) {
        out->schema = Schema(out->schema.Name(), std::move(cols));
      }
    }
  }
  if (table_input_rows == 0) {
    if (auto st = context.GetStats(source.table); st.HasValue()) {
      table_input_rows = st.Value()->Rows();
    }
  }
  const Schema filter_view = QualifyIfNonEmpty(out->schema, load_qualifier);
  CompiledScanFilter scan_filter;
  if (filter_during_scan) {
    const FilterCompileEnv compile_env{.context = &context,
                                       .outer = outer,
                                       .ctes = &ctes,
                                       .input_rows = table_input_rows};
    scan_filter =
        CompileScanFilter(*scan_predicates, filter_view, &compile_env);
  }
  const auto scan_begin = std::chrono::steady_clock::now();
  Opt<slot_t> full_key_column;
  if (int_runtime_filter != nullptr && int_runtime_filter->enabled()) {
    if (projection == nullptr) {
      full_key_column = int_runtime_filter->column;
    } else if (int_runtime_filter->column < projection->size()) {
      full_key_column = (*projection)[int_runtime_filter->column];
    }
  }
  Str keyed_cache_key;
  if (rt != nullptr && reusable_table &&
      !context.txn_.HasAnyPageVersionChains() &&
      (scan_predicates == nullptr || scan_predicates->empty()) &&
      full_key_column.has_value() && int_runtime_filter != nullptr &&
      int_runtime_filter->extra.empty() &&
      int_runtime_filter->group != nullptr &&
      int_runtime_filter->group->ExactKeys() != nullptr &&
      int_runtime_filter->group->ExactKeys()->size() <= 8192) {
    keyed_cache_key =
        MakeKeyedCacheKey(source.table, *full_key_column,
                          int_runtime_filter->type, *int_runtime_filter->group);
    if (TryReadKeyedCache(rt, keyed_cache_key, source, out)) {
      return Status::kSuccess;
    }
  }
  const bool iterator_handles_key_filter = full_key_column.has_value();
  Status eval_error{Status::kSuccess};
  bool indexed_ok = false;
  auto statistics =
      (!reusable && (filter_during_scan || int_runtime_filter != nullptr))
          ? context.GetStats(source.table)
          : StatusOr<std::shared_ptr<TableStatistics>>(Status::kNotExists);
  if (!reusable && filter_during_scan && int_runtime_filter == nullptr) {
    ASSIGN_OR_RETURN(
        bool, used_search,
        TrySearchIndexSource(
            context, *table,
            statistics.HasValue() ? statistics.Value().get() : nullptr,
            filter_view, projection, *scan_predicates, scan_filter, outer, ctes,
            out));
    indexed_ok = used_search;
  }
  if (!indexed_ok && statistics.HasValue()) {
    ASSIGN_OR_RETURN(
        bool, used_index,
        TrySelectiveIndexSource(context, *table, *statistics.Value(),
                                filter_view, projection, scan_filter,
                                int_runtime_filter, outer, ctes, out));
    indexed_ok = used_index;
  }
  bool effective_filter = filter_during_scan;
  if (int_runtime_filter != nullptr && !int_runtime_filter->extra.empty()) {
    if (indexed_ok) {
      const auto keep_row = [&](const Row& row) {
        return !RejectByRuntimeFilter(int_runtime_filter, row, nullptr, false,
                                      true);
      };
      if (out->HasSpill()) {
        RETURN_IF_FAIL(FilterRelationByPredicate(rt, *out, keep_row));
      } else {
        std::erase_if(out->rows, [&](const Row& r) { return !keep_row(r); });
      }
    } else {
      for (const ScanRuntimeFilter& ext : int_runtime_filter->extra) {
        if (!ext.enabled()) {
          continue;
        }
        PrebuiltMembershipPredicate pm;
        pm.column = ext.column;
        pm.negated = false;
        pm.domain_type = ext.type;
        pm.runtime_filter = ext.group;
        pm.existence = true;
        scan_filter.prebuilt_membership.push_back(std::move(pm));
        effective_filter = true;
      }
    }
  }
  bool handled_by_split_vector = false;
  if (!indexed_ok && effective_filter && scan_predicates != nullptr &&
      !scan_predicates->empty() &&
      !EnvOff("TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN")) {
    CosineRangeFilter vrf;
    if (rg::any_of(*scan_predicates, [&](const Expr& pred) {
          return TryExtractCosineRangeFilter(pred, table_schema, &vrf);
        })) {
      Vec<Row> split_rows;
      ASSIGN_OR_RETURN(bool, used_split,
                       table->TrySplitVectorRangeScan(
                           context.txn_, vrf.schema_col, vrf.query,
                           vrf.threshold, vrf.strict_less, &split_rows));
      if (used_split) {
        handled_by_split_vector = true;
        for (const Row& full_row : split_rows) {
          Row projected_row;
          const Row* row_ptr = &full_row;
          if (projection != nullptr && !projection->empty()) {
            ASSIGN_OR_RETURN(
                Row, proj,
                ProjectRowChecked(full_row, *projection,
                                  "split vector projection out of bounds"));
            projected_row = std::move(proj);
            row_ptr = &projected_row;
          }
          RecordScanRow(rt, table_schema.ColumnCount(),
                        out->schema.ColumnCount());
          bool matches = !RejectByRuntimeFilter(int_runtime_filter, *row_ptr,
                                                nullptr, true, false);
          if (matches) {
            matches = MatchScanFilter(*row_ptr, filter_view, scan_filter, outer,
                                      context, ctes, &eval_error);
            RETURN_IF_FAIL(eval_error);
          }
          if (matches) {
            out->AddRow(Row(*row_ptr));
            if (rt != nullptr) {
              ++rt->scan_output_rows;
            }
          }
        }
        RETURN_IF_FAIL(eval_error);
      }
    }
  }
  if (!indexed_ok && !handled_by_split_vector) {
    const auto integer_peeks =
        effective_filter
            ? BuildIntegerPeeks(scan_filter, projection, table_schema)
            : Vec<IntegerPeekCompare>{};
    TableScanOptions options;
    if (projection != nullptr) {
      options.projection = *projection;
    }
    options.peek_compares = integer_peeks.empty() ? nullptr : &integer_peeks;
    if (iterator_handles_key_filter) {
      options.key_column = full_key_column;
      options.runtime_filter = int_runtime_filter->group.get();
      options.runtime_filter_type = int_runtime_filter->type;
    }
    Iterator iterator = table->BeginFullScan(context.txn_, options);
    while (iterator.IsValid()) {
      Row& row = *iterator;
      RETURN_IF_FAIL(iterator.GetStatus());
      RecordScanRow(rt, table_schema.ColumnCount(), out->schema.ColumnCount());
      const bool rejected =
          !iterator_handles_key_filter &&
          RejectByRuntimeFilter(int_runtime_filter, row, rt, true, false);
      if (!rejected && (!effective_filter ||
                        MatchScanFilter(row, filter_view, scan_filter, outer,
                                        context, ctes, &eval_error))) {
        RETURN_IF_FAIL(eval_error);
        out->AddRow(std::move(row));
        if (rt != nullptr) {
          ++rt->scan_output_rows;
        }
      }
      RETURN_IF_FAIL(eval_error);
      ++iterator;
    }
    RETURN_IF_FAIL(iterator.GetStatus());
    RETURN_IF_FAIL(eval_error);
  }
  RETURN_IF_FAIL(out->FinishSpill());
  RETURN_IF_FAIL(out->GetStatus());
  if (rt != nullptr) {
    const double elapsed = ElapsedMs(scan_begin);
    rt->scan_ms += elapsed;
    if (filter_during_scan) {
      rt->filter_ms += elapsed;
    }
    if (reusable && int_runtime_filter == nullptr) {
      out->FreezeSharedRows();
      auto cached = std::make_shared<Relation>(std::move(*out));
      rt->base_relations.emplace(cache_key, cached);
      if (shared_base_guard.active && shared_cache != nullptr) {
        shared_cache->PublishBase(cache_key, cached);
        shared_base_guard.active = false;
      }
      ASSIGN_OR_RETURN(Relation, copy, MaterializeRelation(*cached));
      *out = std::move(copy);
    } else if (!keyed_cache_key.empty() && !out->HasSpill() &&
               out->InMemoryRows().size() <= 65536) {
      auto& slot = rt->base_relations[keyed_cache_key];
      if (slot == nullptr ||
          slot->schema.ColumnCount() < out->schema.ColumnCount()) {
        out->FreezeSharedRows();
        auto cached = std::make_shared<Relation>(rt);
        cached->schema = out->schema;
        if (out->HasSharedRowsOnly()) {
          cached->SetSharedRows(out->shared_rows, out->uniform_cell_types);
        }
        slot = std::move(cached);
      }
    }
    if (reusable && scan_predicates != nullptr && !scan_predicates->empty()) {
      const Schema saved_schema = out->schema;
      out->schema = QualifyIfNonEmpty(saved_schema, load_qualifier);
      RETURN_IF_FAIL(
          FilterRelation(context, out, *scan_predicates, outer, ctes));
      out->schema = saved_schema;
    }
  }
  return Status::kSuccess;
}

Status NormalizeUnsignedColumns(Txn& context, Relation* result) {
  bool has_unsigned = false;
  for (size_t i = 0; i < result->schema.ColumnCount(); ++i) {
    has_unsigned = has_unsigned || result->schema.GetColumn(i).IsUnsigned();
  }
  if (!has_unsigned) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(result->EnsureRowsMaterialized());
  RETURN_IF_FAIL(result->FinishSpill());
  RETURN_IF_FAIL(result->GetStatus());
  Relation normalized(context.execution_runtime());
  normalized.schema = result->schema;
  RETURN_IF_FAIL(result->ForEachRow([&](const Row& input) {
    Row row = input;
    for (size_t i = 0; i < row.Count() && i < normalized.schema.ColumnCount();
         ++i) {
      if (normalized.schema.GetColumn(i).IsUnsigned() &&
          row[i].type == VT::kInt64 && !row[i].IsUnsigned()) {
        row[i] = row[i].WithUnsigned();
      }
    }
    normalized.AddRow(std::move(row));
  }));
  RETURN_IF_FAIL(normalized.FinishSpill());
  RETURN_IF_FAIL(normalized.GetStatus());
  CopyExecutionStats(&normalized, *result);
  *result = std::move(normalized);
  return Status::kSuccess;
}

}  // namespace

StatusOr<Relation> LoadSource(Txn& context, const SelectSource& source,
                              const Scope* outer, const CteMap& ctes,
                              const Vec<slot_t>* projection,
                              const Exprs* scan_predicates,
                              const ScanRuntimeFilter* int_runtime_filter) {
  const Exprs* saved_scan_predicates = scan_predicates;
  if (int_runtime_filter != nullptr && !int_runtime_filter->enabled()) {
    int_runtime_filter = nullptr;
  }
  const ScanRuntimeFilter* saved_int_runtime_filter = int_runtime_filter;
  if (source.sample) {
    scan_predicates = nullptr;
    int_runtime_filter = nullptr;
  }
  Exprs folded_predicates;
  if (scan_predicates != nullptr && !scan_predicates->empty()) {
    folded_predicates =
        FoldRowIndependentSubqueries(context, *scan_predicates, outer, ctes);
    if (!folded_predicates.empty()) {
      scan_predicates = &folded_predicates;
    }
  }
  Relation result(context.execution_runtime());
  if (source.unnest) {
    ASSIGN_OR_RETURN(Value, array_val,
                     (TryEvaluate(source.unnest, Scope{.outer = outer}, nullptr,
                                  context, ctes)));
    result = UnnestValueToRelation(source, array_val);
  } else if (source.query) {
    const Relation* cached = nullptr;
    if (outer == nullptr && !source.sample &&
        source.query->WithQueries().empty() &&
        source.query->UnionAll().empty() &&
        !source.query->GetSetOperationTree() && !source.query->Qualify() &&
        source.query->DistinctOn().empty()) {
      cached = ExecuteCachedUncorrelated(context, *source.query, ctes);
    }
    if (cached != nullptr) {
      ASSIGN_OR_RETURN(Relation, materialized, MaterializeRelation(*cached));
      result = std::move(materialized);
    } else {
      ASSIGN_OR_RETURN(Relation, sub,
                       ExecuteQuery(context, *source.query, outer, ctes));
      result = std::move(sub);
    }
    // Qualify derived outputs with source alias so outer predicates resolve.
    if (!source.alias.empty()) {
      result.schema = QualifySchema(result.schema, source.alias);
    }
  } else if (const auto cte = ctes.find(source.table); cte != ctes.end()) {
    ASSIGN_OR_RETURN(Relation, materialized, MaterializeRelation(*cte->second));
    result = std::move(materialized);
  } else {
    Status st =
        LoadBaseTableSource(context, source, outer, ctes, projection,
                            scan_predicates, int_runtime_filter, &result);
    if (st.GetCode() == StatusCode::kNotExists) {
      return StatusError(StatusCode::kInvalidArgument,
                         "table " + source.table + " not found");
    }
    RETURN_IF_FAIL(st);
  }
  RETURN_IF_FAIL(NormalizeUnsignedColumns(context, &result));
  result.schema = QualifyIfNonEmpty(result.schema, SrcQual(source));
  if (source.sample) {
    RETURN_IF_FAIL(result.EnsureRowsMaterialized());
    ASSIGN_OR_RETURN(Relation, sampled,
                     (ApplyTableSample(context, source, std::move(result))));
    result = std::move(sampled);
    if (saved_scan_predicates != nullptr && !saved_scan_predicates->empty()) {
      RETURN_IF_FAIL(FilterRelation(context, &result, *saved_scan_predicates,
                                    outer, ctes));
    }
    if (saved_int_runtime_filter != nullptr &&
        saved_int_runtime_filter->enabled()) {
      if (saved_int_runtime_filter->column >= result.schema.ColumnCount()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TABLESAMPLE key filter column is out of range");
      }
      RETURN_IF_FAIL(FilterRelationByPredicate(
          context.execution_runtime(), result, [&](const Row& row) {
            return !RejectByRuntimeFilter(saved_int_runtime_filter, row,
                                          context.execution_runtime(), true,
                                          false);
          }));
    }
  }
  RETURN_IF_FAIL(result.FinishSpill());
  RETURN_IF_FAIL(result.GetStatus());
  result.peak_intermediate_rows =
      std::max(result.peak_intermediate_rows, result.TotalRows());
  return result;
}

bool ContainsQuery(const Expr& expression) {  // NOLINT(misc-no-recursion)
  if (!expression) {
    return false;
  }
  if (expression->Type() == TT::kQueryExp) {
    return true;
  }
  return rg::any_of(ExpressionChildren(expression),
                    [](const Expr& child) {  // NOLINT(misc-no-recursion)
                      return ContainsQuery(child);
                    });
}

namespace {

Expr FoldRowIndependentSubqueriesIn(  // NOLINT(misc-no-recursion)
    Txn& context, const Expr& expression, const Scope* outer,
    const CteMap& ctes, bool* changed) {
  if (!expression) {
    return expression;
  }
  if (expression->Type() == TT::kQueryExp) {
    const QueryExpression& query = expression->AsQueryExpression();
    RT* runtime = context.execution_runtime();
    if (runtime != nullptr && query.Test() == nullptr && !query.ArrayResult() &&
        ContainsOnlyUncorrelatedQueries(context, expression, ctes) &&
        !StatementContainsVolatileFunctionCached(runtime, *query.Query())) {
      Scope probe{.outer = outer};
      if (StatusOr<Value> value =
              TryEvaluate(expression, probe, nullptr, context, ctes);
          value.HasValue()) {
        *changed = true;
        return ConstantValueExp(value.MoveValue());
      }
    }
    return expression;
  }
  Exprs children = ExpressionChildren(expression);
  bool child_changed = false;
  for (Expr& child : children) {
    Expr folded =
        FoldRowIndependentSubqueriesIn(context, child, outer, ctes, changed);
    if (folded.get() != child.get()) {
      child = std::move(folded);
      child_changed = true;
    }
  }
  return child_changed ? WithExpressionChildren(expression, std::move(children))
                       : expression;
}

bool ContainsReentrantQueryIn(  // NOLINT(misc-no-recursion)
    const Expr& expression, SV table) {
  if (!expression) {
    return false;
  }
  if (expression->Type() == TT::kQueryExp) {
    const QueryExpression& query = expression->AsQueryExpression();
    std::unordered_map<Str, size_t> counts;
    CountStatementTables(*query.Query(), &counts);
    return rg::any_of(counts,
                      [&](const auto& e) { return e.first == table; }) ||
           ContainsReentrantQueryIn(query.Test(), table);
  }
  return rg::any_of(ExpressionChildren(expression),
                    [&](const Expr& child) {  // NOLINT(misc-no-recursion)
                      return ContainsReentrantQueryIn(child, table);
                    });
}

}  // namespace

Exprs FoldRowIndependentSubqueries(Txn& context, const Exprs& predicates,
                                   const Scope* outer, const CteMap& ctes) {
  if (EnvOff("TINYLAMB_DISABLE_SUBQUERY_FOLD") ||
      context.execution_runtime() == nullptr ||
      rg::none_of(predicates, [](const Expr& p) { return ContainsQuery(p); })) {
    return predicates;
  }
  Exprs folded;
  folded.reserve(predicates.size());
  bool changed = false;
  for (const Expr& predicate : predicates) {
    folded.push_back(FoldRowIndependentSubqueriesIn(context, predicate, outer,
                                                    ctes, &changed));
  }
  return changed ? folded : predicates;
}

Exprs SplitDisjuncts(const Expr& expression) {
  Exprs parts, pending;
  if (expression) {
    pending.push_back(expression);
  }
  while (!pending.empty()) {
    const Expr node = std::move(pending.back());
    pending.pop_back();
    if (!node) {
      continue;
    }
    if (node->Type() == TT::kBinaryExp &&
        node->AsBinaryExpression().Op() == BO::kOr) {
      pending.push_back(node->AsBinaryExpression().Right());
      pending.push_back(node->AsBinaryExpression().Left());
    } else {
      parts.push_back(node);
    }
  }
  return parts;
}

Expr CombineDisjuncts(const Exprs& expressions) {
  if (expressions.empty()) {
    return nullptr;
  }
  Expr result = expressions.front();
  for (size_t i = 1; i < expressions.size(); ++i) {
    result = BinaryExpressionExp(result, BO::kOr, expressions[i]);
  }
  return result;
}

Status FilterRelation(Txn& context, Relation* relation, const Exprs& predicates,
                      const Scope* outer, const CteMap& ctes) {
  if (predicates.empty()) {
    return Status::kSuccess;
  }
  const Exprs folded_predicates =
      FoldRowIndependentSubqueries(context, predicates, outer, ctes);
  const Exprs& effective_predicates =
      folded_predicates.empty() ? predicates : folded_predicates;
  const auto filter_begin = std::chrono::steady_clock::now();
  const FilterCompileEnv compile_env{.context = &context,
                                     .outer = outer,
                                     .ctes = &ctes,
                                     .input_rows = relation->TotalRows(),
                                     .input_relation = relation};
  const CompiledScanFilter scan_filter =
      CompileScanFilter(effective_predicates, relation->schema, &compile_env);
  RETURN_IF_FAIL(relation->FinishSpill());
  RETURN_IF_FAIL(relation->GetStatus());
  Relation filtered(context.execution_runtime());
  filtered.schema = relation->schema;
  CopyExecutionStats(&filtered, *relation);
  if (!scan_filter.compile_decided_reject) {
    RETURN_IF_FAIL(relation->EnsureRowsMaterialized());
    ColumnLookupCache lookup_cache;
    Status eval_error{Status::kSuccess};
    Status iteration;
    {
      ScopedCorrelatedOuter correlated_outer(context, *relation);
      iteration = relation->ForEachRow([&](const Row& row) {
        if (!eval_error.ok()) {
          return;
        }
        if (MatchScanFilter(row, relation->schema, scan_filter, outer, context,
                            ctes, &eval_error, &lookup_cache)) {
          filtered.AddRow(row);
        }
      });
    }
    RETURN_IF_FAIL(iteration);
    RETURN_IF_FAIL(eval_error);
  }
  RETURN_IF_FAIL(filtered.FinishSpill());
  RETURN_IF_FAIL(filtered.GetStatus());
  *relation = std::move(filtered);
  if (RT* rt = context.execution_runtime()) {
    rt->filter_ms += ElapsedMs(filter_begin);
  }
  return Status::kSuccess;
}

}  // namespace tinylamb::relational_detail
