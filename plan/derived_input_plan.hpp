/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_DERIVED_INPUT_PLAN_HPP
#define TINYLAMB_PLAN_DERIVED_INPUT_PLAN_HPP

#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"

namespace tinylamb {

struct ImportedRelation;

// A relation already bound outside this memo. The optimizer sees only the
// input contract. It cannot descend into an earlier memo or rewrite its code.
class DerivedInputPlan final : public PlanBase {
 public:
  struct Properties {
    Schema schema;
    TableStatistics stats;
    size_t access_rows{};
    bool parameters{}, snapshot{};
    // Present for a filter-transparent grouped input. Zero means no direct
    // column lineage, e.g. a computed output or an aggregate result.
    std::optional<std::vector<double>> group_domains;
    std::string label, explanation;
  };
  DerivedInputPlan(std::shared_ptr<const ImportedRelation> source,
                   Properties facts)
      : source_(std::move(source)), facts_(std::move(facts)) {}
  PlanKind NodeKind() const noexcept override {
    return PlanKind::kDerivedInput;
  }
  const ImportedRelation* Source() const { return source_.get(); }
  const auto& GroupDomains() const { return facts_.group_domains; }
  const Table* ScanSource() const override { return nullptr; }
  const Schema& GetSchema() const override { return facts_.schema; }
  const TableStatistics& GetStats() const override { return facts_.stats; }
  size_t AccessRowCount() const override { return facts_.access_rows; }
  size_t EmitRowCount() const override { return facts_.stats.LiveRows(); }
  bool ContainsParameterSlots() const override { return facts_.parameters; }
  bool DependsOnClusteredOrder() const override {
    return DependsOnSnapshotProof() || facts_.snapshot;
  }
  void Dump(std::ostream& out, int indent) const override {
    out << Indent(indent) << ToString() << '\n';
    std::string_view rest = facts_.explanation;
    while (!rest.empty()) {
      const auto end = rest.find('\n');
      out << Indent(indent + 2) << rest.substr(0, end) << '\n';
      if (end == std::string_view::npos) break;
      rest.remove_prefix(end + 1);
    }
  }
  std::string ToString() const override { return facts_.label; }

 private:
  const std::shared_ptr<const ImportedRelation> source_;
  const Properties facts_;
};
}  // namespace tinylamb
#endif
