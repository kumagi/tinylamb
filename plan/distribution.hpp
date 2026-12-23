// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "common/hash.hpp"
#include "common/join_kind.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "expression/named_expression.hpp"
#include "type/column_name.hpp"

namespace tinylamb::cascades {

class ImplementationRuleSet;
class Memo;
struct PhysicalProperties;
using GroupId = size_t;

// Hash means partitioned by this edge's equality key with the same hash
// function, rank numbering and fanout. Partitioned alone makes no key claim.
enum class Distribution : uint8_t {
  kAny,
  kSingle,
  kPartitioned,
  kHash,
  kReplicated
};
enum class Motion : uint8_t { kLocal, kGather, kShuffle, kBroadcast };

enum class TransferMode : uint8_t { kOff, kForward, kBoth, kAuto };
enum class Reduction : uint8_t {
  kNone,
  kFinal,
  kPartial,
  kLocalTopK,
  kThreshold
};

// Each legal partition owner represents a disjoint evaluation of the same
// relational block. Other inputs (including nested scopes) use full copies.
struct FragmentOwner {
  size_t source{};
  double rows{};
};
struct FragmentSpec {
  double input_rows{}, nested_rows{};
  std::vector<FragmentOwner> owners;
  // Non-zero width means the same cut can instead deliver live columns
  // and leave the entire aggregate above the exchange.
  double projected_rows{}, projected_bytes{};
  bool partial{};
};

struct ReductionSpec {
  std::vector<bool> ascending{};
  double groups{}, state_bytes{};
  uint64_t prefix{};
  bool rows_only{}, partitionable{}, threshold{}, force_shuffle{},
      force_threshold{};
  std::optional<FragmentSpec> fragment{};
};

struct DistributedInput {
  std::string alias, key;
  Distribution placement{Distribution::kPartitioned};
  double rows{}, row_bytes{}, build_row_bytes{};
  bool hashable{true};
  ValueType key_type{ValueType::kInt64};
  std::vector<std::string> hash_keys{};
  double selectivity{1};
};

// K14-aligned distributed partition spec shared with local radix partitioning
// (common/hash.hpp `HashSpec`). `signature` is a canonical 64-bit hash over
// equivalence-class key IDs and `seed`, invariant to edge/column permutation.
struct DistributionHashSpec {
  std::vector<std::string> canonical_keys{};
  uint64_t seed{0};
  unsigned radix_bits{HashSpec::kRadixBits};
  uint32_t partition_count{256};
  uint64_t signature{0};

  [[nodiscard]] bool CompatibleWith(
      const DistributionHashSpec& other) const noexcept {
    return signature != 0 && signature == other.signature &&
           seed == other.seed && radix_bits == other.radix_bits &&
           partition_count == other.partition_count;
  }
  [[nodiscard]] uint32_t PartitionForHash(uint64_t hash) const noexcept {
    const uint32_t count = partition_count == 0 ? 1U : partition_count;
    return HashSpec::Radix(hash, radix_bits) % count;
  }
  bool operator==(const DistributionHashSpec&) const = default;
};

struct DistributedEdge {
  size_t left, right;
  std::string left_key, right_key;
  double left_ndv{}, right_ndv{};
  size_t domain{};  // Assigned from equality classes / K14 HashSpec in search.
  std::vector<std::string> extra_left_keys{};
  std::vector<std::string> extra_right_keys{};
  JoinKind kind{JoinKind::kInner};
  DistributionHashSpec hash_spec{};
};

struct TransferEstimate {
  std::vector<double> rows;
  double bytes{}, cost{};
};

// A grouped bag represents equal live tuples by one row and COUNT(*).
// A subsequent join can carry the counts or group again on a smaller key.
enum class BagForm : uint8_t { kRows, kGrouped, kCarried };

enum class AggregateUse : uint8_t { kSum, kCount, kMin, kMax };
struct AggregateOperand {
  ColumnName column;
  double ndv{};
  AggregateUse use{AggregateUse::kSum};
};

struct DistributedStage {
  std::vector<DistributedInput> inputs;
  uint32_t ranks{};
  uint64_t broadcast_budget{};
  // Cost in byte equivalents. A stream incurs startup even if it is empty.
  double stream_cost{64}, row_cost{16};
  std::vector<DistributedEdge> edges{};
  TransferMode transfer{TransferMode::kOff};
  size_t aggregates{};
  std::array<TransferEstimate, 3> estimates{};
  ReductionSpec reduction{};
  // Absent when a consumer observes individual rows. An empty list means
  // the consumer observes only multiplicity.
  std::optional<std::vector<AggregateOperand>> aggregate_operands{};
  // Multiplier applied to network-byte cost terms (raw `network_bytes`
  // stays unscaled for telemetry and assertions).
  double network_byte_factor{1.0};
  uint32_t partition_count{256};
  uint64_t hash_seed{0};
};

struct ExchangeChoice {
  std::array<Motion, 2> motion{};
  Distribution output{Distribution::kAny};
  size_t build{};
  double network_bytes{}, cost{};
  std::string rule;
  std::optional<size_t> owner{};
  Reduction reduction{Reduction::kNone};
  // Child grouping keys, oriented like motion. Empty means no new grouping.
  std::array<std::vector<ColumnName>, 2> group_by{};
  std::array<std::vector<AggregateOperand>, 2> folds{};
  TransferMode transfer{TransferMode::kOff};
  DistributionHashSpec hash_spec{};
  JoinKind kind{JoinKind::kInner};
};

struct DistributedStep {
  size_t edge;
  ExchangeChoice exchange;
  std::vector<size_t> extra_edges{};
};

struct DistributedTree {
  // Postorder, indexed into the bound edges.
  std::vector<DistributedStep> steps;
  std::vector<std::string> scan_keys;
  double cost{};
};

// Registers distributed scan/join/reduction implementation rules (with the
// explicit Exchange enforcer) into an existing Cascades ImplementationRuleSet.
void InstallDistributedRules(ImplementationRuleSet* rules,
                             bool include_reduction = false,
                             bool reduction_project = false,
                             bool reduction_top = false);

// Runs distributed exchange planning directly inside an existing main `Memo`
// using the canonical `RuleSet::Default()` (zero overhead when
// `RuleContext::distribution == nullptr`).
[[nodiscard]] StatusOr<DistributedTree> OptimizeDistributedInMemo(
    Memo memo, GroupId root, DistributedStage stage,
    const PhysicalProperties& required,
    const std::vector<NamedExpression>* group_targets = nullptr);

[[nodiscard]] StatusOr<DistributedTree> OptimizeDistributedTree(
    DistributedStage stage);

[[nodiscard]] StatusOr<ExchangeChoice> OptimizeDistributedJoin(
    DistributedStage join);

[[nodiscard]] StatusOr<ExchangeChoice> OptimizeDistributedReduction(
    const DistributedInput& input, uint32_t ranks,
    const ReductionSpec& reduction,
    const std::vector<NamedExpression>& targets);
}  // namespace tinylamb::cascades
