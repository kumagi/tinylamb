/**
 * Copyright 2026 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "table/workload/workload.hpp"

#include <gtest/gtest.h>

#include <limits>
#include <string>

#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

TEST(WorkloadTrackerTest, RecordsEventsByNameAndSlotAndInfersStrictMajority) {
  Schema sc("t", {Column("a", ValueType::kInt64),
                  Column("b", ValueType::kInt64),
                  Column("c", ValueType::kInt64),
                  Column("d", ValueType::kInt64)});
  WorkloadTracker tracker;

  for (uint64_t i = 0; i < WorkloadTracker::kMinSamples - 1; ++i) {
    tracker.RecordFilter(sc, 0);
  }

  EXPECT_EQ(tracker.Count(sc.GetColumn(0).Name()),
            WorkloadTracker::kMinSamples - 1);
  EXPECT_EQ(tracker.InferHint(sc.GetColumn(0).Name()), AccessHint::kUnknown);
  EXPECT_EQ(tracker.InferHint(ColumnName{"", "missing"}), AccessHint::kUnknown);
  EXPECT_EQ(tracker.Count(ColumnName{"", "missing"}), 0U);

  tracker.RecordFilter(sc, 0);
  for (uint64_t i = 0; i < 16; ++i) {
    tracker.RecordAggregate(sc, 1);
    tracker.RecordPointLookup(sc, 2);
    tracker.RecordSortKey(sc, 3);
  }
  tracker.RecordFilter(sc, 99);
  tracker.RecordAggregate(sc, 99);
  tracker.RecordPointLookup(sc, 99);
  tracker.RecordSortKey(sc, 99);

  EXPECT_EQ(tracker.InferHint(sc.GetColumn(0).Name()), AccessHint::kFilter);
  EXPECT_EQ(tracker.InferHint(sc.GetColumn(1).Name()), AccessHint::kAggregate);
  EXPECT_EQ(tracker.InferHint(sc.GetColumn(2).Name()), AccessHint::kPointLookup);
  EXPECT_EQ(tracker.InferHint(sc.GetColumn(3).Name()), AccessHint::kSortKey);
  EXPECT_EQ(tracker.TotalEvents(), 64U);
}

TEST(WorkloadTrackerTest, TiesYieldUnknownAndManualHintsRemainProtected) {
  Schema sc("t", {Column("inferred", ValueType::kInt64),
                  Column("manual", ValueType::kInt64),
                  Column("tied", ValueType::kInt64)});
  sc.SetColumnHint(1, AccessHint::kAggregate);
  WorkloadTracker tracker;

  for (int i = 0; i < 16; ++i) {
    tracker.RecordFilter(sc, 0);
    tracker.RecordFilter(sc, 1);
    tracker.RecordFilter(sc, 2);
    tracker.RecordAggregate(sc, 2);
  }

  const size_t first_changed = tracker.ApplyTo(sc);

  EXPECT_EQ(first_changed, 1U);
  EXPECT_EQ(sc.GetColumn(0).Hint(), AccessHint::kFilter);
  EXPECT_EQ(sc.GetColumn(1).Hint(), AccessHint::kAggregate);
  EXPECT_EQ(sc.GetColumn(2).Hint(), AccessHint::kUnknown);

  tracker.Reset();
  for (int i = 0; i < 16; ++i) {
    tracker.RecordSortKey(sc, 0);
  }
  const size_t second_changed = tracker.ApplyTo(sc);

  EXPECT_EQ(second_changed, 1U);
  EXPECT_EQ(sc.GetColumn(0).Hint(), AccessHint::kSortKey);
  EXPECT_EQ(sc.GetColumn(1).Hint(), AccessHint::kAggregate);
}

TEST(WorkloadTrackerTest, ColumnWorkloadSatAddClampsOverflow) {
  constexpr uint64_t kMax = std::numeric_limits<uint64_t>::max();
  ColumnWorkload w;
  w.filter.store(kMax - 5);
  w.aggregate.store(10);

  EXPECT_EQ(ColumnWorkload::SatAdd(kMax - 1, 10), kMax);
  EXPECT_EQ(ColumnWorkload::SatAdd(3, 4), 7U);
  EXPECT_EQ(w.Total(), kMax);
}

}  // namespace
}  // namespace tinylamb
