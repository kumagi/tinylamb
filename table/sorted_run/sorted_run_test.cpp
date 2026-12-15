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

#include "table/sorted_run/sorted_run.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <limits>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/platform/endian.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

SortedRun BuildRunFromOps(const Schema& sc,
                          const std::vector<std::pair<Row, bool>>& ops,
                          size_t gen) {
  std::map<std::string, std::pair<Row, bool>> ordered;
  for (const auto& [row, del] : ops) {
    ordered.insert_or_assign(row.EncodeKeyMemcomparableFormat(sc),
                             std::pair<Row, bool>{del ? Row{} : row, del});
  }
  std::vector<char> blob;
  std::vector<SortedRun::Entry> index;
  index.reserve(ordered.size());
  for (const auto& [key, entry] : ordered) {
    const auto key_off = static_cast<uint32_t>(blob.size());
    const uint32_t be_len = htobe32(static_cast<uint32_t>(key.size()));
    std::array<char, sizeof(be_len)> len_bytes{};
    std::memcpy(len_bytes.data(), &be_len, sizeof(be_len));
    blob.insert(blob.end(), len_bytes.begin(), len_bytes.end());
    blob.insert(blob.end(), key.begin(), key.end());
    const auto row_off = static_cast<uint32_t>(blob.size());
    if (!entry.second) {
      std::vector<char> buf(entry.first.Size());
      entry.first.Serialize(buf.data());
      blob.insert(blob.end(), buf.begin(), buf.end());
    }
    index.emplace_back(key_off, row_off, entry.second);
  }
  return {std::move(blob), std::move(index), gen};
}

TEST(SortedRunTest, LookupFindIterationAndStreamFormattingWork) {
  const Schema sc("items", {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kVarChar)});
  const Row r1({Value(10), Value("ten")});
  const Row r2({Value(20), Value("twenty")});
  const Row r3({Value(30), Value("thirty")});
  const SortedRun run =
      BuildRunFromOps(sc, {{r1, false}, {r2, true}, {r3, false}}, 42);

  Row found;
  const std::string k1 = r1.EncodeKeyMemcomparableFormat(sc);
  const std::string k2 = r2.EncodeKeyMemcomparableFormat(sc);
  const std::string missing =
      Row({Value(99), Value("")}).EncodeKeyMemcomparableFormat(sc);

  EXPECT_EQ(run.Size(), 3U);
  EXPECT_EQ(run.Generation(), 42U);
  EXPECT_EQ(run.Lookup(k1, sc, nullptr), Status::kInvalidArgument);
  EXPECT_EQ(run.Lookup(k1, sc, &found), Status::kSuccess);
  EXPECT_EQ(found[1].AsStringView(), "ten");
  EXPECT_EQ(run.Lookup(k2, sc, &found), Status::kDeleted);
  EXPECT_EQ(run.Lookup(missing, sc, &found), Status::kNotExists);

  const StatusOr<Row> f1 = run.Find(k1, sc);
  const StatusOr<Row> f2 = run.Find(k2, sc);
  EXPECT_TRUE(f1.HasValue());
  EXPECT_FALSE(f2.HasValue());
  EXPECT_EQ(f2.GetStatus(), Status::kNotExists);

  auto it = run.Begin(sc);
  auto it2 = run.Begin(sc);
  EXPECT_EQ(it, it2);
  EXPECT_TRUE(it.IsValid());
  EXPECT_EQ(it.Generation(), 42U);
  EXPECT_FALSE(it.IsDeleted());
  EXPECT_EQ(it.Key(), k1);
  EXPECT_EQ(it.Value()[1].AsStringView(), "ten");

  ++it;
  EXPECT_NE(it, it2);
  EXPECT_TRUE(it.IsDeleted());

  ++it;
  ++it;
  EXPECT_FALSE(it.IsValid());
  EXPECT_FALSE(it.IsDeleted());
  EXPECT_EQ(it.Generation(), 0U);
  EXPECT_THROW((void)run.GetEntry(99), std::out_of_range);

  std::ostringstream os;
  os << run << " " << run.GetEntry(1);
  EXPECT_NE(os.str().find("gen=42"), std::string::npos);
  EXPECT_NE(os.str().find("(deleted)"), std::string::npos);
}

TEST(SortedRunTest, HandlesCorruptAndOutOfBoundsEntriesSafely) {
  const Schema sc("items", {Column("k", ValueType::kInt64),
                            Column("v", ValueType::kVarChar)});
  std::vector<char> blob(8, '\0');
  const uint32_t huge_len = htobe32(9999U);
  std::memcpy(blob.data(), &huge_len, sizeof(huge_len));
  const SortedRun::Entry clamped_key(0, 0, false);
  const SortedRun::Entry oob_key(100, 100, false);
  const SortedRun::Entry corrupt_row(0, 0, false);
  const SortedRun run(blob, {oob_key, corrupt_row}, 7);

  Row reusable({Value(1), Value("keep")});
  Row cleared_row({Value(1), Value("clear_me")});

  EXPECT_EQ(oob_key.Compare("a", blob), -1);
  EXPECT_TRUE(oob_key.KeyView(blob).empty());
  EXPECT_EQ(clamped_key.KeyView(blob).size(), 4U);
  EXPECT_FALSE(oob_key.BuildRowInto(blob, sc, &reusable));
  EXPECT_FALSE(corrupt_row.BuildRowInto(blob, sc, &cleared_row));
  EXPECT_EQ(cleared_row.Count(), 0U);
  EXPECT_EQ(corrupt_row.BuildRow(blob, sc).Count(), 0U);
  EXPECT_EQ(run.Lookup(clamped_key.BuildKey(blob), sc, &cleared_row),
            Status::kCorruption);
}

}  // namespace
}  // namespace tinylamb
