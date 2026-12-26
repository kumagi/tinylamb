/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// kLsmPutBatch (docs/wal_format.md): codec bounds and the expansion every
// consumer runs instead of handling the batch form itself.

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <functional>
#include <limits>
#include <string>
#include <vector>

#include "common/crc32c.hpp"
#include "gtest/gtest.h"
#include "recovery/log_record.hpp"

namespace tinylamb {
namespace {

LogRecord Batch(const std::vector<std::string>& prefixes,
                std::string_view suffix = "@pos") {
  return LogRecord::LsmPutBatchLogRecord(/*prev=*/40, /*txn=*/7,
                                         /*tree_id=*/99, suffix, prefixes);
}

// Re-serializes `record` with its body patched by `mutate` and a fresh CRC,
// so the decoder's semantic checks (not the CRC) must reject it.
std::string Resealed(const LogRecord& record,
                     const std::function<void(LogRecord*)>& mutate) {
  LogRecord copy = record;
  mutate(&copy);
  return copy.Serialize();
}

TEST(LogRecordBatchTest, RoundTripsAndExpandsToSinglePuts) {
  const LogRecord batch = Batch({"a", "b", "c"});

  const std::string bytes = batch.Serialize();
  LogRecord decoded;
  ASSERT_EQ(decoded.Deserialize(bytes.data(), bytes.size()), bytes.size());

  decoded.record_lsn = 1234;
  EXPECT_EQ(decoded.type, LogType::kLsmPutBatch);
  EXPECT_EQ(decoded.LsmBatchKeys(),
            (std::vector<std::string>{"a@pos", "b@pos", "c@pos"}));
  EXPECT_TRUE(decoded.LsmBatchContainsKey("b@pos"));
  EXPECT_FALSE(decoded.LsmBatchContainsKey("b@po"));
  EXPECT_FALSE(decoded.LsmBatchContainsKey("d@pos"));
  const std::vector<LogRecord> puts = decoded.ExpandLsmPutBatch();
  ASSERT_EQ(puts.size(), 3U);
  for (const LogRecord& put : puts) {
    EXPECT_EQ(put.type, LogType::kLsmPut);
    EXPECT_EQ(put.pid, 99U);
    EXPECT_EQ(put.owner, 7U);
    EXPECT_EQ(put.prev_lsn, 40U);
    EXPECT_EQ(put.record_lsn, 1234U);
    EXPECT_TRUE(put.redo_data.empty());
    EXPECT_TRUE(put.undo_data.empty());
    EXPECT_FALSE(put.lsm_had_prev);
  }
  EXPECT_EQ(puts[2].key, "c@pos");
  EXPECT_STREQ(LogTypeName(LogType::kLsmPutBatch), "kLsmPutBatch");
}

TEST(LogRecordBatchTest, RejectsMalformedBatches) {
  const LogRecord batch = Batch({"a", "b"});
  const auto rejected = [](const std::string& bytes) {
    LogRecord decoded;
    return decoded.Deserialize(bytes.data(), bytes.size()) == 0 &&
           decoded.type == LogType::kUnknown;
  };

  EXPECT_TRUE(rejected(Batch({"b", "a"}).Serialize()));    // unsorted
  EXPECT_TRUE(rejected(Batch({"a", "a"}).Serialize()));    // duplicate
  EXPECT_TRUE(rejected(Batch({}).Serialize()));            // empty
  EXPECT_TRUE(rejected(Resealed(batch, [](LogRecord* r) {  // had_prev
    r->lsm_had_prev = true;
  })));
  EXPECT_TRUE(rejected(Resealed(batch, [](LogRecord* r) {  // trailing byte
    r->redo_data.push_back('x');
  })));
  EXPECT_TRUE(rejected(Resealed(batch, [](LogRecord* r) {  // count too big
    const uint32_t count = 3;
    std::memcpy(r->redo_data.data(), &count, sizeof(count));
  })));
  std::vector<std::string> too_many;
  for (size_t i = 0; i <= LogRecord::kMaxLsmBatchKeys; ++i) {
    const std::string digits = std::to_string(i);
    std::string name(8 - digits.size(), '0');
    name += digits;
    too_many.emplace_back(std::move(name));
  }
  EXPECT_TRUE(rejected(Batch(too_many).Serialize()));
  too_many.pop_back();
  EXPECT_FALSE(rejected(Batch(too_many).Serialize()));
  std::string flipped = batch.Serialize();
  flipped[flipped.size() / 2] ^= 0x01;  // CRC mismatch
  EXPECT_TRUE(rejected(flipped));
}

TEST(LogRecordBatchTest, RejectsTheOldVersion) {
  EXPECT_EQ(LogRecord::kCurrentVersion, 12U);
  for (const uint16_t old_version :
       {uint16_t{7}, uint16_t{8}, uint16_t{9}, uint16_t{10}, uint16_t{11}}) {
    std::string bytes = Batch({"a"}).Serialize();
    std::memcpy(bytes.data() + 2, &old_version, sizeof(old_version));
    const uint32_t crc = Crc32C(bytes.data(), bytes.size() - sizeof(uint32_t));
    std::memcpy(bytes.data() + bytes.size() - sizeof(uint32_t), &crc,
                sizeof(crc));

    LogRecord decoded;
    EXPECT_EQ(decoded.Deserialize(bytes.data(), bytes.size()), 0U)
        << old_version;
  }
}

TEST(LogRecordBatchTest, TableLayoutMetaRoundTripAndValidation) {
  const LogRecord valid = LogRecord::TableLayoutMetaLogRecord(
      /*prev=*/128, /*txn=*/7, /*first_pid=*/11, /*layout_epoch=*/42,
      /*mutation_delta=*/9,
      LogRecord::kLayoutMetaMutate | LogRecord::kLayoutMetaResetMutations);
  const std::string wire = valid.Serialize();
  EXPECT_EQ(wire.size(), 60U);

  LogRecord decoded;
  EXPECT_EQ(decoded.Deserialize(wire.data(), wire.size()), wire.size());
  EXPECT_EQ(decoded, valid);
  uint64_t decoded_del = 99;
  EXPECT_TRUE(decoded.DecodeTableLayoutMetaDeletedDelta(&decoded_del));
  EXPECT_EQ(decoded_del, 0U);
  EXPECT_STREQ(LogTypeName(LogType::kTableLayoutMeta), "kTableLayoutMeta");

  const LogRecord with_del = LogRecord::TableLayoutMetaLogRecord(
      /*prev=*/128, /*txn=*/7, /*first_pid=*/11, /*layout_epoch=*/42,
      /*mutation_delta=*/9, LogRecord::kLayoutMetaMutate,
      /*deleted_mutation_delta=*/5);
  const std::string del_wire = with_del.Serialize();
  EXPECT_EQ(del_wire.size(), 68U);
  LogRecord del_decoded;
  EXPECT_EQ(del_decoded.Deserialize(del_wire.data(), del_wire.size()),
            del_wire.size());
  EXPECT_EQ(del_decoded, with_del);
  EXPECT_TRUE(del_decoded.DecodeTableLayoutMetaDeletedDelta(&decoded_del));
  EXPECT_EQ(decoded_del, 5U);

  const LogRecord drop = LogRecord::TableLayoutMetaLogRecord(
      0, 8, 11, 0, 0, LogRecord::kLayoutMetaDrop);
  const std::string drop_wire = drop.Serialize();
  LogRecord drop_decoded;
  EXPECT_EQ(drop_decoded.Deserialize(drop_wire.data(), drop_wire.size()),
            drop_wire.size());
  EXPECT_EQ(drop_decoded, drop);

  const auto is_rejected = [](LogRecord rec) {
    const std::string bytes = rec.Serialize();
    LogRecord out;
    return out.Deserialize(bytes.data(), bytes.size()) == 0U;
  };
  EXPECT_TRUE(is_rejected(LogRecord::TableLayoutMetaLogRecord(
      0, 1, 0, 1, 0, LogRecord::kLayoutMetaCreate)));
  EXPECT_TRUE(is_rejected(LogRecord::TableLayoutMetaLogRecord(
      0, 1, std::numeric_limits<page_id_t>::max(), 1, 0,
      LogRecord::kLayoutMetaCreate)));
  EXPECT_TRUE(is_rejected(LogRecord::TableLayoutMetaLogRecord(
      0, 1, 11, 0, 0, LogRecord::kLayoutMetaMutate)));
  EXPECT_TRUE(is_rejected(
      LogRecord::TableLayoutMetaLogRecord(0, 1, 11, 1, 0, uint16_t{0x10})));
  EXPECT_TRUE(is_rejected(LogRecord::TableLayoutMetaLogRecord(
      0, 1, 11, 1, 0, LogRecord::kLayoutMetaDrop)));
  EXPECT_TRUE(is_rejected(LogRecord::TableLayoutMetaLogRecord(
      0, 1, 11, 0, 5, LogRecord::kLayoutMetaDrop)));
  EXPECT_TRUE(is_rejected(LogRecord::TableLayoutMetaLogRecord(
      0, 1, 11, 0, 0,
      LogRecord::kLayoutMetaDrop | LogRecord::kLayoutMetaMutate)));
  LogRecord bad_flag = valid;
  bad_flag.lsm_had_prev = true;
  EXPECT_TRUE(is_rejected(bad_flag));
  EXPECT_TRUE(is_rejected(LogRecord::TableLayoutMetaLogRecord(
      0, 1, 11, 1, 5, LogRecord::kLayoutMetaMutate, 6)));
  EXPECT_TRUE(is_rejected(LogRecord::TableLayoutMetaLogRecord(
      0, 1, 11, 0, 0, LogRecord::kLayoutMetaDrop, 1)));
  LogRecord bad_zero_del = valid;
  bad_zero_del.redo_data.assign(sizeof(uint64_t), '\0');
  EXPECT_TRUE(is_rejected(bad_zero_del));
  LogRecord bad_len_del = valid;
  bad_len_del.redo_data = "abc";
  EXPECT_TRUE(is_rejected(bad_len_del));
}

}  // namespace
}  // namespace tinylamb
