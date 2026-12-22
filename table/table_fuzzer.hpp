/**
 * Copyright 2023 KUMAZAKI Hiroki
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

#ifndef TINYLAMB_TABLE_FUZZER_HPP
#define TINYLAMB_TABLE_FUZZER_HPP
#include <filesystem>
#include <memory>
#include <string>
#include <system_error>
#include <unordered_map>

#include "common/byte_stream_fuzzer_util.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "database/database.hpp"
#include "database/database_files.hpp"
#include "database/page_storage.hpp"
#include "index/index_schema.hpp"
#include "table.hpp"
#include "type/constraint.hpp"
#include "type/schema.hpp"

namespace tinylamb {

// Byte-driven table fuzzer.  The input directly encodes an Insert / Delete /
// Verify operation stream with row values taken from the same buffer, so
// libFuzzer can steer value shapes and interleavings toward row-page and
// secondary-index edge cases instead of sampling a PRNG.
inline void Try(const uint8_t* data, size_t size, bool verbose) {
  ByteStream stream(data, size);
  std::string db_name = RandomString();
  std::unique_ptr<Database> db;
  const ScopeExit cleanup_guard([&] {
    const std::string& name = db_name;
    auto& db_ref = db;
    if (db_ref != nullptr) {
      db_ref->DeleteAll();
      db_ref.reset();
    }
    std::error_code ec;
    for (const char* suffix :
         {".db", ".tmp", ".db.tmp", ".db.ckpt", ".db.ckpt.tmp", ".ckpt",
          ".ckpt.tmp", ".log", ".log.meta", ".log.meta.tmp", ".last_checkpoint",
          ".last_checkpoint.tmp"}) {
      std::filesystem::remove(name + suffix, ec);
    }
    database_files::RemoveCompanionStorageFiles(name + ".db");
    database_files::RemoveCompanionStorageFiles(name);
    database_files::RemoveWalSegmentFiles(name + ".log");
  });

  auto db_or = Database::Create(db_name);
  if (!db_or.HasValue()) {
    // File creation / out-of-space failures are environmental, not engine
    // bugs: bail out rather than tripping MoveValue()'s contract check.
    return;
  }
  db = db_or.MoveValue();

  Schema schema("FuzzerTable", {Column("f_id", ValueType::kInt64,
                                       Constraint(Constraint::kIndex)),
                                Column("name", ValueType::kVarChar),
                                Column("double", ValueType::kDouble)});
  {
    TransactionContext ctx = db->BeginContext();
    if (!db->CreateTable(ctx, schema).HasValue() ||
        db->CreateIndex(ctx, "FuzzerTable", {"num_idx", {0}}) !=
            Status::kSuccess ||
        db->CreateIndex(ctx, "FuzzerTable", {"str_idx", {1}}) !=
            Status::kSuccess) {
      // Setup failure (e.g. kNoSpace) must not leave the model assuming two
      // indexes that were never created; it is not an engine bug either.
      return;
    }
    assert(ctx.txn_.PreCommit() == Status::kSuccess);
  }

  std::unordered_map<RowPosition, Row> rows;
  constexpr size_t kMaxOps = 200;
  for (size_t i = 0; i < kMaxOps && stream.Remaining(); ++i) {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_CRASH(Table, table, db->GetTable(ctx, "FuzzerTable"));
    switch (stream.Pick(3)) {
      case 0: {  // Insert
        Row new_row({Value(static_cast<int64_t>(stream.Pick(1000))),
                     Value(std::string(stream.Bytes(stream.Pick(64)))),
                     Value(static_cast<double>(stream.Pick(1000)))});
        if (verbose) {
          LOG(DEBUG) << "Insert: " << new_row;
        }
        StatusOr<RowPosition> rp = table.Insert(ctx.txn_, new_row);
        if (rp.GetStatus() == Status::kDuplicates) {
          // A duplicate unique-index key is legitimately rejected; the
          // rejected row is rolled back, so nothing is modeled.
          break;
        }
        ASSIGN_OR_CRASH(  // NOLINT(performance-unnecessary-copy-initialization)
            RowPosition, pos, rp);
        rows[pos] = new_row;
        break;
      }
      case 1: {  // Delete a row from the model.
        if (!rows.empty()) {
          auto iter = rows.begin();
          std::advance(iter, stream.Pick(rows.size()));
          if (verbose) {
            LOG(TRACE) << "Delete: " << iter->first << " : " << iter->second;
          }
          Status s = table.Delete(ctx.txn_, iter->first);
          assert(s == Status::kSuccess);
          rows.erase(iter);
        }
        break;
      }
      default: {  // Verify the whole model against the table.
        for (const auto& [rp, expected_row] : rows) {
          ASSIGN_OR_CRASH(  // NOLINT(performance-unnecessary-copy-initialization)
              Row, read_row, table.Read(ctx.txn_, rp, /*resolve_head=*/false));
          assert(expected_row == read_row);
        }
        break;
      }
    }
    assert(ctx.txn_.PreCommit() == Status::kSuccess);
    // Crash-recovery sampling at 1-in-32 (reduced from an earlier 1-in-4 rate
    // that cut off most runs before reaching deep kMaxOps sequences).
    if (stream.Pick(32) == 0) {
      db->EmulateCrash();
      db.reset();
      auto recovered_or = Database::Create(db_name);
      if (!recovered_or.HasValue()) {
        // Reopen failed after EmulateCrash(); there is no database to keep
        // exercising (and db is null, so fall through would deref it).
        return;
      }
      auto recovered = recovered_or.MoveValue();
      {
        TransactionContext verify_ctx = recovered->BeginContext();
        ASSIGN_OR_CRASH_CONST(Table, verify_table,
                              recovered->GetTable(verify_ctx, "FuzzerTable"));
        for (const auto& [rp, expected_row] : rows) {
          ASSIGN_OR_CRASH(  // NOLINT(performance-unnecessary-copy-initialization)
              Row, read_row,
              verify_table.Read(verify_ctx.txn_, rp, /*resolve_head=*/false));
          assert(expected_row == read_row);
        }
        assert(verify_ctx.txn_.PreCommit() == Status::kSuccess);
      }
      // Continue the operation sequence against the recovered database so
      // post-crash Insert/Delete/Verify interleavings are actually exercised.
      db = std::move(recovered);
    }
  }
}

}  // namespace tinylamb
#endif  // TINYLAMB_TABLE_FUZZER_HPP
