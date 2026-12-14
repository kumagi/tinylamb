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

//
// Created by kumagi on 22/05/04.
//

#include "page_storage.hpp"

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <cstddef>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <ostream>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/log_message.hpp"
#include "common/platform/process.hpp"
#include "recovery/log_record.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"

namespace tinylamb {
namespace {
// WAL segment size override for tests that exercise segment rollover or
// recycling without writing tens of megabytes. 0 / unset keeps the default.
size_t LogSegmentSizeFromEnv() {
  const char* env = ::tinylamb::platform::GetEnv("TINYLAMB_LOG_SEGMENT_BYTES");
  if (env == nullptr || env[0] == '\0') {
    return Logger::kDefaultLogSegmentSize;
  }
  // strtoull wraps a leading '-' to ULLONG_MAX; reject signs explicitly.
  if (env[0] == '-' || env[0] == '+' ||
      std::isspace(static_cast<unsigned char>(env[0])) != 0) {
    return Logger::kDefaultLogSegmentSize;
  }
  char* end = nullptr;
  errno = 0;
  const unsigned long long bytes = std::strtoull(env, &end, 10);
  if (end == env || *end != '\0' || errno == ERANGE ||
      (sizeof(size_t) < sizeof(bytes) &&
       bytes > static_cast<unsigned long long>(
                   std::numeric_limits<size_t>::max()))) {
    return Logger::kDefaultLogSegmentSize;
  }
  if (bytes < kPageSize || bytes > Logger::kMaxSegmentSize) {
    return Logger::kDefaultLogSegmentSize;
  }
  return static_cast<size_t>(bytes);
}
}  // namespace

StatusOr<std::unique_ptr<PageStorage>> PageStorage::Create(
    std::string_view dbname, size_t wal_sync_ms, bool preallocate_new_wal) {
  const std::string dbname_str(dbname);
  const size_t requested_segment_size = LogSegmentSizeFromEnv();
  // Pages live in RAM under PageManager; a non-zero capacity only installs a
  // test buffer-pool byte limit (SetBufferPoolLimitBytesForTest). This path
  // passes 0, so no test override is applied.
  ASSIGN_OR_RETURN(std::unique_ptr<PageManager>, pm,
                   PageManager::Create(dbname_str + ".db",
                                       /*capacity=*/0, false));
  ASSIGN_OR_RETURN(
      std::unique_ptr<Logger>, logger,
      Logger::Create(dbname_str + ".log", static_cast<size_t>(8 * 1024 * 1024),
                     wal_sync_ms, requested_segment_size, preallocate_new_wal,
                     RecoveryManager::TornTailTruncationAllowed()));
  const size_t segment_size = logger->SegmentSize();
  auto rm = std::make_unique<RecoveryManager>(dbname_str + ".log",
                                              pm->GetPool(), segment_size);
  auto tm =
      std::make_unique<TransactionManager>(pm.get(), logger.get(), rm.get());
  size_t checkpoint_interval = 10;
  const char* ckpt_env =
      ::tinylamb::platform::GetEnv("TINYLAMB_CHECKPOINT_SECONDS");
  if (ckpt_env != nullptr && ckpt_env[0] != '\0') {
    // strtoull wraps a leading '-' to ULLONG_MAX and accepts '+' and
    // leading whitespace; reject signs/space explicitly like
    // LogSegmentSizeFromEnv does.
    const bool bad_sign =
        ckpt_env[0] == '-' || ckpt_env[0] == '+' ||
        std::isspace(static_cast<unsigned char>(ckpt_env[0])) != 0;
    char* end = nullptr;
    errno = 0;
    const unsigned long long seconds =
        bad_sign ? 0 : std::strtoull(ckpt_env, &end, 10);
    // 0 is a valid value: CheckpointManager treats interval_seconds_ == 0 as
    // "periodic checkpointing disabled", so let it through unchanged.
    if (bad_sign || errno != 0 || end == ckpt_env || *end != '\0') {
      LOG(WARN) << "invalid TINYLAMB_CHECKPOINT_SECONDS='" << ckpt_env
                << "'; using default 10s";
    } else {
      // CheckpointManager waits with std::chrono::seconds; durations are
      // nanoseconds internally, so cap at a value whose *1e9 stays inside
      // int64 (~9.2e9 s). The size_t-width clamp still applies on 32-bit.
      constexpr unsigned long long kMaxCheckpointSeconds = 9'000'000'000ULL;
      checkpoint_interval = static_cast<size_t>(std::min<unsigned long long>(
          {seconds,

           kMaxCheckpointSeconds, 1ULL << (sizeof(size_t) * 8 - 5)}));
    }
  }
  std::unique_ptr<CheckpointManager> cm;
  try {
    cm = std::make_unique<CheckpointManager>(
        dbname_str, tm.get(), pm->GetPool(), checkpoint_interval);
  } catch (const std::exception& ex) {
    return StatusError(
        StatusCode::kIOError,
        std::string("CheckpointManager init failed: ") + ex.what());
  } catch (...) {
    return StatusError(StatusCode::kIOError, "CheckpointManager init failed");
  }
  auto storage = std::unique_ptr<PageStorage>(
      new PageStorage(dbname, std::move(logger), std::move(pm), std::move(rm),
                      std::move(tm), std::move(cm)));
  // Recycling may only cut at record boundaries: a record straddling a
  // segment boundary keeps its head in the older segment until it is gone
  // from the WAL entirely.
  storage->logger_->SetRecycleBoundaryValidator(
      [rm_raw = storage->rm_.get()](lsn_t lsn) {
        LogRecord probe;
        return rm_raw->ReadLog(lsn, &probe);
      });
  storage->rm_->SetLogger(storage->logger_.get());
  storage->pm_->SetDurableWaiter([tm = storage->tm_.get()](lsn_t lsn) {
    return tm->WaitForWalDurable(lsn);
  });
  std::error_code db_size_error;
  const auto db_size =
      std::filesystem::file_size(dbname_str + ".db", db_size_error);
  if (db_size_error) {
    return StatusError(StatusCode::kIOError, "failed to stat database file: " +
                                                 db_size_error.message());
  }
  if (db_size != 0) {
    // `LogEnd()` folds a real I/O failure into 0, which would misdiagnose an
    // unreadable WAL as corruption; consult the status-preserving variant
    // and only claim corruption for a genuinely empty log (P642).
    ASSIGN_OR_RETURN(lsn_t, wal_end, storage->rm_->LogEndStatus());
    if (wal_end == 0) {
      return StatusError(StatusCode::kCorrupt,
                         "database file is nonempty but WAL is empty");
    }
  }
  struct TlcsRecoveryEntry {
    std::shared_ptr<TlcsFile> file;
    Schema schema;
  };
  bool tlcs_scanned = false;
  std::vector<TlcsRecoveryEntry> tlcs_entries;
  std::vector<TlcsRecoveryEntry> tlcs_backup_entries;
  storage->pm_->SetColumnarStubHydrator(
      [db_path = dbname_str + ".db", &tlcs_scanned, &tlcs_entries,
       &tlcs_backup_entries](
          page_id_t pid,
          slot_t expected_rows) -> StatusOr<std::vector<std::string>> {
        if (!tlcs_scanned) {
          tlcs_scanned = true;
          const std::filesystem::path p(db_path);
          const std::filesystem::path dir = p.parent_path().empty()
                                                ? std::filesystem::path(".")
                                                : p.parent_path();
          const std::string prefix = p.filename().string() + ".tlcs.";
          std::error_code ec;
          std::filesystem::directory_iterator it(dir, ec);
          if (ec) {
            return StatusError(
                StatusCode::kIOError,
                "cannot enumerate TLCS recovery directory: " + ec.message());
          }
          const std::filesystem::directory_iterator end;
          while (it != end) {
            const std::filesystem::directory_entry& entry = *it;
            const std::string fname = entry.path().filename().string();
            if (!fname.starts_with(prefix)) {
              it.increment(ec);
              if (ec) {
                return StatusError(
                    StatusCode::kIOError,
                    "cannot iterate TLCS recovery directory: " + ec.message());
              }
              continue;
            }
            const std::string suffix = fname.substr(prefix.size());
            const auto all_digits = [](std::string_view s) {
              return !s.empty() && std::ranges::all_of(s, [](char c) {
                return c >= '0' && c <= '9';
              });
            };
            const auto valid_backup_tag = [&](std::string_view s) {
              if (s.empty()) {
                return false;
              }
              size_t pos = 0;
              while (pos < s.size()) {
                const size_t dot = s.find('.', pos);
                const std::string_view part = (dot == std::string_view::npos)
                                                  ? s.substr(pos)
                                                  : s.substr(pos, dot - pos);
                if (!all_digits(part)) {
                  return false;
                }
                if (dot == std::string_view::npos) {
                  return true;
                }
                pos = dot + 1;
              }
              return false;  // trailing '.'
            };
            bool is_primary = all_digits(suffix);
            bool is_backup = false;
            if (!is_primary) {
              const size_t bak_pos = suffix.find(".bak.");
              if (bak_pos != std::string::npos) {
                is_backup =
                    all_digits(std::string_view(suffix).substr(0, bak_pos)) &&
                    valid_backup_tag(
                        std::string_view(suffix).substr(bak_pos + 5));
              }
            }
            if (!is_primary && !is_backup) {
              it.increment(ec);
              if (ec) {
                return StatusError(
                    StatusCode::kIOError,
                    "cannot iterate TLCS recovery directory: " + ec.message());
              }
              continue;
            }
            Schema file_schema;
            StatusOr<std::shared_ptr<TlcsFile>> opened =
                TlcsFile::OpenWithStoredSchema(entry.path().string(),
                                               &file_schema);
            if (opened.HasValue()) {
              auto& target = is_primary ? tlcs_entries : tlcs_backup_entries;
              target.push_back(TlcsRecoveryEntry{
                  .file = opened.MoveValue(),
                  .schema = std::move(file_schema),
              });
            } else {
              LOG(LogLevel::kWarn)
                  << "recovery: cannot open TLCS file " << entry.path().string()
                  << ": " << opened.GetStatus();
            }
            it.increment(ec);
            if (ec) {
              return StatusError(
                  StatusCode::kIOError,
                  "cannot iterate TLCS recovery directory: " + ec.message());
            }
          }
        }
        const auto try_hydrate_from =
            [&](const std::vector<TlcsRecoveryEntry>& pool)
            -> std::optional<StatusOr<std::vector<std::string>>> {
          for (const TlcsRecoveryEntry& item : pool) {
            const uint32_t bidx = item.file->FindBlockIndex(pid);
            if (bidx == LSTableStore::kInvalidBlockIndex) {
              continue;
            }
            StatusOr<uint32_t> rc = item.file->BlockRowCount(bidx);
            if (!rc.HasValue() || rc.Value() != expected_rows) {
              continue;
            }
            std::vector<std::string> rows;
            Status st =
                item.file->DecodeBlockEncodedRowsByPid(pid, item.schema, &rows);
            if (!st.ok()) {
              return st;
            }
            return rows;
          }
          return std::nullopt;
        };
        if (auto res = try_hydrate_from(tlcs_entries); res.has_value()) {
          return std::move(*res);
        }
        if (auto res = try_hydrate_from(tlcs_backup_entries); res.has_value()) {
          return std::move(*res);
        }
        return StatusError(
            StatusCode::kNotExists,
            "no backing tlcs file covers stub page " + std::to_string(pid) +
                " with expected row count " + std::to_string(expected_rows));
      });
  const Status recovered = storage->rm_->RecoverFrom(0, storage->tm_.get());
  storage->pm_->SetColumnarStubHydrator({});
  tlcs_entries.clear();
  tlcs_backup_entries.clear();
  if (recovered != Status::kSuccess) {
    storage->pm_->GetPool()->DropAllPages();
    return recovered;
  }
  RETURN_IF_FAIL(PageManager::InitializeMetaPage());
  // End-of-recovery checkpoint: anchor the replayed state durably before the
  // first user transaction. Without this, the whole recovery window replays
  // again on every restart until the first periodic checkpoint lands -- a
  // crash 5 seconds after a long recovery re-pays the full pass, and the WAL
  // the recovery needed cannot be recycled until a checkpoint publishes a new
  // WAL. Failure is not fatal: the periodic checkpoint (when
  // enabled) retries, and the recovered pages stay protected by the retained
  // WAL either way. Presence of TINYLAMB_DISABLE_EOR_CHECKPOINT (any value)
  // opts out (A/B tests).
  // T4256: LogEnd() folded a transient I/O failure into 0, which silently
  // skipped the end-of-recovery checkpoint below with no trace. Query the
  // status-preserving variant: skipping stays non-fatal (the periodic
  // checkpoint retries; the retained WAL still protects replayed pages),
  // but the skip is now visible.
  const StatusOr<lsn_t> wal_end_or = storage->rm_->LogEndStatus();
  const lsn_t wal_end = wal_end_or.HasValue() ? wal_end_or.Value() : lsn_t{0};
  if (!wal_end_or.HasValue()) {
    LOG(LogLevel::kWarn) << "recovery: LogEnd failed ("
                         << ToString(wal_end_or.GetStatus())
                         << "); skipping end-of-recovery checkpoint";
  }
  // If recovery's WAL replay anchor already reaches the end of the log and no
  // torn tail was repaired, the persisted snapshot covers every committed
  // record: a full .db serialization here would be a pure no-op that only
  // rewrites the file and its fsync on every clean open.
  const bool snapshot_already_current =
      wal_end_or.HasValue() && storage->rm_->RecoveryAnchorLSN() >= wal_end &&
      !storage->rm_->RecoveryTornTailTruncated();
  storage->recovered_wal_end_lsn_ = wal_end;
  storage->snapshot_was_current_at_open_ = snapshot_already_current;
  if (wal_end > 0 && !snapshot_already_current &&
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_EOR_CHECKPOINT") ==
          nullptr) {
    const StatusOr<lsn_t> anchored = storage->cm_->WriteCheckpoint();
    if (!anchored.HasValue()) {
      LOG(WARN)
          << "Post-recovery checkpoint failed (WAL retained; no automatic "
             "retry when the periodic worker is disabled): "
          << anchored.GetStatus();
    }
  }
  if (checkpoint_interval != 0) {
    try {
      storage->cm_->Start();
    } catch (const std::exception& ex) {
      return StatusError(
          StatusCode::kIOError,
          std::string("CheckpointManager start failed: ") + ex.what());
    } catch (...) {
      return StatusError(StatusCode::kIOError,
                         "CheckpointManager start failed");
    }
  }
  return storage;
}

PageStorage::PageStorage(std::string_view dbname,
                         std::unique_ptr<Logger> logger,
                         std::unique_ptr<PageManager> pm,
                         std::unique_ptr<RecoveryManager> rm,
                         std::unique_ptr<TransactionManager> tm,
                         std::unique_ptr<CheckpointManager> cm)
    : dbname_(dbname),
      logger_(std::move(logger)),
      pm_(std::move(pm)),
      rm_(std::move(rm)),
      tm_(std::move(tm)),
      cm_(std::move(cm)) {}

void PageStorage::DiscardAllUpdates() {
  // Terminal crash-emulation hook: keep cm_ stopped after DropAllPages() so
  // the worker cannot checkpoint an empty buffer pool over `<db>.db` before
  // the caller destroys this PageStorage and reopens via Create().
  cm_->Stop();
  pm_->GetPool()->DropAllPages();
}

Transaction PageStorage::Begin() { return tm_->Begin(); }

Transaction PageStorage::BeginReadOnly() { return tm_->Begin(true); }

std::string PageStorage::DBName() const { return dbname_ + ".db"; }
std::string PageStorage::LogName() const { return dbname_ + ".log"; }
std::string PageStorage::MasterRecordName() const {
  return dbname_ + ".last_checkpoint";
}

std::ostream& operator<<(std::ostream& o, const PageStorage& ps) {
  o << "PageStorage(dbname=" << ps.dbname_ << ", logger=" << *ps.logger_
    << ", page_manager=" << *ps.pm_ << ", recovery_manager=" << *ps.rm_
    << ", transaction_manager=" << *ps.tm_ << ", checkpoint_manager=" << *ps.cm_
    << ")";
  return o;
}

}  // namespace tinylamb
