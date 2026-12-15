/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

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

std::optional<unsigned long long> ParseStrictUnsignedEnv(const char* name) {
  const char* env = ::tinylamb::platform::GetEnv(name);
  if (env == nullptr || env[0] == '\0' || env[0] == '-' || env[0] == '+' ||
      std::isspace(static_cast<unsigned char>(env[0])) != 0) {
    return std::nullopt;
  }
  char* end = nullptr;
  errno = 0;
  const unsigned long long val = std::strtoull(env, &end, 10);
  return (end != env && *end == '\0' && errno == 0) ? std::optional(val)
                                                    : std::nullopt;
}

size_t LogSegmentSizeFromEnv() {
  const auto bytes = ParseStrictUnsignedEnv("TINYLAMB_LOG_SEGMENT_BYTES");
  if (!bytes.has_value() || *bytes < kPageSize ||
      *bytes > Logger::kMaxSegmentSize ||
      (sizeof(size_t) < sizeof(unsigned long long) &&
       *bytes > static_cast<unsigned long long>(
                    std::numeric_limits<size_t>::max()))) {
    return Logger::kDefaultLogSegmentSize;
  }
  return static_cast<size_t>(*bytes);
}

size_t CheckpointSecondsFromEnv() {
  const char* env = ::tinylamb::platform::GetEnv("TINYLAMB_CHECKPOINT_SECONDS");
  if (env == nullptr || env[0] == '\0') {
    return 10;
  }
  const auto seconds = ParseStrictUnsignedEnv("TINYLAMB_CHECKPOINT_SECONDS");
  if (!seconds.has_value()) {
    LOG(WARN) << "invalid TINYLAMB_CHECKPOINT_SECONDS='" << env
              << "'; using default 10s";
    return 10;
  }
  constexpr unsigned long long kMaxCheckpointSeconds = 9'000'000'000ULL;
  return static_cast<size_t>(std::min<unsigned long long>(
      {*seconds, kMaxCheckpointSeconds, 1ULL << (sizeof(size_t) * 8 - 5)}));
}

bool AllDigits(std::string_view s) {
  return !s.empty() &&
         std::ranges::all_of(s, [](char c) { return c >= '0' && c <= '9'; });
}

bool ValidBackupTag(std::string_view s) {
  if (s.empty()) {
    return false;
  }
  size_t pos = 0;
  while (pos < s.size()) {
    const size_t dot = s.find('.', pos);
    const std::string_view part = (dot == std::string_view::npos)
                                      ? s.substr(pos)
                                      : s.substr(pos, dot - pos);
    if (!AllDigits(part)) {
      return false;
    }
    if (dot == std::string_view::npos) {
      return true;
    }
    pos = dot + 1;
  }
  return false;
}

struct TlcsRecoveryEntry {
  std::shared_ptr<TlcsFile> file;
  Schema schema;
};

Status CollectTlcsRecoveryEntries(const std::string& db_path,
                                  std::vector<TlcsRecoveryEntry>& primary,
                                  std::vector<TlcsRecoveryEntry>& backup) {
  const std::filesystem::path p(db_path);
  const std::filesystem::path dir =
      p.parent_path().empty() ? std::filesystem::path(".") : p.parent_path();
  const std::string prefix = p.filename().string() + ".tlcs.";
  std::error_code ec;
  std::filesystem::directory_iterator it(dir, ec);
  if (ec) {
    return StatusError(
        StatusCode::kIOError,
        "cannot enumerate TLCS recovery directory: " + ec.message());
  }
  for (const std::filesystem::directory_iterator end; it != end;) {
    const std::filesystem::directory_entry& entry = *it;
    const std::string fname = entry.path().filename().string();
    if (fname.starts_with(prefix)) {
      const std::string_view suffix =
          std::string_view(fname).substr(prefix.size());
      const bool is_primary = AllDigits(suffix);
      bool is_backup = false;
      if (!is_primary) {
        if (const size_t bak_pos = suffix.find(".bak.");
            bak_pos != std::string_view::npos) {
          is_backup = AllDigits(suffix.substr(0, bak_pos)) &&
                      ValidBackupTag(suffix.substr(bak_pos + 5));
        }
      }
      if (is_primary || is_backup) {
        Schema file_schema;
        if (auto opened = TlcsFile::OpenWithStoredSchema(entry.path().string(),
                                                         &file_schema);
            opened.HasValue()) {
          (is_primary ? primary : backup)
              .push_back(TlcsRecoveryEntry{.file = opened.MoveValue(),
                                           .schema = std::move(file_schema)});
        } else {
          LOG(LogLevel::kWarn)
              << "recovery: cannot open TLCS file " << entry.path().string()
              << ": " << opened.GetStatus();
        }
      }
    }
    it.increment(ec);
    if (ec) {
      return StatusError(
          StatusCode::kIOError,
          "cannot iterate TLCS recovery directory: " + ec.message());
    }
  }
  return Status::kSuccess;
}

template <typename Fn>
Status RunCheckpointCall(std::string_view action, Fn&& fn) {
  try {
    fn();
    return Status::kSuccess;
  } catch (const std::exception& ex) {
    return StatusError(StatusCode::kIOError, std::string("CheckpointManager ") +
                                                 std::string(action) +
                                                 " failed: " + ex.what());
  } catch (...) {
    return StatusError(
        StatusCode::kIOError,
        std::string("CheckpointManager ") + std::string(action) + " failed");
  }
}

}  // namespace

StatusOr<std::unique_ptr<PageStorage>> PageStorage::Create(
    std::string_view dbname, size_t wal_sync_ms, bool preallocate_new_wal) {
  const std::string dbname_str(dbname);
  ASSIGN_OR_RETURN(
      std::unique_ptr<PageManager>, pm,
      PageManager::Create(dbname_str + ".db", /*capacity=*/0, false));
  ASSIGN_OR_RETURN(
      std::unique_ptr<Logger>, logger,
      Logger::Create(dbname_str + ".log", size_t{8} << 20, wal_sync_ms,
                     LogSegmentSizeFromEnv(), preallocate_new_wal,
                     RecoveryManager::TornTailTruncationAllowed()));
  auto rm = std::make_unique<RecoveryManager>(
      dbname_str + ".log", pm->GetPool(), logger->SegmentSize());
  auto tm =
      std::make_unique<TransactionManager>(pm.get(), logger.get(), rm.get());
  const size_t checkpoint_interval = CheckpointSecondsFromEnv();
  std::unique_ptr<CheckpointManager> cm;
  RETURN_IF_FAIL(RunCheckpointCall("init", [&] {
    cm = std::make_unique<CheckpointManager>(
        dbname_str, tm.get(), pm->GetPool(), checkpoint_interval);
  }));
  auto storage = std::unique_ptr<PageStorage>(
      new PageStorage(dbname, std::move(logger), std::move(pm), std::move(rm),
                      std::move(tm), std::move(cm)));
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
    ASSIGN_OR_RETURN(lsn_t, wal_end, storage->rm_->LogEndStatus());
    if (wal_end == 0) {
      return StatusError(StatusCode::kCorrupt,
                         "database file is nonempty but WAL is empty");
    }
  }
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
          RETURN_IF_FAIL(CollectTlcsRecoveryEntries(db_path, tlcs_entries,
                                                    tlcs_backup_entries));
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
  const StatusOr<lsn_t> wal_end_or = storage->rm_->LogEndStatus();
  const lsn_t wal_end = wal_end_or.HasValue() ? wal_end_or.Value() : lsn_t{0};
  if (!wal_end_or.HasValue()) {
    LOG(LogLevel::kWarn) << "recovery: LogEnd failed ("
                         << ToString(wal_end_or.GetStatus())
                         << "); skipping end-of-recovery checkpoint";
  }
  const bool snapshot_already_current =
      wal_end_or.HasValue() && storage->rm_->RecoveryAnchorLSN() >= wal_end &&
      !storage->rm_->RecoveryTornTailTruncated();
  storage->recovered_wal_end_lsn_ = wal_end;
  storage->snapshot_was_current_at_open_ = snapshot_already_current;
  if (wal_end > 0 && !snapshot_already_current &&
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_EOR_CHECKPOINT") ==
          nullptr) {
    if (const StatusOr<lsn_t> anchored = storage->cm_->WriteCheckpoint();
        !anchored.HasValue()) {
      LOG(WARN) << "Post-recovery checkpoint failed: " << anchored.GetStatus();
    }
  }
  if (checkpoint_interval != 0) {
    RETURN_IF_FAIL(RunCheckpointCall("start", [&] { storage->cm_->Start(); }));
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
  return o << "PageStorage(dbname=" << ps.dbname_ << ", logger=" << *ps.logger_
           << ", page_manager=" << *ps.pm_ << ", recovery_manager=" << *ps.rm_
           << ", transaction_manager=" << *ps.tm_
           << ", checkpoint_manager=" << *ps.cm_ << ")";
}

}  // namespace tinylamb
