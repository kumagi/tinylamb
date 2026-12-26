/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "database/database_files.hpp"

#include <algorithm>
#include <mutex>
#include <system_error>
#include <unordered_set>

#include "common/log_message.hpp"
#include "database/database.hpp"

namespace tinylamb {
namespace {

std::mutex created_databases_mutex;
std::unordered_set<std::string> created_databases;

bool AllDigits(std::string_view s) {
  return !s.empty() &&
         std::ranges::all_of(s, [](char c) { return c >= '0' && c <= '9'; });
}

std::filesystem::path ParentOrDot(const std::filesystem::path& p) {
  return p.parent_path().empty() ? std::filesystem::path(".") : p.parent_path();
}

bool RemoveFileLogged(const std::filesystem::path& path, std::string_view tag) {
  std::error_code ec;
  std::filesystem::remove(path, ec);
  if (ec) {
    LOG(WARN) << tag << ": failed to remove " << path << ": " << ec.message();
    return false;
  }
  return true;
}

template <typename Pred>
bool RemoveMatchingFilesInDir(const std::filesystem::path& dir,
                              int max_attempts, std::string_view tag,
                              Pred&& matches) {
  for (int attempt = 0; attempt < max_attempts; ++attempt) {
    bool attempt_ok = true;
    std::error_code ec;
    std::filesystem::directory_iterator it(dir, ec);
    if (ec) {
      if (ec == std::errc::no_such_file_or_directory) {
        return true;
      }
      LOG(WARN) << tag << ": directory open over " << dir << " failed (attempt "
                << (attempt + 1) << "/" << max_attempts
                << "): " << ec.message();
      continue;
    }
    for (const std::filesystem::directory_iterator end; it != end;) {
      const std::filesystem::path entry_path = it->path();
      if (matches(entry_path.filename().string())) {
        attempt_ok &= RemoveFileLogged(entry_path, tag);
      }
      it.increment(ec);
      if (ec) {
        LOG(WARN) << tag << ": directory iteration over " << dir
                  << " failed (attempt " << (attempt + 1) << "/" << max_attempts
                  << "): " << ec.message();
        attempt_ok = false;
        break;
      }
    }
    if (attempt_ok) {
      return true;
    }
  }
  return false;
}

bool IsCompanionFilenameForStem(std::string_view fname, std::string_view stem) {
  if (!fname.starts_with(stem)) {
    return false;
  }
  const std::string_view rest = fname.substr(stem.size());
  return rest == ".tlcs" || rest == ".cefb" || rest.starts_with(".cefb.tmp") ||
         rest.starts_with(".blocks.") || rest.starts_with(".lsm.") ||
         rest.starts_with(".blob.") || rest.starts_with(".vsplit.") ||
         rest.starts_with(".hnsw.") || rest.starts_with(".tlcs.");
}

}  // namespace

namespace database_files {

void RegisterCreated(std::string_view dbname) {
  const std::scoped_lock lock(created_databases_mutex);
  created_databases.emplace(dbname);
}

void UnregisterCreated(std::string_view dbname) {
  const std::scoped_lock lock(created_databases_mutex);
  created_databases.erase(std::string(dbname));
}

bool RemoveWalSegmentFiles(const std::filesystem::path& wal_base) {
  const std::string prefix = wal_base.filename().string() + ".";
  return RemoveMatchingFilesInDir(
      ParentOrDot(wal_base), 3, "RemoveWalSegmentFiles",
      [&](std::string_view fname) {
        return fname.starts_with(prefix) &&
               AllDigits(fname.substr(prefix.size()));
      });
}

bool RemoveCompanionStorageFiles(const std::string& db_file_path) {
  bool all_ok =
      RemoveFileLogged(db_file_path + ".blocks", "RemoveCompanionStorageFiles");
  all_ok &=
      RemoveFileLogged(db_file_path + ".lsm", "RemoveCompanionStorageFiles");
  const std::filesystem::path p(db_file_path);
  const std::string stem = p.filename().string();
  const bool scan_ok =
      RemoveMatchingFilesInDir(ParentOrDot(p), 3, "RemoveCompanionStorageFiles",
                               [&](std::string_view fname) {
                                 return IsCompanionFilenameForStem(fname, stem);
                               });
  return all_ok && scan_ok;
}

bool RemoveCeFeedbackTempFiles(const std::string& cefb_path) {
  if (cefb_path.empty()) {
    return true;
  }
  const std::filesystem::path p(cefb_path);
  const std::string tmp_prefix = p.filename().string() + ".tmp";
  return RemoveMatchingFilesInDir(
      ParentOrDot(p), 3, "RemoveCeFeedbackTempFiles",
      [&](std::string_view fname) { return fname.starts_with(tmp_prefix); });
}
}  // namespace database_files

void Database::RemoveCreatedDatabaseFiles() { RemoveCreatedDatabaseFiles({}); }

void Database::RemoveCreatedDatabaseFiles(
    const std::unordered_set<std::string>& preserve_bases) {
  std::unordered_set<std::string> names;
  {
    const std::scoped_lock lock(created_databases_mutex);
    for (auto it = created_databases.begin(); it != created_databases.end();) {
      if (preserve_bases.contains(*it)) {
        ++it;
      } else {
        names.insert(*it);
        it = created_databases.erase(it);
      }
    }
  }
  std::vector<std::string> failed_names;
  for (const std::string& name : names) {
    bool all_ok = true;
    for (std::string_view suffix :
         {".db", ".db.tmp", ".tmp", ".db.ckpt", ".db.ckpt.tmp", ".db.cefb",
          ".db.cefb.tmp", ".cefb", ".cefb.tmp", ".db.blocks", ".db.lsm",
          ".blocks", ".lsm", ".log", ".log.meta", ".log.meta.tmp",
          ".last_checkpoint", ".last_checkpoint.tmp"}) {
      all_ok &= RemoveFileLogged(name + std::string(suffix),
                                 "RemoveCreatedDatabaseFiles");
    }
    const std::filesystem::path base_p(name);
    const std::string stem = base_p.filename().string();
    const std::string db_stem = stem + ".db";
    const std::string wal_prefix = stem + ".log.";
    all_ok &= RemoveMatchingFilesInDir(
        ParentOrDot(base_p), 1, "RemoveCreatedDatabaseFiles",
        [&](std::string_view fname) {
          const bool is_wal = fname.starts_with(wal_prefix) &&
                              AllDigits(fname.substr(wal_prefix.size()));
          return is_wal || IsCompanionFilenameForStem(fname, db_stem) ||
                 IsCompanionFilenameForStem(fname, stem);
        });
    if (!all_ok) {
      failed_names.push_back(name);
    }
  }
  if (!failed_names.empty()) {
    const std::scoped_lock lock(created_databases_mutex);
    created_databases.insert(failed_names.begin(), failed_names.end());
  }
}

}  // namespace tinylamb
