/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "database/database_files.hpp"

#include <algorithm>
#include <cstdio>
#include <mutex>
#include <system_error>
#include <tuple>
#include <unordered_set>

#include "common/log_message.hpp"
#include "database/database.hpp"

namespace tinylamb {
namespace {

// Base names of every database this process opened through Create().
// Guards RemoveCreatedDatabaseFiles(); see the header comment.
std::mutex created_databases_mutex;
std::unordered_set<std::string> created_databases;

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

// Removes the WAL segment series `<wal_base>.<index>` for one database.
// Recycling may have already removed segments at the start of the series.
// Retries transient directory iteration or file removal errors up to
// `kMaxAttempts` times and returns true iff no error remained.
bool RemoveWalSegmentFiles(const std::filesystem::path& wal_base) {
  const std::filesystem::path directory = wal_base.has_parent_path()
                                              ? wal_base.parent_path()
                                              : std::filesystem::path(".");
  const std::string prefix = wal_base.filename().string() + ".";
  constexpr int kMaxAttempts = 3;
  for (int attempt = 0; attempt < kMaxAttempts; ++attempt) {
    bool attempt_ok = true;
    std::error_code ec;
    std::filesystem::directory_iterator it(directory, ec);
    if (ec) {
      if (ec == std::errc::no_such_file_or_directory) {
        return true;
      }
      LOG(WARN) << "RemoveWalSegmentFiles: directory open over " << directory
                << " failed (attempt " << (attempt + 1) << "/" << kMaxAttempts
                << "): " << ec.message();
      continue;
    }
    const std::filesystem::directory_iterator end;
    while (it != end) {
      const std::filesystem::path entry_path = it->path();
      const std::string filename = entry_path.filename().string();
      if (filename.starts_with(prefix)) {
        const std::string suffix = filename.substr(prefix.size());
        if (!suffix.empty() && std::ranges::all_of(suffix, [](char c) {
              return c >= '0' && c <= '9';
            })) {
          std::error_code remove_ec;
          std::filesystem::remove(entry_path, remove_ec);
          if (remove_ec) {
            LOG(WARN) << "RemoveWalSegmentFiles: failed to remove "
                      << entry_path << ": " << remove_ec.message();
            attempt_ok = false;
          }
        }
      }
      it.increment(ec);
      if (ec) {
        LOG(WARN) << "RemoveWalSegmentFiles: directory iteration over "
                  << directory << " failed (attempt " << (attempt + 1) << "/"
                  << kMaxAttempts << "): " << ec.message();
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

bool RemoveCompanionStorageFiles(const std::string& db_file_path) {
  auto remove_if_present = [](const std::string& path) -> bool {
    std::error_code remove_ec;
    std::filesystem::remove(path, remove_ec);
    if (remove_ec) {
      LOG(WARN) << "RemoveCompanionStorageFiles: failed to remove " << path
                << ": " << remove_ec.message();
      return false;
    }
    return true;
  };
  bool all_ok = true;
  all_ok &= remove_if_present(db_file_path + ".blocks");
  all_ok &= remove_if_present(db_file_path + ".lsm");
  const std::filesystem::path p(db_file_path);
  const std::filesystem::path parent =
      p.parent_path().empty() ? std::filesystem::path(".") : p.parent_path();
  const std::string base_blocks = p.filename().string() + ".blocks.";
  const std::string base_lsm = p.filename().string() + ".lsm.";
  const std::string base_blob = p.filename().string() + ".blob.";
  const std::string base_vsplit = p.filename().string() + ".vsplit.";
  const std::string base_hnsw = p.filename().string() + ".hnsw.";
  const std::string exact_tlcs = p.filename().string() + ".tlcs";
  const std::string base_tlcs = exact_tlcs + ".";
  constexpr int kMaxAttempts = 3;
  bool scan_ok = false;
  for (int attempt = 0; attempt < kMaxAttempts; ++attempt) {
    bool attempt_ok = true;
    std::error_code ec;
    std::filesystem::directory_iterator it(parent, ec);
    if (ec) {
      if (ec == std::errc::no_such_file_or_directory) {
        scan_ok = true;
        break;
      }
      LOG(WARN) << "RemoveCompanionStorageFiles: directory open over " << parent
                << " failed (attempt " << (attempt + 1) << "/" << kMaxAttempts
                << "): " << ec.message();
      continue;
    }
    const std::filesystem::directory_iterator end;
    while (it != end) {
      const std::filesystem::path entry_path = it->path();
      const std::string fname = entry_path.filename().string();
      if (fname.starts_with(base_blocks) || fname.starts_with(base_lsm) ||
          fname.starts_with(base_blob) || fname.starts_with(base_vsplit) ||
          fname.starts_with(base_hnsw) || fname == exact_tlcs ||
          fname.starts_with(base_tlcs)) {
        std::error_code remove_ec;
        std::filesystem::remove(entry_path, remove_ec);
        if (remove_ec) {
          LOG(WARN) << "RemoveCompanionStorageFiles: failed to remove "
                    << entry_path << ": " << remove_ec.message();
          attempt_ok = false;
        }
      }
      it.increment(ec);
      if (ec) {
        LOG(WARN) << "RemoveCompanionStorageFiles: directory iteration over "
                  << parent << " failed (attempt " << (attempt + 1) << "/"
                  << kMaxAttempts << "): " << ec.message();
        attempt_ok = false;
        break;
      }
    }
    if (attempt_ok) {
      scan_ok = true;
      break;
    }
  }
  return all_ok && scan_ok;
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
  auto remove_path = [](const std::string& path) -> bool {
    std::error_code remove_ec;
    std::filesystem::remove(path, remove_ec);
    if (remove_ec) {
      LOG(WARN) << "RemoveCreatedDatabaseFiles: failed to remove " << path
                << ": " << remove_ec.message();
      return false;
    }
    return true;
  };
  std::vector<std::string> failed_names;
  for (const std::string& name : names) {
    bool all_ok = true;
    // Same file set as DeleteAll(): the page file, companion block/tlcs
    // files, the WAL segment series, the checkpoint marker and its stranded
    // temp sibling. Missing entries are the norm and simply ignored.
    all_ok &= remove_path(name + ".db");
    // The snapshot temp is <db>.db.tmp (page_manager.cpp); the bare .tmp and
    // old .db.ckpt names are kept only to clean up files from retired versions.
    all_ok &= remove_path(name + ".db.tmp");
    all_ok &= remove_path(name + ".tmp");
    all_ok &= remove_path(name + ".db.ckpt");
    all_ok &= remove_path(name + ".db.ckpt.tmp");
    all_ok &= remove_path(name + ".db.blocks");
    all_ok &= remove_path(name + ".db.lsm");
    all_ok &= remove_path(name + ".blocks");
    all_ok &= remove_path(name + ".lsm");
    all_ok &= remove_path(name + ".log");
    all_ok &= remove_path(name + ".log.meta");
    all_ok &= remove_path(name + ".log.meta.tmp");
    all_ok &= remove_path(name + ".last_checkpoint");
    all_ok &= remove_path(name + ".last_checkpoint.tmp");

    // Single parent-directory scan per DB for companion (.blocks./.lsm./.tlcs.)
    // and WAL segment (.log.<digits>) files.
    const std::filesystem::path base_p(name);
    const std::filesystem::path parent = base_p.parent_path().empty()
                                             ? std::filesystem::path(".")
                                             : base_p.parent_path();
    const std::string stem = base_p.filename().string();
    const std::string db_blocks = stem + ".db.blocks.";
    const std::string db_lsm = stem + ".db.lsm.";
    const std::string db_blob = stem + ".db.blob.";
    const std::string db_vsplit = stem + ".db.vsplit.";
    const std::string db_hnsw = stem + ".db.hnsw.";
    const std::string db_tlcs_exact = stem + ".db.tlcs";
    const std::string db_tlcs = db_tlcs_exact + ".";
    const std::string raw_blocks = stem + ".blocks.";
    const std::string raw_lsm = stem + ".lsm.";
    const std::string raw_blob = stem + ".blob.";
    const std::string raw_vsplit = stem + ".vsplit.";
    const std::string raw_hnsw = stem + ".hnsw.";
    const std::string raw_tlcs_exact = stem + ".tlcs";
    const std::string raw_tlcs = raw_tlcs_exact + ".";
    const std::string wal_prefix = stem + ".log.";
    std::error_code ec;
    std::filesystem::directory_iterator dir_it(parent, ec);
    const std::filesystem::directory_iterator dir_end;
    while (!ec && dir_it != dir_end) {
      const std::filesystem::path entry_path = dir_it->path();
      const std::string fname = entry_path.filename().string();
      const bool is_wal_seg =
          fname.starts_with(wal_prefix) && fname.size() > wal_prefix.size() &&
          std::ranges::all_of(fname.substr(wal_prefix.size()),
                              [](char c) { return c >= '0' && c <= '9'; });
      if (is_wal_seg || fname.starts_with(db_blocks) ||
          fname.starts_with(db_lsm) || fname.starts_with(db_blob) ||
          fname.starts_with(db_vsplit) || fname.starts_with(db_hnsw) ||
          fname == db_tlcs_exact || fname.starts_with(db_tlcs) ||
          fname.starts_with(raw_blocks) || fname.starts_with(raw_lsm) ||
          fname.starts_with(raw_blob) || fname.starts_with(raw_vsplit) ||
          fname.starts_with(raw_hnsw) || fname == raw_tlcs_exact ||
          fname.starts_with(raw_tlcs)) {
        std::error_code remove_ec;
        std::filesystem::remove(entry_path, remove_ec);
        if (remove_ec) {
          LOG(WARN) << "RemoveCreatedDatabaseFiles: failed to remove "
                    << entry_path << ": " << remove_ec.message();
          all_ok = false;
        }
      }
      dir_it.increment(ec);
    }
    if (ec && ec != std::errc::no_such_file_or_directory) {
      LOG(WARN) << "RemoveCreatedDatabaseFiles: directory iteration over "
                << parent << " failed: " << ec.message();
      all_ok = false;
    }
    if (!all_ok) {
      failed_names.push_back(name);
    }
  }
  if (!failed_names.empty()) {
    const std::scoped_lock lock(created_databases_mutex);
    for (const std::string& name : failed_names) {
      created_databases.insert(name);
    }
  }
}

}  // namespace tinylamb
