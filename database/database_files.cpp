/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "database/database_files.hpp"

#include <algorithm>
#include <cstdio>
#include <mutex>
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

// Removes the WAL segment series `<wal_base>.<index>` for one database.
// Recycling may have already removed segments at the start of the series.
void RemoveWalSegmentFiles(const std::filesystem::path& wal_base) {
  const std::filesystem::path directory = wal_base.has_parent_path()
                                              ? wal_base.parent_path()
                                              : std::filesystem::path(".");
  const std::string prefix = wal_base.filename().string() + ".";
  std::error_code ec;
  std::filesystem::directory_iterator it(directory, ec);
  if (ec) {
    return;
  }
  for (const std::filesystem::directory_entry& entry : it) {
    const std::string filename = entry.path().filename().string();
    if (!filename.starts_with(prefix)) {
      continue;
    }
    const std::string suffix = filename.substr(prefix.size());
    if (!suffix.empty() && std::ranges::all_of(suffix, [](char c) {
          return c >= '0' && c <= '9';
        })) {
      std::error_code remove_ec;
      std::filesystem::remove(entry.path(), remove_ec);
      if (remove_ec) {
        LOG(WARN) << "RemoveWalSegmentFiles: failed to remove " << entry.path()
                  << ": " << remove_ec.message();
      }
    }
  }
}

void RemoveCompanionStorageFiles(const std::string& db_file_path) {
  auto remove_if_present = [](const std::string& path) {
    std::error_code remove_ec;
    std::filesystem::remove(path, remove_ec);
    if (remove_ec) {
      LOG(WARN) << "RemoveCompanionStorageFiles: failed to remove " << path
                << ": " << remove_ec.message();
    }
  };
  remove_if_present(db_file_path + ".blocks");
  remove_if_present(db_file_path + ".lsm");
  const std::filesystem::path p(db_file_path);
  const std::filesystem::path parent =
      p.parent_path().empty() ? std::filesystem::path(".") : p.parent_path();
  const std::string base_blocks = p.filename().string() + ".blocks.";
  const std::string base_lsm = p.filename().string() + ".lsm.";
  const std::string exact_tlcs = p.filename().string() + ".tlcs";
  const std::string base_tlcs = exact_tlcs + ".";
  std::error_code ec;
  for (const auto& entry : std::filesystem::directory_iterator(parent, ec)) {
    if (ec) {
      break;
    }
    const std::string fname = entry.path().filename().string();
    if (fname.starts_with(base_blocks) || fname.starts_with(base_lsm) ||
        fname == exact_tlcs || fname.starts_with(base_tlcs)) {
      std::error_code remove_ec;
      std::filesystem::remove(entry.path(), remove_ec);
      if (remove_ec) {
        LOG(WARN) << "RemoveCompanionStorageFiles: failed to remove "
                  << entry.path() << ": " << remove_ec.message();
      }
    }
  }
  // A constructor or increment failure leaves ec set with the loop already
  // at end; without this check a partial enumeration looks like a complete
  // one and companion files silently survive cleanup.
  if (ec) {
    LOG(WARN) << "RemoveCompanionStorageFiles: directory iteration over "
              << parent << " failed: " << ec.message();
  }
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
    // The snapshot temp is <db>.tmp (page_manager.cpp); the old .db.ckpt
    // names are kept only to clean up files from retired versions.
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
    const std::string db_tlcs_exact = stem + ".db.tlcs";
    const std::string db_tlcs = db_tlcs_exact + ".";
    const std::string raw_blocks = stem + ".blocks.";
    const std::string raw_lsm = stem + ".lsm.";
    const std::string raw_tlcs_exact = stem + ".tlcs";
    const std::string raw_tlcs = raw_tlcs_exact + ".";
    const std::string wal_prefix = stem + ".log.";
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(parent, ec)) {
      if (ec) {
        break;
      }
      const std::string fname = entry.path().filename().string();
      const bool is_wal_seg =
          fname.starts_with(wal_prefix) && fname.size() > wal_prefix.size() &&
          std::ranges::all_of(fname.substr(wal_prefix.size()),
                              [](char c) { return c >= '0' && c <= '9'; });
      if (is_wal_seg || fname.starts_with(db_blocks) ||
          fname.starts_with(db_lsm) || fname == db_tlcs_exact ||
          fname.starts_with(db_tlcs) || fname.starts_with(raw_blocks) ||
          fname.starts_with(raw_lsm) || fname == raw_tlcs_exact ||
          fname.starts_with(raw_tlcs)) {
        std::error_code remove_ec;
        std::filesystem::remove(entry.path(), remove_ec);
        if (remove_ec) {
          LOG(WARN) << "RemoveCreatedDatabaseFiles: failed to remove "
                    << entry.path() << ": " << remove_ec.message();
          all_ok = false;
        }
      }
    }
    if (ec) {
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
