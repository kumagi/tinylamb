/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_SPILL_FILE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_SPILL_FILE_HPP

#include <concepts>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/decoder.hpp"
#include "common/status_or.hpp"
#include "page/row_position.hpp"
#include "type/row.hpp"

namespace tinylamb {

// Temporary on-disk row store for operator spill. Files live under
// ProcessMemoryBudget::ResolveTempDirectory() (or TINYLAMB_TEMP) and are
// deleted on destruction.
class SpillFile {
 public:
  // Incremental streaming row cursor that owns an independent buffered reader
  // and releases its file handle + buffer once exhausted or destroyed.
  class RowReader {
   public:
    RowReader() = default;
    RowReader(const RowReader&) = delete;
    RowReader& operator=(const RowReader&) = delete;
    RowReader(RowReader&& other) noexcept
        : path_(std::move(other.path_)),
          io_buffer_(std::move(other.io_buffer_)),
          decode_buffer_(std::move(other.decode_buffer_)),
          stream_(std::move(other.stream_)),
          file_bytes_(std::exchange(other.file_bytes_, 0)),
          remaining_(std::exchange(other.remaining_, 0)) {}
    RowReader& operator=(RowReader&& other) noexcept {
      if (this != &other) {
        // The old stream borrows io_buffer_. Destroy it before replacing
        // the storage it refers to.
        stream_.reset();
        path_ = std::move(other.path_);
        io_buffer_ = std::move(other.io_buffer_);
        decode_buffer_ = std::move(other.decode_buffer_);
        stream_ = std::move(other.stream_);
        file_bytes_ = std::exchange(other.file_bytes_, 0);
        remaining_ = std::exchange(other.remaining_, 0);
      }
      return *this;
    }
    ~RowReader() = default;

    [[nodiscard]] bool IsOpen() const noexcept { return stream_ != nullptr; }
    [[nodiscard]] uint64_t Remaining() const noexcept { return remaining_; }
    [[nodiscard]] Status Next(Row* out, bool* has_row);
    [[nodiscard]] Status NextPositioned(Row* out, RowPosition* position,
                                        bool* has_row);

   private:
    friend class SpillFile;
    void Release() noexcept;
    Status NextImpl(Row* out, RowPosition* position, bool* has_row);
    static constexpr size_t kReadBufferBytes = size_t{64} << 10;
    std::filesystem::path path_;
    std::vector<char> io_buffer_;
    std::string decode_buffer_;
    std::unique_ptr<std::ifstream> stream_;
    uint64_t file_bytes_{0};
    uint64_t remaining_{0};
  };

  SpillFile();
  SpillFile(const SpillFile&) = delete;
  SpillFile& operator=(const SpillFile&) = delete;
  SpillFile(SpillFile&& other) noexcept;
  SpillFile& operator=(SpillFile&& other) noexcept;
  ~SpillFile();

  Status Append(const Row& row);
  Status Append(const Row& row, const RowPosition& position);
  Status FinishWriting();

  [[nodiscard]] uint64_t Count() const { return count_; }
  [[nodiscard]] bool Empty() const { return count_ == 0; }
  [[nodiscard]] uint64_t FileBytes() const noexcept { return file_bytes_; }
  [[nodiscard]] const std::filesystem::path& Path() const { return path_; }

  [[nodiscard]] StatusOr<RowReader> OpenRowReader();
  [[nodiscard]] StatusOr<RowReader> OpenPositionedReader() const;

  // Stream rows without buffering the full file. A callback returning Status,
  // a Status-convertible value or StatusOr can stop iteration on failure.
  template <typename Fn>
  Status ForEachRow(Fn&& fn) {
    return ForEachImpl<false>(std::forward<Fn>(fn));
  }

  template <typename Fn>
  Status ForEachPositioned(Fn&& fn) {
    return ForEachImpl<true>(std::forward<Fn>(fn));
  }

  static std::filesystem::path TempDirectory();

 private:
  template <bool Positioned, typename Fn>
  Status ForEachImpl(Fn&& fn) {
    if (count_ == 0) {
      return Status::kSuccess;
    }
    if (has_positions_ != Positioned) {
      return StatusError(StatusCode::kInvalidArgument,
                         Positioned ? "ForEachPositioned on row-only spill"
                                    : "ForEachRow on positioned spill");
    }
    RETURN_IF_FAIL(EnsureReader());
    ASSIGN_OR_RETURN(uint64_t, stored, ReadStoredCount());
    std::string decode_buf;
    for (uint64_t i = 0; i < stored; ++i) {
      Row row;
      RowPosition position;
      Status st = Positioned
                      ? ReadNextPositionedRow(&row, &position, &decode_buf)
                      : ReadNextRow(&row, &decode_buf);
      if (st != Status::kSuccess) {
        stream_.close();
        return st;
      }
      if constexpr (Positioned) {
        RETURN_IF_FAIL(VisitRow(fn, row, position));
      } else {
        RETURN_IF_FAIL(VisitRow(fn, row));
      }
    }
    return Status::kSuccess;
  }

  template <typename Fn, typename... Args>
  Status VisitRow(Fn& fn, Args&... args) {
    using Result = std::invoke_result_t<Fn&, Args&...>;
    Status status = Status::kSuccess;
    if constexpr (std::is_convertible_v<Result, Status>) {
      status = fn(args...);
    } else if constexpr (requires {
                           {
                             fn(args...).GetStatus()
                           } -> std::convertible_to<Status>;
                         }) {
      status = fn(args...).GetStatus();
    } else {
      fn(args...);
    }
    if (status != Status::kSuccess) {
      stream_.close();
    }
    return status;
  }

  void Cleanup() noexcept;
  void MoveFrom(SpillFile&& other) noexcept;
  Status AppendImpl(const Row& row, const RowPosition* position);
  [[nodiscard]] StatusOr<RowReader> OpenReaderImpl(bool want_positions) const;
  Status OpenForWrite();
  Status EnsureReader();
  // Reads and validates the row-count header at the start of the file.
  [[nodiscard]] StatusOr<uint64_t> ReadStoredCount();
  [[nodiscard]] Status ReadNextRow(Row* out, std::string* decode_buf);
  [[nodiscard]] Status ReadNextPositionedRow(Row* out, RowPosition* position,
                                             std::string* decode_buf);

  std::filesystem::path path_;
  std::fstream stream_;
  uint64_t count_{0};
  uint64_t file_bytes_{0};
  Status finish_error_{Status::kSuccess};
  bool writing_{false};
  bool finished_{false};
  bool has_positions_{false};
  bool file_created_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_SPILL_FILE_HPP
