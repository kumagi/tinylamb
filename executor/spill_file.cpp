/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/spill_file.hpp"

#include <fcntl.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <functional>
#include <ios>
#include <limits>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#ifdef _WIN32
#include <io.h>
#include <sys/stat.h>
#else
#include <unistd.h>
#endif

#include "common/constants.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "page/row_position.hpp"
#include "type/row.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb {
namespace {
std::string RandomSuffix() {
  const int pid = ::tinylamb::platform::GetPid();
  static thread_local int rng_pid = 0;
  static thread_local std::mt19937_64 rng;
  if (rng_pid != pid) {
    std::random_device rd;
    const auto tid_hash = static_cast<unsigned int>(
        std::hash<std::thread::id>{}(std::this_thread::get_id()));
    std::seed_seq seed{rd(), rd(), static_cast<unsigned int>(pid), tid_hash};
    rng.seed(seed);
    rng_pid = pid;
  }
  std::uniform_int_distribution<uint64_t> dist;
  std::ostringstream oss;
  oss << pid << "-" << std::hex << dist(rng);
  return oss.str();
}
}  // namespace

std::filesystem::path SpillFile::TempDirectory() {
  std::filesystem::path dir = ProcessMemoryBudget::ResolveTempDirectory();
  std::error_code ec;
  std::filesystem::create_directories(dir, ec);
  if (ec) {
    // An empty directory signals that temporary storage is unavailable.
    return {};
  }
  return dir;
}

SpillFile::SpillFile() {
  const std::filesystem::path dir = TempDirectory();
  if (!dir.empty()) {
    path_ = dir / ("tinylamb-spill-" + RandomSuffix() + ".bin");
  }
}

SpillFile::SpillFile(SpillFile&& other) noexcept
    : path_(std::move(other.path_)),
      stream_(std::move(other.stream_)),
      count_(other.count_),
      file_bytes_(other.file_bytes_),
      finish_error_(std::move(other.finish_error_)),
      writing_(other.writing_),
      finished_(other.finished_),
      has_positions_(other.has_positions_),
      file_created_(other.file_created_) {
  // Clear the moved-from state so this object exclusively owns the file:
  // otherwise destroying `other` would delete the file still in use here.
  other.count_ = 0;
  other.file_bytes_ = 0;
  other.finish_error_ = Status::kSuccess;
  other.path_.clear();
  other.writing_ = false;
  other.finished_ = false;
  other.has_positions_ = false;
  other.file_created_ = false;
}

SpillFile& SpillFile::operator=(SpillFile&& other) noexcept {
  if (this != &other) {
    if (stream_.is_open()) {
      stream_.close();
    }
    // Same non-throwing cleanup as ~SpillFile: the error_code overload of
    // remove() treats "not found" as a normal result, so the throwing
    // exists() probe is unnecessary — and it could not throw inside this
    // noexcept function anyway without calling std::terminate.
    if (file_created_ && !path_.empty()) {
      std::error_code ec;
      std::filesystem::remove(path_, ec);
    }
    path_ = std::move(other.path_);
    stream_ = std::move(other.stream_);
    count_ = other.count_;
    file_bytes_ = other.file_bytes_;
    finish_error_ = other.finish_error_;
    writing_ = other.writing_;
    finished_ = other.finished_;
    has_positions_ = other.has_positions_;
    file_created_ = other.file_created_;
    other.count_ = 0;
    other.file_bytes_ = 0;
    other.finish_error_ = Status::kSuccess;
    other.path_.clear();
    other.writing_ = false;
    other.finished_ = false;
    other.has_positions_ = false;
    other.file_created_ = false;
  }
  return *this;
}

SpillFile::~SpillFile() {
  if (stream_.is_open()) {
    stream_.close();
  }
  if (file_created_ && !path_.empty()) {
    std::error_code ec;
    std::filesystem::remove(path_, ec);
  }
}

namespace {
// Issue 357/5033: a failed direct write()/open() on the spill stream leaves
// the true cause in errno, which used to be dropped -- every disk-full
// (ENOSPC) event surfaced as the bare "spill write failed: <path>" the TPC-DS
// benchmark logged.  Map quota/space errors to kNoSpace with an actionable
// hint and embed errno in the remaining IOError text (same classification as
// common/spill/spill_store.cpp's ErrnoToSpillStatus).
Status SpillWriteStatus(const char* context,
                        const std::filesystem::path& path) {
  const int err = errno;
  std::string msg(context);
  msg += ": ";
  msg += path.string();
#ifdef EDQUOT
  const bool no_space = (err == ENOSPC || err == EDQUOT);
#else
  const bool no_space = (err == ENOSPC);
#endif
  if (no_space) {
    msg +=
        " (no space left on the spill filesystem; free space or point "
        "TINYLAMB_TEMP at a filesystem with headroom)";
    return StatusError(StatusCode::kNoSpace, std::move(msg));
  }
  if (err != 0) {
    msg += " (errno=" + std::to_string(err) + ": " +
           ::tinylamb::platform::StrError(err) + ")";
  }
  return StatusError(StatusCode::kIOError, std::move(msg));
}

// SpillFile uses row_block_codec (32-bit length prefixes), so resolved values
// up to kMaxOutOfLineValueBytes (64 MiB) — both top-level and nested inside
// ARRAY/STRUCT — can be spilled without hitting the legacy 16-bit bin_size_t
// page-serialization gate (#38861).
Status CheckSpillValueSerializable(const Value& val, size_t depth) {
  if ((val.type == ValueType::kArray || val.type == ValueType::kStruct) &&
      depth >= Value::kMaxArrayNestingDepth) {
    return StatusError(StatusCode::kTooBigData,
                       "array nesting depth exceeds spill limit");
  }
  switch (val.type) {
    case ValueType::kNull:
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kDouble:
    case ValueType::kNumeric:
      return Status::kSuccess;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      if (val.value.varchar_value.size() > kMaxOutOfLineValueBytes) {
        return StatusError(StatusCode::kTooBigData,
                           "value exceeds maximum spill byte length");
      }
      return Status::kSuccess;
    case ValueType::kArray:
      if (val.ArrayElementSqlType().size() > kMaxOutOfLineValueBytes) {
        return StatusError(StatusCode::kTooBigData,
                           "array element type exceeds maximum spill length");
      }
      for (const Value& elem : val.ArrayElements()) {
        RETURN_IF_FAIL(CheckSpillValueSerializable(elem, depth + 1));
      }
      return Status::kSuccess;
    case ValueType::kStruct:
      for (const auto& [field_name, field_val] : val.StructFields()) {
        if (field_name.size() > kMaxOutOfLineValueBytes) {
          return StatusError(StatusCode::kTooBigData,
                             "struct field name exceeds maximum spill length");
        }
        RETURN_IF_FAIL(CheckSpillValueSerializable(field_val, depth + 1));
      }
      return Status::kSuccess;
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "unknown value type in spill row");
}

Status CheckSpillRowSerializable(const Row& row) {
  for (const Value& val : row.values_) {
    RETURN_IF_FAIL(CheckSpillValueSerializable(val, 0));
  }
  return Status::kSuccess;
}

Status EncodeFramedSpillRow(const Row& row, std::string* encoded_out) {
  encoded_out->clear();
  RETURN_IF_FAIL(EncodeSpillRow(row, encoded_out));
  if (encoded_out->size() > std::numeric_limits<uint32_t>::max()) {
    return StatusError(StatusCode::kTooBigData,
                       "encoded spill row exceeds 4 GiB frame limit");
  }
  return Status::kSuccess;
}

Status ReadFramedSpillRow(std::istream& stream,
                          const std::filesystem::path& path,
                          uint64_t file_bytes, uint64_t remaining_hint,
                          std::string* decode_buf, Row* out) {
  auto truncated_error = [&]() -> Status {
    if (remaining_hint > 0) {
      return StatusError(StatusCode::kCorrupt,
                         "truncated spill file: " + path.string() + " (" +
                             std::to_string(remaining_hint) +
                             " row(s) still expected by the count header)");
    }
    return StatusError(StatusCode::kCorrupt,
                       "truncated spill file: " + path.string());
  };

  std::array<char, sizeof(uint32_t)> len_bytes{};
  stream.read(len_bytes.data(), static_cast<std::streamsize>(len_bytes.size()));
  if (stream.gcount() != static_cast<std::streamsize>(len_bytes.size())) {
    return truncated_error();
  }
  uint32_t frame_len = 0;
  std::memcpy(&frame_len, len_bytes.data(), sizeof(frame_len));
  if (file_bytes > 0 && static_cast<uint64_t>(frame_len) > file_bytes) {
    return truncated_error();
  }
  try {
    decode_buf->resize(frame_len);
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "spill row decode buffer allocation failed");
  }
  if (frame_len > 0) {
    stream.read(decode_buf->data(), static_cast<std::streamsize>(frame_len));
    if (stream.gcount() != static_cast<std::streamsize>(frame_len)) {
      return truncated_error();
    }
  }
  std::string_view view(decode_buf->data(), frame_len);
  StatusOr<Row> decoded = DecodeSpillRow(&view);
  if (!decoded.HasValue()) {
    return decoded.GetStatus();
  }
  if (!view.empty()) {
    return StatusError(StatusCode::kCorrupt,
                       "trailing bytes in spill row frame: " + path.string());
  }
  *out = decoded.MoveValue();
  return Status::kSuccess;
}
}  // namespace

Status SpillFile::OpenForWrite() {
  if (finish_error_ != Status::kSuccess) {
    return finish_error_;
  }
  if (writing_) {
    return Status::kSuccess;
  }
  if (path_.empty()) {
    return StatusError(StatusCode::kIOError,
                       "temporary spill directory is unavailable");
  }
  // Exclusively create the spill file with O_CREAT | O_EXCL so a pre-planted
  // symlink or filename collision in a shared temp directory can never be
  // followed or truncated. On EEXIST, retry with a fresh PID+random suffix.
  constexpr int kMaxCreateAttempts = 16;
  const std::filesystem::path dir = path_.parent_path();
  std::filesystem::path candidate = path_;
  int created_fd = -1;
  for (int attempt = 0; attempt < kMaxCreateAttempts; ++attempt) {
#ifdef _WIN32
    created_fd =
        ::_wopen(candidate.c_str(), _O_CREAT | _O_EXCL | _O_WRONLY | _O_BINARY,
                 _S_IREAD | _S_IWRITE);
#else
    created_fd = ::open(candidate.c_str(),
                        O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, 0600);
#endif
    if (created_fd >= 0) {
      break;
    }
    if (errno != EEXIST) {
      return SpillWriteStatus("failed to create spill file", candidate);
    }
    candidate = dir / ("tinylamb-spill-" + RandomSuffix() + ".bin");
  }
  if (created_fd < 0) {
    return SpillWriteStatus("failed to create spill file", candidate);
  }
#ifdef _WIN32
  ::_close(created_fd);
#else
  ::close(created_fd);
#endif
  path_ = std::move(candidate);
  file_created_ = true;
  stream_.open(path_, std::ios::binary | std::ios::in | std::ios::out);
  if (!stream_) {
    const Status err = SpillWriteStatus("failed to create spill file", path_);
    stream_.clear();
    return err;
  }
  // Placeholder for count; rewritten in FinishWriting.
  // Copy into a char buffer rather than reinterpret_casting the integer:
  // byte-wise memcpy avoids aliasing/alignment assumptions about the stream.
  const uint64_t zero = 0;
  std::array<char, sizeof(zero)> zero_bytes{};
  std::memcpy(zero_bytes.data(), &zero, sizeof(zero));
  stream_.write(zero_bytes.data(),
                static_cast<std::streamsize>(zero_bytes.size()));
  if (!stream_) {
    const Status err = SpillWriteStatus("spill write failed", path_);
    stream_.close();
    stream_.clear();
    return err;
  }
  writing_ = true;
  return Status::kSuccess;
}

Status SpillFile::Append(const Row& row) {
  if (finished_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Append after FinishWriting");
  }
  if (count_ > 0 && has_positions_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SpillFile position mode mismatch");
  }
  // Validate and encode before changing the file so a rejected row can be
  // skipped and the rows already in the file remain readable.
  RETURN_IF_FAIL(CheckSpillRowSerializable(row));
  std::string encoded;
  RETURN_IF_FAIL(EncodeFramedSpillRow(row, &encoded));
  RETURN_IF_FAIL(OpenForWrite());
  if (ProcessMemoryBudget::Global().ConsumeInjectedSpillIoFailure()) {
    finished_ = true;
    finish_error_ = StatusError(StatusCode::kIOError,
                                "injected spill I/O failure during write");
    return finish_error_;
  }
  const auto frame_len = static_cast<uint32_t>(encoded.size());
  std::array<char, sizeof(frame_len)> len_bytes{};
  std::memcpy(len_bytes.data(), &frame_len, sizeof(frame_len));
  stream_.write(len_bytes.data(),
                static_cast<std::streamsize>(len_bytes.size()));
  if (!encoded.empty()) {
    stream_.write(encoded.data(), static_cast<std::streamsize>(encoded.size()));
  }
  if (!stream_) {
    finished_ = true;
    finish_error_ = SpillWriteStatus("spill write failed", path_);
    return finish_error_;
  }
  // Commit the layout only after the row actually reached the file. A failed
  // OpenForWrite/encode must leave has_positions_ alone, otherwise a later
  // append of the other kind could proceed with count_ == 0 while the stream
  // already carries the first kind's format (header/body mismatch).
  has_positions_ = false;
  ++count_;
  return Status::kSuccess;
}

Status SpillFile::Append(const Row& row, const RowPosition& position) {
  if (finished_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Append after FinishWriting");
  }
  if (count_ > 0 && !has_positions_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SpillFile position mode mismatch");
  }
  RETURN_IF_FAIL(CheckSpillRowSerializable(row));
  std::string encoded;
  RETURN_IF_FAIL(EncodeFramedSpillRow(row, &encoded));
  RETURN_IF_FAIL(OpenForWrite());
  if (ProcessMemoryBudget::Global().ConsumeInjectedSpillIoFailure()) {
    finished_ = true;
    finish_error_ = StatusError(StatusCode::kIOError,
                                "injected spill I/O failure during write");
    return finish_error_;
  }
  const auto frame_len = static_cast<uint32_t>(encoded.size());
  std::array<char, sizeof(frame_len)> len_bytes{};
  std::memcpy(len_bytes.data(), &frame_len, sizeof(frame_len));
  stream_.write(len_bytes.data(),
                static_cast<std::streamsize>(len_bytes.size()));
  if (!encoded.empty()) {
    stream_.write(encoded.data(), static_cast<std::streamsize>(encoded.size()));
  }
  Encoder enc(stream_);
  enc << position;
  Status encode_status = enc.GetStatus();
  if (encode_status != Status::kSuccess) {
    finished_ = true;
    finish_error_ = encode_status;
    return encode_status;
  }
  if (!stream_) {
    finished_ = true;
    finish_error_ = SpillWriteStatus("spill write failed", path_);
    return finish_error_;
  }
  // Same as the row-only Append: publish the layout only on a successful
  // write so an earlier failed attempt cannot pin a format that was never
  // written.
  has_positions_ = true;
  ++count_;
  return Status::kSuccess;
}

Status SpillFile::FinishWriting() {
  if (finish_error_ != Status::kSuccess) {
    return finish_error_;
  }
  if (finished_) {
    return Status::kSuccess;
  }
  if (!writing_) {
    // No Append succeeded yet. Still write the count header (zero) so the
    // "FinishWriting always produces a header" contract holds: setting
    // finished_ on an unopened file left a headerless file that external
    // 0-row validation could not parse.
    RETURN_IF_FAIL(OpenForWrite());
  }
  stream_.flush();
  if (!stream_) {
    // ostream failures set badbit/failbit; errno is not necessarily meaningful
    // here and may hold an unrelated stale value.
    return StatusError(StatusCode::kIOError,
                       "failed to flush spill file: " + path_.string());
  }
  stream_.seekp(0);
  if (!stream_) {
    return StatusError(StatusCode::kIOError,
                       "failed to seek spill file: " + path_.string());
  }
  std::array<char, sizeof(count_)> count_bytes{};
  std::memcpy(count_bytes.data(), &count_, sizeof(count_));
  stream_.write(count_bytes.data(),
                static_cast<std::streamsize>(count_bytes.size()));
  stream_.flush();
  if (!stream_) {
    return StatusError(StatusCode::kIOError,
                       "failed to finalize spill file: " + path_.string());
  }
  stream_.close();
  if (!stream_) {
    finish_error_ = StatusError(
        StatusCode::kIOError, "failed to close spill file: " + path_.string());
    writing_ = false;
    return finish_error_;
  }
  writing_ = false;
  finished_ = true;
  // Record the real on-disk size for every finished file, including an empty
  // one (its 8-byte count header), so FileBytes() never disagrees with the
  // file that OpenRowReader will actually read.
  if (!path_.empty()) {
    std::error_code ec;
    const uint64_t sz = std::filesystem::file_size(path_, ec);
    if (ec) {
      // The file itself is complete and closed; only the size probe failed.
      // Returning an error here would be self-defeating: finished_ is already
      // set, so a caller's retry would short-circuit to kSuccess and keep a
      // stale size.  Clear file_bytes_ so OpenRowReader takes its existing
      // real-on-disk-size fallback instead.
      file_bytes_ = 0;
    } else {
      file_bytes_ = sz;
    }
  }
  return Status::kSuccess;
}

StatusOr<SpillFile::RowReader> SpillFile::OpenRowReader() {
  if (!finished_) {
    RETURN_IF_FAIL(FinishWriting());
  }
  if (has_positions_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "OpenRowReader on positioned spill");
  }
  if (count_ == 0) {
    return RowReader{};
  }
  RowReader reader;
  reader.path_ = path_;
  // Size the stream buffer to the actual file (capped at kReadBufferBytes).
  // A fixed 4096-byte minimum wasted ~4 KiB for every concurrently read small
  // spill. A stale/zero file_bytes_ falls back to the real on-disk size so a
  // reader never shrinks its buffer below the file it is about to read.
  uint64_t bytes_source = file_bytes_;
  if (bytes_source == 0) {
    std::error_code ec;
    bytes_source = std::filesystem::file_size(path_, ec);
    if (ec) {
      bytes_source = 1;  // pubsetbuf still requires a non-empty buffer
    }
  }
  const size_t bytes = static_cast<size_t>(
      std::clamp<uint64_t>(bytes_source, 1, RowReader::kReadBufferBytes));
  reader.io_buffer_.assign(bytes, '\0');
  reader.stream_ = std::make_unique<std::ifstream>();
  reader.stream_->rdbuf()->pubsetbuf(reader.io_buffer_.data(),
                                     static_cast<std::streamsize>(bytes));
  reader.stream_->open(path_, std::ios::binary | std::ios::in);
  if (!*reader.stream_) {
    return StatusError(StatusCode::kIOError,
                       "failed to open spill file: " + path_.string());
  }
  uint64_t stored = 0;
  std::array<char, sizeof(stored)> stored_bytes{};
  reader.stream_->read(stored_bytes.data(),
                       static_cast<std::streamsize>(stored_bytes.size()));
  if (reader.stream_->gcount() !=
      static_cast<std::streamsize>(stored_bytes.size())) {
    return StatusError(StatusCode::kCorrupt,
                       "truncated spill file header: " + path_.string());
  }
  std::memcpy(&stored, stored_bytes.data(), sizeof(stored));
  if (stored != count_) {
    return StatusError(StatusCode::kCorrupt,
                       "spill file header mismatch: " + path_.string());
  }
  reader.file_bytes_ = bytes_source;
  reader.remaining_ = stored;
  return reader;
}

StatusOr<SpillFile::RowReader> SpillFile::OpenPositionedReader() const {
  if (!finished_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "OpenPositionedReader before FinishWriting");
  }
  if (!has_positions_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "OpenPositionedReader on row-only spill");
  }
  if (count_ == 0) {
    return RowReader{};
  }
  RowReader reader;
  reader.path_ = path_;
  uint64_t bytes_source = file_bytes_;
  if (bytes_source == 0) {
    std::error_code ec;
    bytes_source = std::filesystem::file_size(path_, ec);
    if (ec) {
      bytes_source = 1;
    }
  }
  const size_t bytes = static_cast<size_t>(
      std::clamp<uint64_t>(bytes_source, 1, RowReader::kReadBufferBytes));
  reader.io_buffer_.assign(bytes, '\0');
  reader.stream_ = std::make_unique<std::ifstream>();
  reader.stream_->rdbuf()->pubsetbuf(reader.io_buffer_.data(),
                                     static_cast<std::streamsize>(bytes));
  reader.stream_->open(path_, std::ios::binary | std::ios::in);
  if (!*reader.stream_) {
    return StatusError(StatusCode::kIOError,
                       "failed to open spill file: " + path_.string());
  }
  uint64_t stored = 0;
  std::array<char, sizeof(stored)> stored_bytes{};
  reader.stream_->read(stored_bytes.data(),
                       static_cast<std::streamsize>(stored_bytes.size()));
  if (reader.stream_->gcount() !=
      static_cast<std::streamsize>(stored_bytes.size())) {
    return StatusError(StatusCode::kCorrupt,
                       "truncated spill file header: " + path_.string());
  }
  std::memcpy(&stored, stored_bytes.data(), sizeof(stored));
  if (stored != count_) {
    return StatusError(StatusCode::kCorrupt,
                       "spill file header mismatch: " + path_.string());
  }
  reader.file_bytes_ = bytes_source;
  reader.remaining_ = stored;
  return reader;
}

Status SpillFile::RowReader::NextPositioned(Row* out, RowPosition* position,
                                            bool* has_row) {
  if (out == nullptr || position == nullptr || has_row == nullptr) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "spill positioned reader requires row, position, and presence outputs");
  }
  if (!stream_ || remaining_ == 0) {
    *has_row = false;
    stream_.reset();
    decltype(io_buffer_){}.swap(io_buffer_);
    decltype(decode_buffer_){}.swap(decode_buffer_);
    return Status::kSuccess;
  }
  if (ProcessMemoryBudget::Global().ConsumeInjectedSpillIoFailure()) {
    return StatusError(StatusCode::kIOError,
                       "injected spill I/O failure during read");
  }
  Row decoded;
  RETURN_IF_FAIL(ReadFramedSpillRow(*stream_, path_, file_bytes_, remaining_,
                                    &decode_buffer_, &decoded));
  RowPosition decoded_pos;
  Decoder dec(*stream_);
  dec >> decoded_pos;
  if (!*stream_) {
    return StatusError(StatusCode::kCorrupt,
                       "truncated spill file: " + path_.string() + " (" +
                           std::to_string(remaining_) +
                           " row(s) still expected by the count header)");
  }
  *out = std::move(decoded);
  *position = decoded_pos;
  --remaining_;
  if (remaining_ == 0) {
    stream_.reset();
    decltype(io_buffer_){}.swap(io_buffer_);
    decltype(decode_buffer_){}.swap(decode_buffer_);
  }
  *has_row = true;
  return Status::kSuccess;
}

Status SpillFile::RowReader::Next(Row* out, bool* has_row) {
  if (out == nullptr || has_row == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spill row reader requires row and presence outputs");
  }
  if (!stream_ || remaining_ == 0) {
    *has_row = false;
    stream_.reset();
    decltype(io_buffer_){}.swap(io_buffer_);
    decltype(decode_buffer_){}.swap(decode_buffer_);
    return Status::kSuccess;
  }
  if (ProcessMemoryBudget::Global().ConsumeInjectedSpillIoFailure()) {
    return StatusError(StatusCode::kIOError,
                       "injected spill I/O failure during read");
  }
  // Decode into a temporary first: decoding straight into *out would leave a
  // partially decoded (wrong) row behind on failure, which a caller reusing
  // that Row could then observe. Keep the count diagnostic so a truncated body
  // is distinguishable from a header/body count mismatch.
  Row decoded;
  RETURN_IF_FAIL(ReadFramedSpillRow(*stream_, path_, file_bytes_, remaining_,
                                    &decode_buffer_, &decoded));
  *out = std::move(decoded);
  --remaining_;
  if (remaining_ == 0) {
    stream_.reset();
    decltype(io_buffer_){}.swap(io_buffer_);
    decltype(decode_buffer_){}.swap(decode_buffer_);
  }
  *has_row = true;
  return Status::kSuccess;
}

Status SpillFile::ReadNextRow(Row* out, std::string* decode_buf) {
  return ReadFramedSpillRow(stream_, path_, file_bytes_, 0, decode_buf, out);
}

Status SpillFile::ReadNextPositionedRow(Row* out, RowPosition* position,
                                        std::string* decode_buf) {
  RETURN_IF_FAIL(
      ReadFramedSpillRow(stream_, path_, file_bytes_, 0, decode_buf, out));
  Decoder dec(stream_);
  dec >> *position;
  if (!stream_) {
    return StatusError(StatusCode::kCorrupt,
                       "truncated spill file: " + path_.string());
  }
  return Status::kSuccess;
}

Status SpillFile::EnsureReader() {
  if (!finished_) {
    RETURN_IF_FAIL(FinishWriting());
  }
  if (stream_.is_open()) {
    stream_.close();
  }
  stream_.open(path_, std::ios::binary | std::ios::in);
  if (!stream_) {
    return SpillWriteStatus("failed to open spill file", path_);
  }
  return Status::kSuccess;
}

StatusOr<uint64_t> SpillFile::ReadStoredCount() {
  if (ProcessMemoryBudget::Global().ConsumeInjectedSpillIoFailure()) {
    return StatusError(StatusCode::kIOError,
                       "injected spill I/O failure during read");
  }
  uint64_t stored = 0;
  std::array<char, sizeof(stored)> stored_bytes{};
  stream_.read(stored_bytes.data(),
               static_cast<std::streamsize>(stored_bytes.size()));
  if (stream_.gcount() != static_cast<std::streamsize>(stored_bytes.size())) {
    return StatusError(StatusCode::kCorrupt,
                       "truncated spill file header: " + path_.string());
  }
  std::memcpy(&stored, stored_bytes.data(), sizeof(stored));
  // The header was rewritten by this process; a mismatch means the file is
  // corrupt. It also bounds the loop below by a value we trust.
  if (stored != count_) {
    return StatusError(StatusCode::kCorrupt,
                       "spill file header mismatch: " + path_.string());
  }
  return stored;
}

StatusOr<std::vector<Row>> SpillFile::ReadAllRows() {
  // An empty spill has no layout yet (nothing fixed has_positions_), so it
  // reads as empty under either reader, like ForEachRow/ForEachPositioned.
  if (count_ == 0) {
    return std::vector<Row>{};
  }
  if (has_positions_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "ReadAllRows on positioned spill");
  }
  RETURN_IF_FAIL(EnsureReader());
  ASSIGN_OR_RETURN(uint64_t, stored, ReadStoredCount());
  std::vector<Row> rows;
  rows.reserve(static_cast<size_t>(stored));
  std::string decode_buf;
  for (uint64_t i = 0; i < stored; ++i) {
    Row row;
    RETURN_IF_FAIL(ReadNextRow(&row, &decode_buf));
    rows.push_back(std::move(row));
  }
  return rows;
}

StatusOr<std::vector<std::pair<Row, RowPosition>>>
SpillFile::ReadAllPositioned() {
  if (count_ == 0) {
    return std::vector<std::pair<Row, RowPosition>>{};
  }
  if (!has_positions_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "ReadAllPositioned on row-only spill");
  }
  RETURN_IF_FAIL(EnsureReader());
  ASSIGN_OR_RETURN(uint64_t, stored, ReadStoredCount());
  std::vector<std::pair<Row, RowPosition>> rows;
  rows.reserve(static_cast<size_t>(stored));
  std::string decode_buf;
  for (uint64_t i = 0; i < stored; ++i) {
    Row row;
    RowPosition position;
    RETURN_IF_FAIL(ReadNextPositionedRow(&row, &position, &decode_buf));
    rows.emplace_back(std::move(row), position);
  }
  return rows;
}

}  // namespace tinylamb
