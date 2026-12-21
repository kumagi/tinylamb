/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/spill_file.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <ios>
#include <limits>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"
#include "type/row.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb {
namespace {
std::string RandomSuffix() {
  static thread_local std::mt19937_64 rng{std::random_device{}()};
  std::uniform_int_distribution<uint64_t> dist;
  std::ostringstream oss;
  oss << std::hex << dist(rng);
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

void SpillFile::Cleanup() noexcept {
  if (stream_.is_open()) {
    stream_.close();
  }
  if (!path_.empty()) {
    std::error_code ec;
    std::filesystem::remove(path_, ec);
  }
}

void SpillFile::MoveFrom(SpillFile&& other) noexcept {
  path_ = std::exchange(other.path_, {});
  stream_ = std::move(other.stream_);
  count_ = std::exchange(other.count_, 0);
  file_bytes_ = std::exchange(other.file_bytes_, 0);
  finish_error_ = std::exchange(other.finish_error_, Status::kSuccess);
  writing_ = std::exchange(other.writing_, false);
  finished_ = std::exchange(other.finished_, false);
  has_positions_ = std::exchange(other.has_positions_, false);
}

SpillFile::SpillFile(SpillFile&& other) noexcept { MoveFrom(std::move(other)); }

SpillFile& SpillFile::operator=(SpillFile&& other) noexcept {
  if (this != &other) {
    Cleanup();
    MoveFrom(std::move(other));
  }
  return *this;
}

SpillFile::~SpillFile() { Cleanup(); }

namespace {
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
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
    case ValueType::kTime:
    case ValueType::kInterval:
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

Status TruncatedError(const std::filesystem::path& path,
                      uint64_t remaining_hint) {
  std::string msg = "truncated spill file: " + path.string();
  if (remaining_hint > 0) {
    msg += " (" + std::to_string(remaining_hint) +
           " row(s) still expected by the count header)";
  }
  return StatusError(StatusCode::kCorrupt, std::move(msg));
}

template <typename T>
void WritePod(std::ostream& s, const T& val) {
  std::array<char, sizeof(T)> bytes{};
  std::memcpy(bytes.data(), &val, sizeof(T));
  s.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
}

template <typename T>
bool ReadPod(std::istream& s, T* out) {
  std::array<char, sizeof(T)> bytes{};
  s.read(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  if (s.gcount() != static_cast<std::streamsize>(bytes.size())) {
    return false;
  }
  std::memcpy(out, bytes.data(), sizeof(T));
  return true;
}

StatusOr<uint64_t> ReadAndVerifyHeader(std::istream& s,
                                       const std::filesystem::path& path,
                                       uint64_t expected_count) {
  uint64_t stored = 0;
  if (!ReadPod(s, &stored)) {
    return StatusError(StatusCode::kCorrupt,
                       "truncated spill file header: " + path.string());
  }
  if (stored != expected_count) {
    return StatusError(StatusCode::kCorrupt,
                       "spill file header mismatch: " + path.string());
  }
  return stored;
}

Status ReadFramedSpillRow(std::istream& stream,
                          const std::filesystem::path& path,
                          uint64_t file_bytes, uint64_t remaining_hint,
                          std::string* decode_buf, Row* out) {
  uint32_t frame_len = 0;
  if (!ReadPod(stream, &frame_len) ||
      (file_bytes > 0 && static_cast<uint64_t>(frame_len) > file_bytes)) {
    return TruncatedError(path, remaining_hint);
  }
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() -> Status {
        decode_buf->resize(frame_len);
        return Status::kSuccess;
      },
      "spill row decode buffer allocation failed",
      StatusCode::kMemoryLimitExceeded));
  if (frame_len > 0) {
    stream.read(decode_buf->data(), static_cast<std::streamsize>(frame_len));
    if (stream.gcount() != static_cast<std::streamsize>(frame_len)) {
      return TruncatedError(path, remaining_hint);
    }
  }
  std::string_view view(decode_buf->data(), frame_len);
  ASSIGN_OR_RETURN(Row, decoded, DecodeSpillRow(&view));
  if (!view.empty()) {
    return StatusError(StatusCode::kCorrupt,
                       "trailing bytes in spill row frame: " + path.string());
  }
  *out = std::move(decoded);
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
  stream_.open(path_, std::ios::binary | std::ios::out | std::ios::trunc);
  if (!stream_) {
    const Status err = SpillWriteStatus("failed to create spill file", path_);
    stream_.clear();
    return err;
  }
  WritePod(stream_, uint64_t{0});
  if (!stream_) {
    const Status err = SpillWriteStatus("spill write failed", path_);
    stream_.close();
    stream_.clear();
    return err;
  }
  writing_ = true;
  return Status::kSuccess;
}

Status SpillFile::AppendImpl(const Row& row, const RowPosition* position) {
  if (finished_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Append after FinishWriting");
  }
  const bool want_positions = (position != nullptr);
  if (count_ > 0 && has_positions_ != want_positions) {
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
  WritePod(stream_, static_cast<uint32_t>(encoded.size()));
  if (!encoded.empty()) {
    stream_.write(encoded.data(), static_cast<std::streamsize>(encoded.size()));
  }
  if (position != nullptr) {
    Encoder enc(stream_);
    enc << *position;
    if (const Status st = enc.GetStatus(); st != Status::kSuccess) {
      finished_ = true;
      finish_error_ = st;
      return st;
    }
  }
  if (!stream_) {
    finished_ = true;
    finish_error_ = SpillWriteStatus("spill write failed", path_);
    return finish_error_;
  }
  // Commit layout only after the write succeeds so count_ == 0 stays clean.
  has_positions_ = want_positions;
  ++count_;
  return Status::kSuccess;
}

Status SpillFile::Append(const Row& row) { return AppendImpl(row, nullptr); }

Status SpillFile::Append(const Row& row, const RowPosition& position) {
  return AppendImpl(row, &position);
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
  auto spill_io = [&](const char* verb) {
    return StatusError(
        StatusCode::kIOError,
        std::string("failed to ") + verb + " spill file: " + path_.string());
  };
  stream_.flush();
  if (!stream_) {
    return spill_io("flush");
  }
  stream_.seekp(0);
  if (!stream_) {
    return spill_io("seek");
  }
  WritePod(stream_, count_);
  stream_.flush();
  if (!stream_) {
    return spill_io("finalize");
  }
  stream_.close();
  if (!stream_) {
    finish_error_ = spill_io("close");
    writing_ = false;
    return finish_error_;
  }
  writing_ = false;
  finished_ = true;
  if (!path_.empty()) {
    std::error_code ec;
    const uint64_t sz = std::filesystem::file_size(path_, ec);
    file_bytes_ = ec ? 0 : sz;
  }
  return Status::kSuccess;
}

StatusOr<SpillFile::RowReader> SpillFile::OpenReaderImpl(
    bool want_positions) const {
  if (!finished_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "OpenPositionedReader before FinishWriting");
  }
  if (has_positions_ != want_positions) {
    return StatusError(StatusCode::kInvalidArgument,
                       want_positions ? "OpenPositionedReader on row-only spill"
                                      : "OpenRowReader on positioned spill");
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
      bytes_source = 1;  // pubsetbuf requires a non-empty buffer.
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
  ASSIGN_OR_RETURN(uint64_t, stored,
                   ReadAndVerifyHeader(*reader.stream_, path_, count_));
  reader.file_bytes_ = bytes_source;
  reader.remaining_ = stored;
  return reader;
}

StatusOr<SpillFile::RowReader> SpillFile::OpenRowReader() {
  if (!finished_) {
    RETURN_IF_FAIL(FinishWriting());
  }
  return OpenReaderImpl(false);
}

StatusOr<SpillFile::RowReader> SpillFile::OpenPositionedReader() const {
  return OpenReaderImpl(true);
}

void SpillFile::RowReader::Release() noexcept {
  stream_.reset();
  decltype(io_buffer_){}.swap(io_buffer_);
  decltype(decode_buffer_){}.swap(decode_buffer_);
}

Status SpillFile::RowReader::NextImpl(Row* out, RowPosition* position,
                                      bool* has_row) {
  if (out == nullptr || has_row == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spill row reader requires row and presence outputs");
  }
  if (!stream_ || remaining_ == 0) {
    *has_row = false;
    Release();
    return Status::kSuccess;
  }
  if ((remaining_ & 4095U) == 0) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }
  if (ProcessMemoryBudget::Global().ConsumeInjectedSpillIoFailure()) {
    return StatusError(StatusCode::kIOError,
                       "injected spill I/O failure during read");
  }
  Row decoded;
  RETURN_IF_FAIL(ReadFramedSpillRow(*stream_, path_, file_bytes_, remaining_,
                                    &decode_buffer_, &decoded));
  if (position != nullptr) {
    RowPosition decoded_pos;
    Decoder dec(*stream_);
    dec >> decoded_pos;
    if (!*stream_) {
      return TruncatedError(path_, remaining_);
    }
    *position = decoded_pos;
  }
  *out = std::move(decoded);
  --remaining_;
  if (remaining_ == 0) {
    Release();
  }
  *has_row = true;
  return Status::kSuccess;
}

Status SpillFile::RowReader::NextPositioned(Row* out, RowPosition* position,
                                            bool* has_row) {
  if (out == nullptr || position == nullptr || has_row == nullptr) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "spill positioned reader requires row, position, and presence outputs");
  }
  return NextImpl(out, position, has_row);
}

Status SpillFile::RowReader::Next(Row* out, bool* has_row) {
  return NextImpl(out, nullptr, has_row);
}

Status SpillFile::ReadNextRow(Row* out, std::string* decode_buf) {
  return ReadFramedSpillRow(stream_, path_, file_bytes_, 0, decode_buf, out);
}

Status SpillFile::ReadNextPositionedRow(Row* out, RowPosition* position,
                                        std::string* decode_buf) {
  RETURN_IF_FAIL(ReadNextRow(out, decode_buf));
  Decoder dec(stream_);
  dec >> *position;
  if (!stream_) {
    return TruncatedError(path_, 0);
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
  return ReadAndVerifyHeader(stream_, path_, count_);
}

}  // namespace tinylamb
