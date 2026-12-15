/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_CONSTANTS_HPP
#define TINYLAMB_CONSTANTS_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <ostream>
#include <string>
#include <string_view>
#include <utility>

namespace tinylamb {

static constexpr size_t kPageSize = size_t{1024} * 32;
static constexpr size_t kPageHeaderSize =
    (sizeof(uint32_t) * 2) + (sizeof(uint64_t) * 5);
static constexpr size_t kPageBodySize = kPageSize - kPageHeaderSize;

#define TINYLAMB_DETAIL_CONCAT_IMPL(a, b) a##b
#define TINYLAMB_DETAIL_CONCAT(a, b) TINYLAMB_DETAIL_CONCAT_IMPL(a, b)

#define RETURN_IF_FAIL(expr)                                         \
  do {                                                               \
    ::tinylamb::Status TINYLAMB_DETAIL_CONCAT(tinylamb_tmp_status_,  \
                                              __LINE__) = (expr);    \
    if (TINYLAMB_DETAIL_CONCAT(tinylamb_tmp_status_, __LINE__) !=    \
        ::tinylamb::Status::kSuccess) {                              \
      return TINYLAMB_DETAIL_CONCAT(tinylamb_tmp_status_, __LINE__); \
    }                                                                \
  } while (false)

enum class StatusCode : uint8_t {
  kUnknown = 0,
  kSuccess = 1,
  kNoSpace = 2,
  kConflicts = 3,
  kDuplicates = 4,
  kUnknownType = 5,
  kNotExists = 6,
  kNotImplemented = 7,
  kTooBigData = 8,
  kAmbiguousQuery = 9,
  kIsInfinity = 10,
  kDeleted = 11,
  kCorrupt = 12,
  kCorruption = kCorrupt,
  kIOError = 13,
  kInvalidArgument = 14,
  kRuntimeError = 15,
  kMemoryLimitExceeded = 16,
  kQueryCanceled = 17,
  kAlreadyExists = 18,
  kStatusCodeCount = 19,  // sentinel tested by status_or_test
};

// Status code plus optional diagnostic message (operator== compares code only).
class Status {
 public:
  Status() = default;
  Status(StatusCode code) : code_(code) {}  // NOLINT(runtime/explicit)
  Status(StatusCode code, std::string message)
      : code_(code),
        message_(std::make_shared<const std::string>(std::move(message))) {}

  static const inline StatusCode kUnknown{StatusCode::kUnknown};
  static const inline StatusCode kSuccess{StatusCode::kSuccess};
  static const inline StatusCode kNoSpace{StatusCode::kNoSpace};
  static const inline StatusCode kConflicts{StatusCode::kConflicts};
  static const inline StatusCode kDuplicates{StatusCode::kDuplicates};
  static const inline StatusCode kUnknownType{StatusCode::kUnknownType};
  static const inline StatusCode kNotExists{StatusCode::kNotExists};
  static const inline StatusCode kNotImplemented{StatusCode::kNotImplemented};
  static const inline StatusCode kTooBigData{StatusCode::kTooBigData};
  static const inline StatusCode kAmbiguousQuery{StatusCode::kAmbiguousQuery};
  static const inline StatusCode kIsInfinity{StatusCode::kIsInfinity};
  static const inline StatusCode kDeleted{StatusCode::kDeleted};
  static const inline StatusCode kCorrupt{StatusCode::kCorrupt};
  static const inline StatusCode kCorruption{StatusCode::kCorrupt};
  static const inline StatusCode kIOError{StatusCode::kIOError};
  static const inline StatusCode kInvalidArgument{StatusCode::kInvalidArgument};
  static const inline StatusCode kRuntimeError{StatusCode::kRuntimeError};
  static const inline StatusCode kMemoryLimitExceeded{
      StatusCode::kMemoryLimitExceeded};
  static const inline StatusCode kQueryCanceled{StatusCode::kQueryCanceled};
  static const inline StatusCode kAlreadyExists{StatusCode::kAlreadyExists};

  [[nodiscard]] StatusCode GetCode() const { return code_; }
  [[nodiscard]] bool ok() const { return code_ == StatusCode::kSuccess; }
  [[nodiscard]] const std::string& GetMessage() const {
    static const std::string kEmpty;
    return message_ != nullptr ? *message_ : kEmpty;
  }

  friend bool operator==(const Status& lhs, const Status& rhs) {
    return lhs.code_ == rhs.code_;
  }
  friend bool operator!=(const Status& lhs, const Status& rhs) {
    return !(lhs == rhs);
  }

 private:
  StatusCode code_{StatusCode::kUnknown};
  std::shared_ptr<const std::string> message_;
};

inline Status StatusError(StatusCode code, std::string message) {
  return {code, std::move(message)};
}

enum class BinaryOperation : uint8_t {
  kAdd,
  kSubtract,
  kMultiply,
  kDivide,
  kModulo,
  kShiftLeft,
  kShiftRight,
  kEquals,
  kNotEquals,
  kLessThan,
  kLessThanEquals,
  kGreaterThan,
  kGreaterThanEquals,
  kLike,
  kNotLike,
  kIsDistinctFrom,
  kIsNotDistinctFrom,
  kAnd,
  kOr,
  kXor,
};

inline std::string_view ToString(BinaryOperation op) {
  static constexpr std::array<std::string_view, 20> kOps = {
      "+",
      "-",
      "*",
      "/",
      "%",
      "<<",
      ">>",
      "=",
      "!=",
      "<",
      "<=",
      ">",
      ">=",
      "LIKE",
      "NOT LIKE",
      "IS DISTINCT FROM",
      "IS NOT DISTINCT FROM",
      "AND",
      "OR",
      "XOR"};
  const auto i = static_cast<size_t>(op);
  return i < kOps.size() ? kOps[i] : "INVALID";
}

inline bool IsComparison(enum BinaryOperation op) {
  return op >= BinaryOperation::kEquals &&
         op <= BinaryOperation::kGreaterThanEquals;
}

using lsn_t = uint64_t;
using txn_id_t = uint64_t;
using page_id_t = uint64_t;
using slot_t = uint16_t;
using bin_size_t = uint16_t;
constexpr uint64_t kMaxSerializedVectorElements = uint64_t{1} << 20;
constexpr page_id_t kMetaPageId = 0;

static_assert(kPageSize <= std::numeric_limits<slot_t>::max());
static_assert(kPageSize <= std::numeric_limits<bin_size_t>::max());

inline std::string_view ToString(StatusCode s) {
  static constexpr std::array<std::string_view, 19> kNames = {
      "Unknown",
      "Success",
      "NoSpace",
      "Conflicts",
      "Duplicates",
      "UnknownType",
      "NotExists",
      "NotImplemented",
      "TooBigData",
      "AmbiguousQuery",
      "IsInfinity",
      "Deleted",
      "Corrupt",
      "IOError",
      "InvalidArgument",
      "RuntimeError",
      "MemoryLimitExceeded",
      "QueryCanceled",
      "AlreadyExists"};
  static_assert(kNames.size() ==
                static_cast<size_t>(StatusCode::kStatusCodeCount));
  const auto i = static_cast<size_t>(s);
  return i < kNames.size() ? kNames[i] : "INVALID STATUS";
}

// PostgreSQL SQLSTATE mapping (ADR 0012).
[[nodiscard]] inline std::string_view SqlStateForStatus(
    const Status& s, std::string_view fallback = "XX000") noexcept {
  switch (s.GetCode()) {
    case StatusCode::kMemoryLimitExceeded:
      return "53200";
    case StatusCode::kNoSpace:
      return "53100";
    case StatusCode::kConflicts:
      return "40001";
    case StatusCode::kDuplicates:
      return "23505";
    case StatusCode::kQueryCanceled:
      return "57014";
    case StatusCode::kAlreadyExists:
      return s.GetMessage().starts_with("column ") ? "42701" : "42P07";
    case StatusCode::kNotImplemented:
      return "0A000";
    case StatusCode::kInvalidArgument:
      return "42601";
    case StatusCode::kNotExists:
      return "42P01";
    case StatusCode::kAmbiguousQuery:
      return "42702";
    case StatusCode::kUnknownType:
      return "42704";
    case StatusCode::kTooBigData:
      return "54000";
    case StatusCode::kIsInfinity: {
      const std::string_view msg = s.GetMessage();
      return (msg.find("division by zero") != std::string_view::npos ||
              msg.find("modulo by zero") != std::string_view::npos)
                 ? "22012"
                 : "22003";
    }
    case StatusCode::kRuntimeError:
    case StatusCode::kIOError:
    case StatusCode::kCorrupt:
      return "XX000";
    default:
      return fallback;
  }
}

inline std::string ToString(const Status& s) {
  std::string result(ToString(s.GetCode()));
  if (!s.GetMessage().empty()) {
    result += ": ";
    result += s.GetMessage();
  }
  return result;
}

inline std::ostream& operator<<(std::ostream& o, const StatusCode& s) {
  return o << ToString(s);
}

inline std::ostream& operator<<(std::ostream& o, const Status& s) {
  return o << ToString(s);
}

inline std::string Indent(size_t num) {
  return std::string(num, ' ');  // NOLINT
}

}  // namespace tinylamb

#endif  // TINYLAMB_CONSTANTS_HPP
