/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_STATUS_OR_HPP
#define TINYLAMB_STATUS_OR_HPP

#include <cstdlib>
#include <optional>
#include <ostream>
#include <type_traits>

#include "common/constants.hpp"
#include "common/log_message.hpp"

#define UNLIKELY(x) __builtin_expect((x), 0)

#define TINYLAMB_STATUS_OR_ASSERT_EQ(a, b) \
  ::tinylamb::detail::StatusOrAssertEq((a), (b), #a, #b)

// Multi-statement macros (not single statements; brace inside if/else/loops).
#define TINYLAMB_STATUS_OR_CONCAT_IMPL(a, b) a##b
#define TINYLAMB_STATUS_OR_CONCAT(a, b) TINYLAMB_STATUS_OR_CONCAT_IMPL(a, b)

#define TINYLAMB_ASSIGN_OR_RETURN_IMPL(tmp, type, value, expr) \
  StatusOr<type> tmp = expr;                                   \
  if ((tmp).GetStatus() != Status::kSuccess) {                 \
    return (tmp).GetStatus();                                  \
  }                                                            \
  type value((tmp).MoveValue())

#define ASSIGN_OR_RETURN(type, value, expr)                                  \
  TINYLAMB_ASSIGN_OR_RETURN_IMPL(                                            \
      TINYLAMB_STATUS_OR_CONCAT(tinylamb_status_or_tmp_, __COUNTER__), type, \
      value, expr)

#define TINYLAMB_ASSIGN_OR_ASSERT_FAIL_IMPL(tmp, type, value, expr)  \
  StatusOr<type> tmp = expr;                                         \
  TINYLAMB_STATUS_OR_ASSERT_EQ((tmp).GetStatus(), Status::kSuccess); \
  type value((tmp).MoveValue())

#define ASSIGN_OR_ASSERT_FAIL(type, value, expr)                             \
  TINYLAMB_ASSIGN_OR_ASSERT_FAIL_IMPL(                                       \
      TINYLAMB_STATUS_OR_CONCAT(tinylamb_status_or_tmp_, __COUNTER__), type, \
      value, expr)

#define TINYLAMB_ASSIGN_OR_ASSERT_FAIL_CONST_IMPL(tmp, type, value, expr) \
  const StatusOr<type> tmp = expr;                                        \
  TINYLAMB_STATUS_OR_ASSERT_EQ((tmp).GetStatus(), Status::kSuccess);      \
  const type& value((tmp).Value())

#define ASSIGN_OR_ASSERT_FAIL_CONST(type, value, expr)                       \
  TINYLAMB_ASSIGN_OR_ASSERT_FAIL_CONST_IMPL(                                 \
      TINYLAMB_STATUS_OR_CONCAT(tinylamb_status_or_const_tmp_, __COUNTER__), \
      type, value, expr)

#define COERCE(x)                                              \
  {                                                            \
    const Status& tmp_status = (x);                            \
    if (UNLIKELY(tmp_status != Status::kSuccess)) {            \
      LOG(FATAL) << "Crashed: " << #x << " is " << tmp_status; \
      abort();                                                 \
    }                                                          \
  }

#define ASSERT_SUCCESS_AND_EQ(expr, expected)                        \
  {                                                                  \
    const auto& tmp = expr;                                          \
    TINYLAMB_STATUS_OR_ASSERT_EQ(tmp.GetStatus(), Status::kSuccess); \
    TINYLAMB_STATUS_OR_ASSERT_EQ(tmp.Value(), expected);             \
  }

#define TINYLAMB_ASSIGN_OR_CRASH_IMPL(tmp, type, value, expr) \
  StatusOr<type> tmp = expr;                                  \
  if (UNLIKELY((tmp).GetStatus() != Status::kSuccess)) {      \
    LOG(FATAL) << "Crashed: " << (tmp).GetStatus();           \
    abort();                                                  \
  }                                                           \
  type value = (tmp).MoveValue()

#define ASSIGN_OR_CRASH(type, value, expr)                                   \
  TINYLAMB_ASSIGN_OR_CRASH_IMPL(                                             \
      TINYLAMB_STATUS_OR_CONCAT(tinylamb_status_or_tmp_, __COUNTER__), type, \
      value, expr)

#define TINYLAMB_ASSIGN_OR_CRASH_CONST_IMPL(tmp, type, value, expr) \
  auto(tmp) = expr;                                                 \
  if (UNLIKELY((tmp).GetStatus() != Status::kSuccess)) {            \
    LOG(FATAL) << "Crashed: " << (tmp).GetStatus();                 \
    abort();                                                        \
  }                                                                 \
  /* NOLINTNEXTLINE(bugprone-macro-parentheses) */                  \
  const type& value = tmp.Value()

#define ASSIGN_OR_CRASH_CONST(type, value, expr)                             \
  TINYLAMB_ASSIGN_OR_CRASH_CONST_IMPL(                                       \
      TINYLAMB_STATUS_OR_CONCAT(tinylamb_status_or_const_tmp_, __COUNTER__), \
      type, value, expr)

namespace tinylamb {
namespace detail {

[[noreturn]] inline void StatusOrNoValue(const Status& status) {
  LOG(FATAL) << "StatusOr has no value: " << status;
  std::abort();
}

template <typename A, typename B>
inline void StatusOrAssertEq(const A& a, const B& b, const char* lhs,
                             const char* rhs) {
  if (UNLIKELY(!(a == b))) {
    LOG(FATAL) << "Assertion failed: " << lhs << " == " << rhs;
    std::abort();
  }
}

}  // namespace detail

template <typename T>
class StatusOr {
 public:
  ~StatusOr() = default;

  StatusOr(Status s) : status_(s), value_(std::nullopt) {}            // NOLINT
  StatusOr(StatusCode code) : status_(code), value_(std::nullopt) {}  // NOLINT
  StatusOr(T v)
      : status_(Status::kSuccess),
        value_(std::in_place, std::move(v)) {}  // NOLINT
  template <typename U>
    requires(std::is_convertible_v<U &&, T> &&
             !std::is_same_v<std::decay_t<U>, StatusOr<T>> &&
             !std::is_same_v<std::decay_t<U>, T> &&
             !std::is_same_v<std::decay_t<U>, Status> &&
             !std::is_same_v<std::decay_t<U>, StatusCode>)
  StatusOr(U&& v)  // NOLINT
      : status_(Status::kSuccess), value_(std::in_place, std::forward<U>(v)) {}

  StatusOr(const StatusOr&) = default;
  StatusOr(StatusOr&&) = default;
  StatusOr& operator=(const StatusOr&) = default;
  StatusOr& operator=(StatusOr&&) = default;

  [[nodiscard]] bool HasValue() const {
    return !consumed_ && status_ == Status::kSuccess && value_.has_value();
  }
  [[nodiscard]] T& Value() {
    CheckValid();
    if (UNLIKELY(!value_.has_value())) {
      detail::StatusOrNoValue(status_);
    }
    return *value_;
  }
  [[nodiscard]] T&& MoveValue() {
    CheckValid();
    if (UNLIKELY(!value_.has_value())) {
      detail::StatusOrNoValue(status_);
    }
    consumed_ = true;
    return std::move(*value_);
  }
  [[nodiscard]] const T& Value() const {
    CheckValid();
    if (UNLIKELY(!value_.has_value())) {
      detail::StatusOrNoValue(status_);
    }
    return *value_;
  }
  [[nodiscard]] Status GetStatus() const { return status_; }
  [[nodiscard]] explicit operator bool() const { return HasValue(); }

  friend std::ostream& operator<<(std::ostream& o, const StatusOr<T>& so) {
    if (so.HasValue()) {
      return o << so.Value();
    }
    if (so.GetStatus() == Status::kSuccess) {
      return o << "<empty>";
    }
    return o << "<error: " << so.GetStatus() << ">";
  }

 private:
  void CheckValid() const {
    if (UNLIKELY(!HasValue())) {
      detail::StatusOrNoValue(consumed_ ? Status(StatusCode::kUnknown)
                                        : status_);
    }
  }

  Status status_;
  std::optional<T> value_;
  bool consumed_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_STATUS_OR_HPP
