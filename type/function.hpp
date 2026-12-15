/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_FUNCTION_HPP
#define TINYLAMB_FUNCTION_HPP

#include <limits>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "type/type.hpp"

namespace tinylamb {

class Function {
 public:
  Function() = default;
  Function(std::string name, int argument_count)
      : name_(std::move(name)), argument_count_(argument_count) {
    if (argument_count < 0) {
      throw std::invalid_argument(
          "function argument count must not be negative");
    }
  }
  Function(std::string name, std::vector<Type> args, Type return_type)
      : name_(std::move(name)),
        args_(std::move(args)),
        return_type_(return_type) {
    if (!std::in_range<int>(args_.size())) {
      throw std::length_error("function argument count exceeds INT_MAX");
    }
    argument_count_ = static_cast<int>(args_.size());
  }

  friend Encoder& operator<<(Encoder& e, const Function& f) {
    return e << f.name_ << f.args_ << f.return_type_
             << static_cast<int64_t>(f.argument_count_);
  }
  friend Decoder& operator>>(Decoder& d, Function& f) {
    int64_t argument_count = 0;
    d >> f.name_ >> f.args_ >> f.return_type_ >> argument_count;
    if (d.Failed() || argument_count < 0 ||
        argument_count > std::numeric_limits<int>::max() ||
        (!f.args_.empty() &&
         static_cast<size_t>(argument_count) != f.args_.size())) {
      d.Fail();
      return d;
    }
    f.argument_count_ = static_cast<int>(argument_count);
    return d;
  }

 private:
  std::string name_;
  std::vector<Type> args_;
  Type return_type_;
  int argument_count_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_FUNCTION_HPP
