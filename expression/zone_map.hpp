/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_ZONE_MAP_HPP
#define TINYLAMB_EXPRESSION_ZONE_MAP_HPP

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

#include "common/constants.hpp"
#include "type/value.hpp"

namespace tinylamb {

class ZoneMap {
 public:
  void Add(const Value& value);
  // Typed variants for callers that hold unboxed storage.  They keep the
  // minimum/maximum Values correctly typed (kInt64/kDate/kDouble/kVarChar)
  // so MayMatch still compares against same-type constants.
  void AddInt(int64_t value);
  void AddDate(int64_t days);
  void AddDouble(double value);
  void AddString(std::string_view value);
  void AddNull();
  void AddNulls(size_t count);
  void AddIntRange(int64_t mn, int64_t mx, size_t count);
  void AddDateRange(int64_t mn, int64_t mx, size_t count);
  void AddDoubleRange(double mn, double mx, bool has_bounds, bool saw_nan,
                      size_t count);
  void AddStringRange(std::string_view mn, std::string_view mx, size_t count);
  // Records a non-NULL value that carries no scalar ordering (arrays): it
  // bumps value_count_ so MayMatch keeps the zone instead of pruning a batch
  // that holds only array values.
  void AddOpaque();
  void Merge(const ZoneMap& other);
  void Reset();

  [[nodiscard]] bool MayMatch(BinaryOperation operation,
                              const Value& constant) const;
  // False until any Add* observed a row.  Callers must treat an
  // uninitialized zone conservatively (it may match anything); only an
  // initialized, value-free zone proves "no non-NULL values here".
  [[nodiscard]] bool Initialized() const { return initialized_; }
  [[nodiscard]] const std::optional<Value>& Minimum() const { return minimum_; }
  [[nodiscard]] const std::optional<Value>& Maximum() const { return maximum_; }
  [[nodiscard]] size_t NullCount() const { return null_count_; }
  [[nodiscard]] size_t ValueCount() const { return value_count_; }
  // True when a DOUBLE NaN was observed or the envelope was invalidated.
  [[nodiscard]] bool HasNan() const noexcept { return has_nan_; }
  // True iff at least one row was observed, the envelope has not been
  // invalidated by mixed types or reversed bounds, and either no non-NULL
  // value was seen or [minimum_, maximum_] holds the scalar envelope
  // (excluding DOUBLE NaN, which callers must inspect via HasNan()).
  [[nodiscard]] bool EnvelopeTrusted() const noexcept {
    return initialized_ && !envelope_untrusted_ &&
           (value_count_ == 0 ||
            (minimum_.has_value() && maximum_.has_value()));
  }

 private:
  void InvalidateEnvelope();
  template <typename T, typename LessFn, typename UpdateFn>
  void AddTypedRange(ValueType vt, size_t count, const T& mn, const T& mx,
                     LessFn&& less, UpdateFn&& update_extremum);

  std::optional<Value> minimum_;
  std::optional<Value> maximum_;
  size_t null_count_{0};
  size_t value_count_{0};
  bool initialized_{false};
  // Set when a DOUBLE NaN was observed (`kNotEquals` must retain the zone).
  bool has_nan_{false};
  // Sticky once the [minimum_, maximum_] envelope has been invalidated (mixed
  // types added/merged or reversed range bounds observed), preventing later
  // typed adds from rebuilding a partial single-type envelope.
  bool envelope_untrusted_{false};
  // A byte-order envelope is not a proof under a folding comparison.
  bool has_collated_values_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_ZONE_MAP_HPP
