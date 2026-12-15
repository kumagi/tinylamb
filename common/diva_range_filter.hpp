/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_DIVA_RANGE_FILTER_HPP
#define TINYLAMB_COMMON_DIVA_RANGE_FILTER_HPP

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace tinylamb {

// Diva (PVLDB 2025): LCP-stripped 32-bit infix directory for variable-length
// point/range membership tests with zero false negatives.
class DivaRangeFilter {
 public:
  struct Options {
    size_t target_block_size{64};
    size_t max_block_size{160};
  };

  DivaRangeFilter();
  explicit DivaRangeFilter(Options options);

  void Build(std::vector<std::string_view> keys);
  void BuildFromSorted(const std::vector<std::string>& sorted_keys);

  void Insert(std::string_view key);
  bool Delete(std::string_view key);

  [[nodiscard]] bool MayContain(std::string_view key) const;
  [[nodiscard]] bool MayContainRange(std::string_view lo,
                                     std::string_view hi) const;

  [[nodiscard]] size_t KeyCount() const { return key_count_; }
  [[nodiscard]] size_t BlockCount() const { return blocks_.size(); }
  [[nodiscard]] size_t MemoryBytes() const;

 private:
  struct Block {
    uint16_t lcp_len{0};
    std::vector<uint32_t> infixes;
  };

  [[nodiscard]] size_t FindBlock(std::string_view key) const;
  static uint32_t ExtractInfix(std::string_view key, size_t lcp_len) noexcept;
  static size_t LcpLength(std::string_view a, std::string_view b) noexcept;
  void SplitBlock(size_t block_idx);

  Options options_;
  // Lower bounds: block i covers [pivots_[i], pivots_[i+1]), pivots_[0] == "".
  std::vector<std::string> pivots_;
  std::vector<Block> blocks_;
  size_t key_count_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_DIVA_RANGE_FILTER_HPP
