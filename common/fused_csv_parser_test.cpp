#include "common/fused_csv_parser.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
#include <vector>

namespace tinylamb {
namespace {

struct AggState {
  int64_t count = 0;
  int64_t sum_id = 0;
  double sum_price = 0.0;
  int64_t quoted_len = 0;
};

void MergeAgg(AggState& dst, const AggState& src) {
  dst.count += src.count;
  dst.sum_id += src.sum_id;
  dst.sum_price += src.sum_price;
  dst.quoted_len += src.quoted_len;
}

TEST(FusedCsvParserTest, ParallelRawImportKeepsQuotesCrAndTrailingEmptyFields) {
  const CsvParseOptions options{.delimiter = '|',
                                .num_threads = 4,
                                .min_parallel_bytes = 1,
                                .raw_fields = true,
                                .max_fields = 4};
  std::string data;
  for (int i = 0; i < 3000; ++i) {
    data += "1|\"a\r|\n";
  }

  const auto count = FusedCsvParser::ParseFused<int>(
      data, options, [] { return 0; },
      [](int& n, const CsvRowView& row) {
        if (row.Size() == 3 && row[0] == "1" && row[1] == "\"a\r" &&
            row[2].empty()) {
          ++n;
        }
      },
      [](int& n, int part) { n += part; });

  EXPECT_EQ(count, 3000);
}

TEST(FusedCsvParserTest, CorrectnessQuotedEscapedAndMultiline) {
  const std::string csv =
      "id,name,note,price\r\n"
      "1,\"Alice\",\"line1\nline2\",12.50\r\n"
      "2,\"Bob \"\"The Builder\"\"\",\"comma,inside\",3.25\n"
      "3,,\"trailing empty\",0.0\n"
      "4,\"Carol\",\"multi\n\nline \"\"quoted\"\"\",100.75\r\n"
      "5,Dave,,\n";

  std::vector<std::vector<std::string>> rows;
  CsvParseOptions opts;
  opts.has_header = true;
  opts.num_threads = 1;
  FusedCsvParser::ParseSequential(csv, opts, [&](const CsvRowView& r) {
    std::vector<std::string> out;
    out.reserve(r.Size());
    for (std::size_t i = 0; i < r.Size(); ++i) {
      out.emplace_back(r[i]);
    }
    rows.push_back(std::move(out));
  });

  ASSERT_EQ(rows.size(), 5U);
  EXPECT_EQ(rows[0],
            (std::vector<std::string>{"1", "Alice", "line1\nline2", "12.50"}));
  EXPECT_EQ(rows[1], (std::vector<std::string>{"2", "Bob \"The Builder\"",
                                               "comma,inside", "3.25"}));
  EXPECT_EQ(rows[2],
            (std::vector<std::string>{"3", "", "trailing empty", "0.0"}));
  EXPECT_EQ(rows[3], (std::vector<std::string>{
                         "4", "Carol", "multi\n\nline \"quoted\"", "100.75"}));
  EXPECT_EQ(rows[4], (std::vector<std::string>{"5", "Dave", "", ""}));
}

TEST(FusedCsvParserTest, ParallelParityWithQuoteBoundaryMisprediction) {
  // Construct a CSV > 128 KiB containing multi-line quoted records and escaped
  // quotes so that parallel chunk boundaries deliberately land inside quotes.
  std::string csv = "id,category,comment,amount\n";
  csv.reserve(std::size_t{256} * 1024);
  for (int i = 0; i < 4000; ++i) {
    csv += std::to_string(i);
    csv += ",cat_";
    csv += std::to_string(i % 17);
    if (i % 5 == 0) {
      csv += ",\"multi-line\ncomment \"\"";
      csv += std::to_string(i);
      csv += "\"\"\nend\",";
    } else {
      csv += ",plain_text,";
    }
    csv += std::to_string(i % 1000);
    csv += ".";
    csv += std::to_string((i * 7) % 100);
    csv += (i % 3 == 0 ? "\r\n" : "\n");
  }

  auto consume = [](AggState& st, const CsvRowView& row) {
    // During Phase 1 speculative execution, a chunk whose boundary lands inside
    // a multi-line quoted field may briefly see split rows before Phase 2
    // discards its state and re-parses with exact quote state.
    if (row.Size() != 4U) {
      return;
    }
    int64_t id = 0;
    double amt = 0.0;
    if (!CsvRowView::ParseInt64(row[0], &id) ||
        !CsvRowView::ParseDouble(row[3], &amt)) {
      return;
    }
    st.count += 1;
    st.sum_id += id;
    st.sum_price += amt;
    st.quoted_len += static_cast<int64_t>(row[2].size());
  };

  CsvParseOptions seq_opts;
  seq_opts.has_header = true;
  seq_opts.num_threads = 1;
  const auto seq = FusedCsvParser::ParseFused<AggState>(
      csv, seq_opts, []() { return AggState{}; }, consume, MergeAgg);

  for (std::size_t threads : {2U, 4U, 8U}) {
    CsvParseOptions par_opts;
    par_opts.has_header = true;
    par_opts.num_threads = threads;
    par_opts.min_parallel_bytes = 8192;
    const auto par = FusedCsvParser::ParseFused<AggState>(
        csv, par_opts, []() { return AggState{}; }, consume, MergeAgg);
    EXPECT_EQ(par.count, seq.count) << "threads=" << threads;
    EXPECT_EQ(par.sum_id, seq.sum_id) << "threads=" << threads;
    EXPECT_EQ(par.quoted_len, seq.quoted_len) << "threads=" << threads;
    EXPECT_NEAR(par.sum_price, seq.sum_price, 1e-6) << "threads=" << threads;
  }
}

TEST(FusedCsvParserTest, MicrobenchmarkFusedParallelVsSequential) {
  // ~32 MB multi-column CSV (roughly 500,000 rows).
  std::string csv = "order_id,cust_id,region,qty,price,discount,comment\n";
  csv.reserve(std::size_t{34} * 1024 * 1024);
  for (int i = 0; i < 500000; ++i) {
    csv += std::to_string(i);
    csv += ',';
    csv += std::to_string((i * 13) % 50000);
    csv += ",REGION_";
    csv += static_cast<char>('A' + (i % 5));
    csv += ',';
    csv += std::to_string((i % 50) + 1);
    csv += ',';
    csv += std::to_string((i % 900) + 10);
    csv += ".95,0.0";
    csv += std::to_string(i % 10);
    csv += ",\"order note #";
    csv += std::to_string(i % 1000);
    csv += "\"\n";
  }

  auto consume = [](AggState& st, const CsvRowView& row) {
    int64_t qty = 0;
    double price = 0.0;
    if (row.Size() >= 5 && CsvRowView::ParseInt64(row[3], &qty) &&
        CsvRowView::ParseDouble(row[4], &price)) {
      if (qty >= 10) {
        st.count += 1;
        st.sum_id += qty;
        st.sum_price += price * static_cast<double>(qty);
      }
    }
  };

  CsvParseOptions seq_opts;
  seq_opts.has_header = true;
  seq_opts.num_threads = 1;

  CsvParseOptions par_opts;
  par_opts.has_header = true;
  par_opts.num_threads = 0;  // hardware_concurrency

  // Warmup
  const auto warm_seq = FusedCsvParser::ParseFused<AggState>(
      csv, seq_opts, []() { return AggState{}; }, consume, MergeAgg);
  const auto warm_par = FusedCsvParser::ParseFused<AggState>(
      csv, par_opts, []() { return AggState{}; }, consume, MergeAgg);
  ASSERT_EQ(warm_seq.count, warm_par.count);
  ASSERT_EQ(warm_seq.sum_id, warm_par.sum_id);
  ASSERT_NEAR(warm_seq.sum_price, warm_par.sum_price, 1e-3);

  constexpr int kRuns = 3;
  double seq_ms = 0.0;
  double par_ms = 0.0;
  for (int r = 0; r < kRuns; ++r) {
    const auto t0 = std::chrono::steady_clock::now();
    const auto s = FusedCsvParser::ParseFused<AggState>(
        csv, seq_opts, []() { return AggState{}; }, consume, MergeAgg);
    const auto t1 = std::chrono::steady_clock::now();
    seq_ms += std::chrono::duration<double, std::milli>(t1 - t0).count();
    ASSERT_EQ(s.count, warm_seq.count);

    const auto t2 = std::chrono::steady_clock::now();
    const auto p = FusedCsvParser::ParseFused<AggState>(
        csv, par_opts, []() { return AggState{}; }, consume, MergeAgg);
    const auto t3 = std::chrono::steady_clock::now();
    par_ms += std::chrono::duration<double, std::milli>(t3 - t2).count();
    ASSERT_EQ(p.count, warm_seq.count);
  }
  seq_ms /= kRuns;
  par_ms /= kRuns;
  const double mb = static_cast<double>(csv.size()) / (1024.0 * 1024.0);
  std::cout << "[BENCH FusedCSV] size=" << mb << " MB, seq_1t=" << seq_ms
            << " ms (" << (mb / (seq_ms / 1000.0))
            << " MB/s), par_fused=" << par_ms << " ms ("
            << (mb / (par_ms / 1000.0))
            << " MB/s), speedup=" << (seq_ms / par_ms) << "x\n";
  EXPECT_LT(par_ms, seq_ms);
}

TEST(FusedCsvParserTest,
     ParallelMatchesSequentialWithStrayQuoteInUnquotedField) {
  std::string csv;
  csv.reserve(std::size_t{64} * 1024);
  for (int i = 0; i < 4000; ++i) {
    csv += std::to_string(i);
    csv += ",a\"b,x\n";
  }

  auto collect = [](std::vector<std::string>& out, const CsvRowView& row) {
    std::string line;
    for (std::size_t i = 0; i < row.Size(); ++i) {
      if (i > 0) {
        line.push_back('|');
      }
      line.append(row[i]);
    }
    out.push_back(std::move(line));
  };
  auto merge = [](std::vector<std::string>& dst,
                  const std::vector<std::string>& src) {
    dst.insert(dst.end(), src.begin(), src.end());
  };

  CsvParseOptions seq_opts;
  seq_opts.num_threads = 1;
  const auto seq = FusedCsvParser::ParseFused<std::vector<std::string>>(
      csv, seq_opts, []() { return std::vector<std::string>{}; }, collect,
      merge);

  CsvParseOptions par_opts;
  par_opts.num_threads = 8;
  par_opts.min_parallel_bytes = 4096;
  const auto par = FusedCsvParser::ParseFused<std::vector<std::string>>(
      csv, par_opts, []() { return std::vector<std::string>{}; }, collect,
      merge);

  ASSERT_EQ(seq.size(), 4000U);
  EXPECT_EQ(par, seq);
}

TEST(FusedCsvParserTest, ParseDoubleRejectsNonFiniteHexAndIsCorrectlyRounded) {
  double val = 0.0;

  EXPECT_FALSE(CsvRowView::ParseDouble("inf", &val));
  EXPECT_FALSE(CsvRowView::ParseDouble("-inf", &val));
  EXPECT_FALSE(CsvRowView::ParseDouble("+inf", &val));
  EXPECT_FALSE(CsvRowView::ParseDouble("nan", &val));
  EXPECT_FALSE(CsvRowView::ParseDouble("-nan", &val));
  EXPECT_FALSE(CsvRowView::ParseDouble("0x1p4", &val));
  EXPECT_FALSE(CsvRowView::ParseDouble("1e999", &val));
  EXPECT_FALSE(CsvRowView::ParseDouble("1e-999", &val));
  EXPECT_FALSE(CsvRowView::ParseDouble("+-1.0", &val));

  ASSERT_TRUE(CsvRowView::ParseDouble(" 51159071319749524.2 ", &val));
  EXPECT_DOUBLE_EQ(val, std::strtod("51159071319749524.2", nullptr));

  ASSERT_TRUE(CsvRowView::ParseDouble("+1.25e2", &val));
  EXPECT_DOUBLE_EQ(val, 125.0);

  ASSERT_TRUE(CsvRowView::ParseDouble("-.5", &val));
  EXPECT_DOUBLE_EQ(val, -0.5);
}

}  // namespace
}  // namespace tinylamb
