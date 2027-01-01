/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/regex_guard.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <bitset>
#include <charconv>
#include <chrono>
#include <cstring>
#include <iterator>
#include <limits>
#include <locale>
#include <memory>
#include <mutex>
#include <new>
#include <stdexcept>
#include <utility>

#include "common/statement_deadline.hpp"
#include "common/string_util.hpp"
#ifdef TINYLAMB_HAVE_RE2
#include <re2/re2.h>
#endif

namespace tinylamb {
namespace {

using CharSet = std::bitset<256>;
using SyntaxFlags = std::regex_constants::syntax_option_type;

thread_local size_t g_replacement_full_compiles = 0;

void AddSat(size_t& total, size_t extra) noexcept {
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  total = extra > kMax - total ? kMax : total + extra;
}

size_t EstimateEntryBytes(size_t base, size_t str_bytes,
                          size_t nfa_len) noexcept {
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  size_t bytes = base + (size_t{1} << 10);
  AddSat(bytes, str_bytes);
  AddSat(bytes, nfa_len > kMax / 16 ? kMax : nfa_len * 16);
  return bytes;
}

template <typename Entry>
regex_guard_detail::TlsLruCacheState<Entry>& TlsCache() {
  static thread_local regex_guard_detail::TlsLruCacheState<Entry> state;
  return state;
}

template <typename Entry, typename Pred>
Entry* FindTlsLruEntry(regex_guard_detail::TlsLruCacheState<Entry>& st,
                       Pred&& pred) {
  for (Entry& e : st.entries) {
    if (pred(e)) {
      e.stamp = ++st.clock;
      return &e;
    }
  }
  return nullptr;
}

template <typename Entry, typename EntryFactory>
Entry* InsertTlsLruEntry(regex_guard_detail::TlsLruCacheState<Entry>& st,
                         size_t bytes, EntryFactory&& make_entry) {
  if (bytes > kRegexTlsCacheMaxBytes || kRegexTlsCacheMaxEntries == 0) {
    return nullptr;
  }
  while (!st.entries.empty() &&
         (st.entries.size() >= kRegexTlsCacheMaxEntries ||
          st.used_bytes + bytes > kRegexTlsCacheMaxBytes)) {
    auto it = std::min_element(
        st.entries.begin(), st.entries.end(),
        [](const auto& a, const auto& b) { return a.stamp < b.stamp; });
    st.used_bytes -= it->bytes;
    *it = std::move(st.entries.back());
    st.entries.pop_back();
  }
  Entry entry = make_entry();
  entry.bytes = bytes;
  entry.stamp = ++st.clock;
  st.entries.push_back(std::move(entry));
  st.used_bytes += bytes;
  return &st.entries.back();
}

uint8_t UByte(char c) noexcept { return static_cast<uint8_t>(c); }
bool IsAsciiAlpha(char c) noexcept {
  return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}
bool IsAsciiAlnum(char c) noexcept {
  return IsAsciiAlpha(c) || (c >= '0' && c <= '9');
}
char ToggleAsciiCase(char c) noexcept {
  return IsAsciiAlpha(c) ? static_cast<char>(UByte(c) ^ 0x20U) : c;
}

void AddRange(CharSet& set, unsigned lo, unsigned hi,
              bool icase = false) noexcept {
  for (unsigned c = lo; c <= hi && c < 256; ++c) {
    set.set(c);
    if (icase && IsAsciiAlpha(static_cast<char>(c))) {
      set.set(c ^ 0x20U);
    }
  }
}

bool IsAllAscii(std::string_view input) noexcept {
  uint8_t acc = 0;
  for (const char ch : input) {
    acc |= UByte(ch);
  }
  return (acc & 0x80U) == 0;
}

bool IsPlainLiteralPattern(std::string_view pattern) noexcept {
  return pattern.find_first_of(R"(.*+?^$()[]{}|\)") == std::string_view::npos;
}

bool IsRegexEvaluationCanceled() noexcept {
  const auto* flag = ThreadStatementCancelFlag();
  const auto deadline = ThreadStatementDeadlineNs();
  return (flag && flag->load(std::memory_order_acquire)) ||
         (deadline && std::chrono::duration_cast<std::chrono::nanoseconds>(
                          std::chrono::steady_clock::now().time_since_epoch())
                              .count() >= deadline);
}

// Returns the 0-based byte offset in [0, input.size()] for 1-based `position`,
// or std::nullopt when `position` lies past the end of `input`.
std::optional<size_t> ByteStart1BasedInclusive(std::string_view input,
                                               int64_t position,
                                               bool byte_mode) noexcept {
  if (position <= 0) {
    return std::nullopt;
  }
  const auto target = static_cast<uint64_t>(position - 1);
  if (byte_mode) {
    return target <= input.size()
               ? std::optional<size_t>(static_cast<size_t>(target))
               : std::nullopt;
  }
  uint64_t cp = 0;
  for (size_t i = 0; i < input.size(); ++i) {
    if ((UByte(input[i]) & 0xC0U) != 0x80U) {
      if (cp == target) {
        return i;
      }
      ++cp;
    }
  }
  return cp == target ? std::optional<size_t>(input.size()) : std::nullopt;
}

std::optional<size_t> ByteStart1BasedExclusive(std::string_view input,
                                               int64_t position,
                                               bool byte_mode) noexcept {
  if (position <= 0 || std::cmp_greater(position, input.size())) {
    return std::nullopt;
  }
  if (byte_mode) {
    return static_cast<size_t>(position - 1);
  }
  size_t start = 0;
  for (int64_t i = 1; i < position && start < input.size(); ++i) {
    start += Utf8SequenceLength(UByte(input[start]));
  }
  return start < input.size() ? std::optional<size_t>(start) : std::nullopt;
}

std::optional<size_t> FindNthLiteral(std::string_view haystack,
                                     std::string_view needle, size_t start,
                                     int64_t occurrence) noexcept {
  size_t pos = start;
  for (int64_t rem = occurrence; rem > 0; --rem) {
    const size_t found = haystack.find(needle, pos);
    if (found == std::string_view::npos) {
      return std::nullopt;
    }
    if (rem == 1) {
      return found;
    }
    pos = found + needle.size();
  }
  return std::nullopt;
}

char ControlEscapeChar(char e) noexcept {
  const size_t i = std::string_view("ntrfv").find(e);
  return i == std::string_view::npos ? '\0' : "\n\t\r\f\v"[i];
}

CharSet EscapeCharSet(char e) noexcept {
  CharSet set;
  const char k =
      (e == 'D' || e == 'W' || e == 'S') ? static_cast<char>(e + 32) : e;
  if (k == 'd' || k == 'w') {
    AddRange(set, '0', '9');
  }
  if (k == 'w') {
    AddRange(set, 'a', 'z');
    AddRange(set, 'A', 'Z');
    set.set('_');
  } else if (k == 's') {
    set.set(' ');
    AddRange(set, '\t', '\r');
  }
  if (k == 'd' || k == 'w' || k == 's') {
    return k == e ? set : ~set;
  }
  const char ctrl = ControlEscapeChar(e);
  set.set(ctrl != '\0' ? UByte(ctrl) : UByte(e));
  return set;
}

bool DecodeFastAsciiEscape(char esc, char& lit, CharSet& cs,
                           bool& is_lit) noexcept {
  if (std::string_view("dDwWsS").find(esc) != std::string_view::npos) {
    cs = EscapeCharSet(esc);
    is_lit = false;
    return true;
  }
  constexpr std::string_view kPunct = R"(\.-/_+*?()[]{}^$|:;,<>'"!@#%&=~` )";
  const char ctrl = ControlEscapeChar(esc);
  lit = ctrl != '\0'
            ? ctrl
            : (kPunct.find(esc) != std::string_view::npos ? esc : '\0');
  is_lit = true;
  return lit != '\0';
}

CharSet ConsumeEscapeCharSet(std::string_view pat, size_t& pos,
                             bool in_char_class) noexcept {
  const size_t n = pat.size();
  if (pos + 1 >= n) {
    pos = n;
    return {};
  }
  const char nx = pat[pos + 1];
  CharSet set;
  if (nx == 'x' || nx == 'u') {
    const size_t cnt = (nx == 'x') ? 2 : 4;
    unsigned int val = 0;
    if (pos + 2 + cnt <= n) {
      const char* s = pat.data() + pos + 2;
      const auto [ptr, ec] = std::from_chars(s, s + cnt, val, 16);
      if (ec == std::errc() && ptr == s + cnt) {
        val < 256 ? set.set(val) : set.set();
        pos += 2 + cnt;
        return set;
      }
    }
  }
  if (nx == 'c' && pos + 2 < n && IsAsciiAlpha(pat[pos + 2])) {
    set.set(UByte(pat[pos + 2]) % 32);
    pos += 3;
    return set;
  }
  if (nx == '0' || (in_char_class && nx == 'b')) {
    set.set(nx == '0' ? 0 : UByte('\b'));
    pos += 2;
    return set;
  }
  pos += 2;
  return EscapeCharSet(nx);
}

size_t FindPosixBracketEnd(std::string_view pat, size_t i) noexcept {
  if (i + 3 >= pat.size() || pat[i] != '[' ||
      (pat[i + 1] != ':' && pat[i + 1] != '.' && pat[i + 1] != '=')) {
    return std::string_view::npos;
  }
  for (size_t j = i + 2; j + 1 < pat.size(); ++j) {
    if (pat[j] == pat[i + 1] && pat[j + 1] == ']') {
      return j + 1;
    }
  }
  return std::string_view::npos;
}

CharSet PosixClassSet(std::string_view raw_name) {
  const std::string lower = AsciiToLower(raw_name);
  const std::string_view n = lower;
  for (std::string_view k : {"digit", "d", "word", "w", "space", "s"}) {
    if (n == k) {
      return EscapeCharSet(k[0]);
    }
  }
  CharSet s;
  if (n == "lower" || n == "alpha" || n == "alnum") {
    AddRange(s, 'a', 'z');
  }
  if (n == "upper" || n == "alpha" || n == "alnum") {
    AddRange(s, 'A', 'Z');
  }
  if (n == "alnum" || n == "xdigit") {
    AddRange(s, '0', '9');
  }
  if (n == "xdigit") {
    AddRange(s, 'a', 'f');
    AddRange(s, 'A', 'F');
  } else if (n == "blank") {
    s.set(' ');
    s.set('\t');
  } else if (n == "cntrl") {
    AddRange(s, 0, 31);
    s.set(127);
  } else if (n == "print" || n == "graph") {
    AddRange(s, n == "print" ? 32 : 33, 126);
  } else if (n == "punct") {
    for (const auto [lo, hi] : std::array<std::pair<unsigned, unsigned>, 4>{
             {{33, 47}, {58, 64}, {91, 96}, {123, 126}}}) {
      AddRange(s, lo, hi);
    }
  } else if (s.none()) {
    s.set();
  }
  return s;
}

enum class CharClassMode : uint8_t { kFull, kFastAscii, kSimplePrefix };

bool ReadClassUnit(std::string_view pat, size_t& pos, CharClassMode mode,
                   bool& single, uint8_t& val, CharSet* into) {
  if (pos >= pat.size() ||
      (mode == CharClassMode::kFastAscii && UByte(pat[pos]) >= 128U)) {
    return false;
  }
  if (pat[pos] == '[') {
    if (mode == CharClassMode::kSimplePrefix ||
        (mode == CharClassMode::kFastAscii && pos + 1 < pat.size() &&
         std::string_view(":.=").find(pat[pos + 1]) !=
             std::string_view::npos)) {
      return false;
    }
    if (const size_t pe = mode == CharClassMode::kFull
                              ? FindPosixBracketEnd(pat, pos)
                              : std::string_view::npos;
        pe != std::string_view::npos) {
      if (into != nullptr) {
        if (pat[pos + 1] == ':') {
          *into |= PosixClassSet(pat.substr(pos + 2, pe - pos - 3));
        } else if (pos + 2 < pe - 1) {
          into->set(UByte(pat[pos + 2]));
        }
      }
      pos = pe + 1;
      single = false;
      return true;
    }
  }
  if (pat[pos] != '\\') {
    single = true;
    val = UByte(pat[pos++]);
    return true;
  }
  if (mode == CharClassMode::kFull) {
    const CharSet esc = ConsumeEscapeCharSet(pat, pos, true);
    if (esc.count() == 1) {
      size_t b = 0;
      while (!esc.test(b)) {
        ++b;
      }
      single = true;
      val = static_cast<uint8_t>(b);
      return true;
    }
    if (into != nullptr) {
      *into |= esc;
    }
    single = false;
    return true;
  }
  if (++pos >= pat.size()) {
    return false;
  }
  const char esc = pat[pos++];
  if (mode == CharClassMode::kSimplePrefix) {
    single = !IsAsciiAlnum(esc);
    val = UByte(esc);
    return single;
  }
  char lit = 0;
  CharSet ecs;
  if (!DecodeFastAsciiEscape(esc, lit, ecs, single) ||
      (!single && into == nullptr)) {
    return false;
  }
  single ? (void)(val = UByte(lit)) : (void)(*into |= ecs);
  return true;
}

bool ParseBracketCharClass(std::string_view pat, size_t& pos,
                           CharClassMode mode, bool icase, CharSet& out) {
  out.reset();
  ++pos;
  const bool neg = (pos < pat.size() && pat[pos] == '^');
  if (neg) {
    ++pos;
  }
  if (mode == CharClassMode::kSimplePrefix &&
      (pos >= pat.size() || pat[pos] == ']')) {
    return false;
  }
  while (pos < pat.size() && pat[pos] != ']') {
    bool single = false;
    uint8_t lo = 0;
    if (!ReadClassUnit(pat, pos, mode, single, lo, &out)) {
      if (mode == CharClassMode::kFull) {
        break;
      }
      return false;
    }
    if (!single) {
      if (mode != CharClassMode::kFull && pos + 1 < pat.size() &&
          pat[pos] == '-' && pat[pos + 1] != ']') {
        return false;
      }
      continue;
    }
    if (pos + 1 < pat.size() && pat[pos] == '-' && pat[pos + 1] != ']') {
      const size_t saved = pos++;
      bool end_single = false;
      uint8_t hi = 0;
      if (ReadClassUnit(pat, pos, mode, end_single, hi, nullptr) &&
          end_single && lo <= hi) {
        AddRange(out, lo, hi, icase);
        continue;
      }
      if (mode != CharClassMode::kFull) {
        return false;
      }
      pos = saved;
    }
    AddRange(out, lo, lo, icase);
  }
  if (pos >= pat.size() || pat[pos] != ']') {
    return mode == CharClassMode::kFull;
  }
  ++pos;
  if (neg) {
    out.flip();
  }
  return mode != CharClassMode::kSimplePrefix || out.any();
}

struct Re2FlagState {
  bool ignore_case = false, dotall = false, multiline = false, ungreedy = false;
};

bool IsRe2FlagChar(char c) noexcept {
  return c == 'i' || c == 's' || c == 'm' || c == 'U';
}

bool TryParseRe2FlagHeader(std::string_view pat, size_t pos,
                           Re2FlagState* state, bool* scoped, size_t* end_pos) {
  Re2FlagState next = *state;
  bool clearing = false, saw_flag = false, saw_minus = false;
  for (size_t i = pos; i < pat.size(); ++i) {
    const char c = pat[i];
    if (c == '-' && !clearing) {
      clearing = true;
    } else if (IsRe2FlagChar(c)) {
      (c == 'i'   ? next.ignore_case
       : c == 's' ? next.dotall
       : c == 'm' ? next.multiline
                  : next.ungreedy) = !clearing;
      saw_flag = true;
      saw_minus |= clearing;
    } else if ((c == ')' || c == ':') && saw_flag && (!clearing || saw_minus)) {
      *state = next;
      *scoped = (c == ':');
      *end_pos = i;
      return true;
    } else {
      return false;
    }
  }
  return false;
}

bool TryParseBrace(std::string_view pat, size_t& pos, int& lo_out, int& hi_out,
                   int max_value, bool strict,
                   bool* has_comma = nullptr) noexcept {
  if (pos >= pat.size() || pat[pos] != '{') {
    return false;
  }
  const char* p = pat.data() + pos + 1;
  const char* const end = pat.data() + pat.size();
  auto scan_digits = [&](int& out) -> bool {
    const char* s = p;
    uint64_t val = 0;
    while (p < end && *p >= '0' && *p <= '9') {
      if (std::cmp_less_equal(val, max_value)) {
        val = (val * 10) + static_cast<uint64_t>(*p - '0');
      }
      ++p;
    }
    if (p == s || (strict && std::cmp_greater(val, max_value))) {
      return false;
    }
    out = static_cast<int>(std::min<uint64_t>(val, max_value));
    return true;
  };
  int lo = 0;
  if (!scan_digits(lo)) {
    return false;
  }
  int hi = lo;
  bool comma = false;
  if (p < end && *p == ',') {
    comma = true;
    ++p;
    if (p < end && *p == '}') {
      hi = -1;
    } else if (!scan_digits(hi)) {
      return false;
    }
  }
  if (p >= end || *p != '}' || (strict && hi != -1 && hi < lo)) {
    return false;
  }
  pos = static_cast<size_t>(p - pat.data()) + 1;
  lo_out = lo;
  hi_out = hi;
  if (has_comma != nullptr) {
    *has_comma = comma;
  }
  return true;
}

bool TryConsumeRegexQuantifier(std::string_view pat, size_t& pos, int max_brace,
                               int& lo, int& hi, bool& saw_brace) noexcept {
  if (pos >= pat.size()) {
    return false;
  }
  const char q = pat[pos];
  saw_brace = (q == '{');
  if (q == '*' || q == '+' || q == '?') {
    ++pos;
    lo = (q == '+') ? 1 : 0;
    hi = (q == '?') ? 1 : -1;
  } else if (!saw_brace || !TryParseBrace(pat, pos, lo, hi, max_brace, true)) {
    return false;
  }
  if (pos < pat.size() && pat[pos] == '?') {
    ++pos;
  }
  return true;
}

bool ConsumeSimpleGroupOpen(std::string_view pat, size_t& pos,
                            bool& non_cap) noexcept {
  if (pos + 1 < pat.size() && pat[pos + 1] == '?') {
    if (pos + 2 >= pat.size() || pat[pos + 2] != ':') {
      return false;
    }
    non_cap = true;
    pos += 3;
    return true;
  }
  non_cap = false;
  ++pos;
  return true;
}

constexpr std::string_view kUtf8DotNoNl =
    R"((?:[\x00-\x09\x0B\x0C\x0E-\x7F]|[\xC2-\xDF][\x80-\xBF]|[\xE0\xE1\xE3-\xEF][\x80-\xBF]{2}|\xE2[\x81-\xBF][\x80-\xBF]|\xE2\x80[\x80-\xA7\xAA-\xBF]|[\xF0-\xF4][\x80-\xBF]{3}))";

struct RewritePiece {
  bool is_capture = false;
  uint8_t capture_index = 0;
  std::string literal{};
};

class LinearPrefixVM {
 public:
  enum class Kind : uint8_t { kLit, kClass, kCapStart, kCapEnd };
  struct Step {
    Kind kind = Kind::kLit;
    uint8_t min_rep = 1, max_rep = 1;  // max_rep == 255 => unbounded
    int excluded_byte = -1;
    uint8_t capture_id = 0;
    std::string literal{};
    CharSet charset{};
  };

  static std::optional<LinearPrefixVM> TryCompile(std::string_view pattern,
                                                  size_t expected_marks) {
    if (pattern.size() < 2 || pattern.front() != '^' || !IsAllAscii(pattern) ||
        pattern.find("[:") != std::string_view::npos) {
      return std::nullopt;
    }
    LinearPrefixVM vm;
    Parser p{.pat = pattern, .pos = 1};
    if (!p.ParseSeq(false, vm.steps_, 0) || !p.saw_end_anchor ||
        p.pos != pattern.size() ||
        std::cmp_not_equal(p.next_capture - 1, expected_marks) ||
        p.opt_count > 6 || vm.steps_.size() > 32) {
      return std::nullopt;
    }
    vm.tail_mode_ = p.tail_mode;
    for (size_t i = 0; i < vm.steps_.size(); ++i) {
      const Step& s = vm.steps_[i];
      if (s.kind != Kind::kClass || s.max_rep != 255) {
        continue;
      }
      CharSet follow;
      for (size_t j = i + 1; j < vm.steps_.size(); ++j) {
        const Step& nx = vm.steps_[j];
        if (nx.kind == Kind::kCapStart || nx.kind == Kind::kCapEnd) {
          continue;
        }
        nx.kind == Kind::kLit ? (void)follow.set(UByte(nx.literal.front()))
                              : (void)(follow |= nx.charset);
        if (nx.min_rep > 0) {
          break;
        }
      }
      if ((s.charset & follow).any()) {
        return std::nullopt;
      }
    }
    std::array<std::string_view, 10> empty_caps{};
    return vm.Match("", empty_caps, true) ? std::nullopt
                                          : std::optional<LinearPrefixVM>(vm);
  }

  [[nodiscard]] bool HasNoLineTermTail() const noexcept {
    return tail_mode_ == TailMode::kNoLineTerm;
  }

  bool Match(std::string_view input, std::array<std::string_view, 10>& captures,
             bool byte_or_ascii_tail) const noexcept {
    captures.fill("");
    std::array<size_t, 10> cap_starts{};
    if (!ExecuteFrom(0, 0, input, byte_or_ascii_tail, cap_starts, captures)) {
      return false;
    }
    captures[0] = input;
    return true;
  }

 private:
  enum class TailMode : uint8_t { kExact, kAny, kNoLineTerm };

  struct Parser {
    std::string_view pat;
    size_t pos = 0, opt_count = 0, depth = 0;
    uint8_t next_capture = 1;
    bool saw_end_anchor = false;
    TailMode tail_mode = TailMode::kExact;

    static bool IsQuant(char c) noexcept {
      return std::string_view("?*+{}").find(c) != std::string_view::npos;
    }
    bool ConsumeQuant(char& out_q) noexcept {
      out_q = (pos < pat.size() &&
               (pat[pos] == '+' || pat[pos] == '*' || pat[pos] == '?'))
                  ? pat[pos++]
                  : '\0';
      return pos >= pat.size() || !IsQuant(pat[pos]);
    }
    void PushClass(std::vector<Step>& steps, const CharSet& cs, char q) {
      int excluded = -1;
      if (cs.count() == 255) {
        while (cs.test(static_cast<size_t>(++excluded))) {
        }
      }
      opt_count += (q == '?') ? 1 : 0;
      const uint8_t mn = (q == '?' || q == '*') ? 0 : 1;
      const uint8_t mx = (q == '+' || q == '*') ? 255 : 1;
      steps.push_back({Kind::kClass, mn, mx, excluded, 0, {}, cs});
    }
    bool ParseSeq(bool end_on_rparen, std::vector<Step>& steps,
                  size_t merge_floor) {
      if (depth > 64) {
        return false;
      }
      const size_t n = pat.size();
      while (pos < n) {
        const char c = pat[pos];
        if (end_on_rparen && c == ')') {
          return true;
        }
        if (c == '$' ||
            (!end_on_rparen && pos + 8 == n &&
             pat.substr(pos, 8) == R"([\s\S]*$)") ||
            (!end_on_rparen && pos + 3 == n && pat.substr(pos, 3) == ".*$")) {
          if (end_on_rparen || (c == '$' && pos + 1 != n)) {
            return false;
          }
          tail_mode = (c == '$')
                          ? TailMode::kExact
                          : (c == '.' ? TailMode::kNoLineTerm : TailMode::kAny);
          saw_end_anchor = true;
          pos = n;
          return true;
        }
        if (c == '(') {
          bool non_cap = false;
          if (!ConsumeSimpleGroupOpen(pat, pos, non_cap) ||
              (!non_cap && next_capture > 9)) {
            return false;
          }
          const uint8_t cap_id = non_cap ? 0 : next_capture++;
          if (!non_cap) {
            steps.push_back({Kind::kCapStart, 1, 1, -1, cap_id, {}, {}});
          }
          const size_t base = steps.size();
          ++depth;
          const bool ok = ParseSeq(true, steps, base);
          --depth;
          char q = '\0';
          if (!ok || pos >= n || pat[pos] != ')') {
            return false;
          }
          ++pos;
          if (!ConsumeQuant(q) || (!non_cap && q != '\0') ||
              (non_cap && q != '\0' && q != '?')) {
            return false;
          }
          if (!non_cap) {
            steps.push_back({Kind::kCapEnd, 1, 1, -1, cap_id, {}, {}});
          } else if (q == '?') {
            if (steps.size() != base + 1 || steps.back().kind != Kind::kLit ||
                steps.back().min_rep == 0 || steps.back().literal.empty()) {
              return false;
            }
            steps.back().min_rep = 0;
            ++opt_count;
          }
          continue;
        }
        CharSet cs;
        char q = '\0';
        if (c == '[') {
          if (!ParseBracketCharClass(pat, pos, CharClassMode::kSimplePrefix,
                                     false, cs) ||
              !ConsumeQuant(q)) {
            return false;
          }
          PushClass(steps, cs, q);
          continue;
        }
        if (c == '.' || c == '^' || c == '|' || c == ')' || c == ']' ||
            IsQuant(c) ||
            (c == '\\' && (pos + 1 >= n || IsAsciiAlnum(pat[pos + 1])))) {
          return false;
        }
        const char lit = pat[c == '\\' ? ++pos : pos];
        ++pos;
        if (!ConsumeQuant(q)) {
          return false;
        }
        if (steps.size() > merge_floor && steps.back().kind == Kind::kLit &&
            steps.back().min_rep == 1 && q == '\0') {
          steps.back().literal.push_back(lit);
        } else if (q == '+' || q == '*') {
          cs.set(UByte(lit));
          PushClass(steps, cs, q);
        } else {
          steps.push_back(
              {Kind::kLit, uint8_t(q == '?' ? 0 : 1), 1, -1, 0, {lit}, {}});
          opt_count += (q == '?') ? 1 : 0;
        }
      }
      return !end_on_rparen;
    }
  };

  bool ExecuteFrom(size_t step_idx, size_t pos, std::string_view input,
                   bool byte_or_ascii_tail, std::array<size_t, 10>& cap_starts,
                   std::array<std::string_view, 10>& captures) const noexcept {
    const size_t n = input.size();
    for (; step_idx < steps_.size(); ++step_idx) {
      const Step& s = steps_[step_idx];
      if (s.kind == Kind::kClass && s.max_rep == 255) {
        size_t end_pos = pos;
        if (pos < n) {
          if (s.excluded_byte >= 0) {
            const void* f =
                std::memchr(input.data() + pos, s.excluded_byte, n - pos);
            end_pos = f != nullptr
                          ? static_cast<size_t>(static_cast<const char*>(f) -
                                                input.data())
                          : n;
          } else {
            while (end_pos < n && s.charset.test(UByte(input[end_pos]))) {
              ++end_pos;
            }
          }
        }
        if (end_pos - pos < s.min_rep) {
          return false;
        }
        pos = end_pos;
      } else if (s.kind == Kind::kLit || s.kind == Kind::kClass) {
        const size_t m = s.kind == Kind::kLit ? s.literal.size() : 1;
        const bool ok =
            n - pos >= m &&
            (s.kind == Kind::kLit
                 ? std::memcmp(input.data() + pos, s.literal.data(), m) == 0
                 : s.charset.test(UByte(input[pos])));
        if (s.min_rep == 1) {
          if (!ok) {
            return false;
          }
          pos += m;
        } else if (ok) {
          const auto ss = cap_starts;
          const auto sc = captures;
          if (ExecuteFrom(step_idx + 1, pos + m, input, byte_or_ascii_tail,
                          cap_starts, captures)) {
            return true;
          }
          cap_starts = ss;
          captures = sc;
        }
      } else if (s.kind == Kind::kCapStart) {
        if (s.capture_id >= cap_starts.size()) {
          return false;
        }
        cap_starts[s.capture_id] = pos;
      } else {
        if (s.capture_id >= cap_starts.size() ||
            cap_starts[s.capture_id] > pos || pos > n) {
          return false;
        }
        captures[s.capture_id] = input.substr(cap_starts[s.capture_id],
                                              pos - cap_starts[s.capture_id]);
      }
    }
    if (tail_mode_ == TailMode::kAny) {
      return true;
    }
    if (tail_mode_ == TailMode::kExact) {
      return pos == n;
    }
    const std::string_view tail = input.substr(pos);
    if (tail.find_first_of("\r\n") != std::string_view::npos) {
      return false;
    }
    if (byte_or_ascii_tail) {
      return true;
    }
    // Caller validated the full input as UTF-8, so a suffix matches UTF-8 dot*
    // iff it begins on a non-continuation byte and avoids U+2028 / U+2029.
    if (!tail.empty() && (UByte(tail.front()) & 0xC0U) == 0x80U) {
      return false;
    }
    return tail.find("\xE2\x80\xA8") == std::string_view::npos &&
           tail.find("\xE2\x80\xA9") == std::string_view::npos;
  }

  std::vector<Step> steps_;
  TailMode tail_mode_ = TailMode::kExact;
};

#ifdef TINYLAMB_HAVE_RE2
constexpr size_t kRe2MaxMemBytes = size_t{64} << 10;

bool IsAsciiPrintablePunct(char c) noexcept {
  return !IsAsciiAlnum(c) && UByte(c) >= 0x21U && UByte(c) <= 0x7EU;
}

absl::string_view ToAbslView(std::string_view sv) noexcept {
  return sv.empty() ? absl::string_view("", 0)
                    : absl::string_view(sv.data(), sv.size());
}

bool IsStandardPosixClass(std::string_view cls) noexcept {
  constexpr std::array<std::string_view, 12> kClasses = {
      "alnum", "alpha", "blank", "cntrl", "digit", "graph",
      "lower", "print", "punct", "space", "upper", "xdigit"};
  return std::ranges::find(kClasses, cls) != kClasses.end();
}

bool IsRe2QuantStart(char c) noexcept {
  return c == '*' || c == '+' || c == '?' || c == '{';
}

bool AtomMayBeEmpty(std::string_view pat, size_t next_pos) noexcept {
  if (next_pos >= pat.size()) {
    return false;
  }
  const char q = pat[next_pos];
  return q == '?' || q == '*' ||
         (q == '{' && (next_pos + 1 >= pat.size() || pat[next_pos + 1] == '0'));
}

bool AtomMayRepeat(std::string_view pat, size_t next_pos) noexcept {
  if (next_pos >= pat.size()) {
    return false;
  }
  const char q = pat[next_pos];
  return q == '+' || q == '*' || q == '{';
}

bool IsGreedyUnboundedQuant(std::string_view pat, size_t next_pos,
                            bool ungreedy) noexcept {
  if (ungreedy || next_pos >= pat.size()) {
    return false;
  }
  const char q = pat[next_pos];
  if (q != '+' && q != '*') {
    return false;
  }
  return next_pos + 1 >= pat.size() || pat[next_pos + 1] != '?';
}

struct TranslatedRe2Pattern {
  std::string pattern;
  bool require_ascii_input = false;
  bool require_valid_utf8_input = false;
  bool has_word_boundary = false;
  bool has_multiline = false;
};

// Translates an ECMAScript-plus-RE2-inline-flag pattern into an RE2 pattern
// with identical match semantics, returning std::nullopt for constructs where
// RE2 differs or fails closed (backreferences, lookarounds, `[]`/`[^]`,
// unknown escapes, scoped multiline).
std::optional<TranslatedRe2Pattern> TranslatePatternForRe2(
    std::string_view pattern, bool byte_mode) {
  struct GroupFrame {
    Re2FlagState flags{};
    bool entry_mid_utf8 = false;
    bool cur_mid_utf8 = false;
    bool exit_mid_utf8 = false;
    bool any_negated = false;
  };
  constexpr size_t kMaxDepth = 64;
  std::vector<GroupFrame> stack(1);
  TranslatedRe2Pattern translated;
  std::string& out = translated.pattern;
  out.reserve(pattern.size());

  const size_t n = pattern.size();
  bool in_class = false;
  bool class_negated = false;
  bool seen_anchor = false;
  size_t class_body_start = 0;

  auto record_negated_byte_atom = [&](size_t next_pos) {
    if (byte_mode) {
      return;
    }
    GroupFrame& top = stack.back();
    translated.require_valid_utf8_input = true;
    top.any_negated = true;
    if (!IsGreedyUnboundedQuant(pattern, next_pos, top.flags.ungreedy) ||
        top.cur_mid_utf8) {
      translated.require_ascii_input = true;
    }
    top.cur_mid_utf8 = true;
  };

  auto record_aligned_atom = [&](size_t next_pos) {
    if (!byte_mode && !AtomMayBeEmpty(pattern, next_pos)) {
      stack.back().cur_mid_utf8 = false;
    }
  };

  for (size_t i = 0; i < n; ++i) {
    GroupFrame& top = stack.back();
    const char c = pattern[i];
    if (in_class) {
      if (c == ']') {
        in_class = false;
        out.push_back(']');
        if (class_negated) {
          record_negated_byte_atom(i + 1);
        } else {
          record_aligned_atom(i + 1);
        }
        continue;
      }
      if (c == '[' && i + 1 < n &&
          (pattern[i + 1] == ':' || pattern[i + 1] == '.' ||
           pattern[i + 1] == '=')) {
        if (pattern[i + 1] != ':') {
          return std::nullopt;
        }
        const size_t pe = FindPosixBracketEnd(pattern, i);
        if (pe == std::string_view::npos) {
          return std::nullopt;
        }
        const std::string_view cls = pattern.substr(i + 2, pe - i - 3);
        const bool dash_before = i > class_body_start && pattern[i - 1] == '-';
        const bool dash_after = pe + 1 < n && pattern[pe + 1] == '-' &&
                                (pe + 2 >= n || pattern[pe + 2] != ']');
        if (!IsStandardPosixClass(cls) || dash_before || dash_after ||
            (top.flags.ignore_case && (cls == "lower" || cls == "upper"))) {
          return std::nullopt;
        }
        out.append(pattern.substr(i, pe - i + 1));
        i = pe;
        continue;
      }
      if (c == '\\') {
        if (i + 1 >= n) {
          return std::nullopt;
        }
        const char esc = pattern[i + 1];
        const bool dash_before = i > class_body_start && pattern[i - 1] == '-';
        const bool dash_after = i + 2 < n && pattern[i + 2] == '-' &&
                                (i + 3 >= n || pattern[i + 3] != ']');
        if (esc == 'd' || esc == 'w' || esc == 's') {
          if (dash_before || dash_after) {
            return std::nullopt;
          }
          out += (esc == 'd')   ? "0-9"
                 : (esc == 'w') ? "0-9A-Za-z_"
                                : R"( \t\n\v\f\r)";
          ++i;
          continue;
        }
        if (esc == 'n' || esc == 't' || esc == 'r' || esc == 'f' ||
            esc == 'v' || IsAsciiPrintablePunct(esc)) {
          if (top.flags.ignore_case && (dash_before || dash_after)) {
            return std::nullopt;
          }
          out.append({'\\', esc});
          ++i;
          continue;
        }
        return std::nullopt;
      }
      if (UByte(c) >= 128U) {
        if (!byte_mode) {
          return std::nullopt;
        }
        out.push_back(c);
        continue;
      }
      if (top.flags.ignore_case && IsAsciiAlpha(c)) {
        translated.require_ascii_input = true;
      }
      out.push_back(c);
      continue;
    }

    if (pattern.substr(i, 6) == R"([\s\S])" ||
        pattern.substr(i, 6) == R"([\S\s])") {
      out += "(?s:.)";
      record_negated_byte_atom(i + 6);
      i += 5;
      continue;
    }
    if (c == '[') {
      const bool neg = (i + 1 < n && pattern[i + 1] == '^');
      const size_t first = neg ? i + 2 : i + 1;
      if (first >= n || pattern[first] == ']') {
        return std::nullopt;
      }
      in_class = true;
      class_negated = neg;
      class_body_start = first;
      if (top.flags.ignore_case) {
        translated.require_ascii_input = true;
      }
      out.push_back('[');
      if (neg) {
        out.push_back('^');
        ++i;
      }
      continue;
    }
    if (c == '(') {
      if (i + 1 < n && pattern[i + 1] == '?') {
        if (i + 2 < n && pattern[i + 2] == ':') {
          if (top.flags.ungreedy || stack.size() >= kMaxDepth) {
            return std::nullopt;
          }
          const GroupFrame cur = top;
          stack.push_back(
              {cur.flags, cur.cur_mid_utf8, cur.cur_mid_utf8, false, false});
          out += "(?:";
          i += 2;
          continue;
        }
        Re2FlagState next = top.flags;
        bool scoped = false;
        size_t end_pos = 0;
        if (!TryParseRe2FlagHeader(pattern, i + 2, &next, &scoped, &end_pos)) {
          return std::nullopt;
        }
        if (next.multiline != top.flags.multiline &&
            (scoped || stack.size() != 1 || !next.multiline || seen_anchor)) {
          return std::nullopt;
        }
        if (next.ignore_case) {
          translated.require_ascii_input = true;
        }
        if (next.multiline) {
          translated.has_multiline = true;
        }
        if (scoped) {
          if (stack.size() >= kMaxDepth) {
            return std::nullopt;
          }
          const bool mid = top.cur_mid_utf8;
          stack.push_back({next, mid, mid, false, false});
        } else {
          top.flags = next;
        }
        out.append(pattern.substr(i, end_pos - i + 1));
        i = end_pos;
        continue;
      }
      if (stack.size() >= kMaxDepth) {
        return std::nullopt;
      }
      const GroupFrame cur = top;
      stack.push_back(
          {cur.flags, cur.cur_mid_utf8, cur.cur_mid_utf8, false, false});
      out.push_back('(');
      continue;
    }
    if (c == ')') {
      if (stack.size() <= 1) {
        return std::nullopt;
      }
      const GroupFrame finished = stack.back();
      stack.pop_back();
      GroupFrame& parent = stack.back();
      const bool branch_exit = finished.exit_mid_utf8 || finished.cur_mid_utf8;
      parent.any_negated = parent.any_negated || finished.any_negated;
      if (!byte_mode) {
        parent.cur_mid_utf8 = AtomMayBeEmpty(pattern, i + 1)
                                  ? (branch_exit || finished.entry_mid_utf8)
                                  : branch_exit;
        if (finished.any_negated && AtomMayRepeat(pattern, i + 1)) {
          translated.require_ascii_input = true;
        }
      }
      out.push_back(')');
      continue;
    }
    if (c == '|') {
      top.exit_mid_utf8 = top.exit_mid_utf8 || top.cur_mid_utf8;
      top.cur_mid_utf8 = top.entry_mid_utf8;
      out.push_back('|');
      continue;
    }
    if (c == '.') {
      if (top.flags.dotall) {
        out.push_back('.');
        if (!byte_mode) {
          translated.require_valid_utf8_input = true;
        }
      } else if (byte_mode) {
        out += R"([^\r\n])";
      } else {
        out += R"([^\r\n\x{2028}\x{2029}])";
        translated.require_valid_utf8_input = true;
      }
      record_aligned_atom(i + 1);
      continue;
    }
    if (c == '^' || c == '$') {
      if (i + 1 < n && IsRe2QuantStart(pattern[i + 1])) {
        return std::nullopt;
      }
      seen_anchor = true;
      out.push_back(c);
      continue;
    }
    if (c == '{') {
      size_t tmp = i;
      int lo = 0, hi = 0;
      if (!TryParseBrace(pattern, tmp, lo, hi, 1000, true)) {
        return std::nullopt;
      }
      out.append(pattern.substr(i, tmp - i));
      i = tmp - 1;
      continue;
    }
    if (c == '\\') {
      if (i + 1 >= n) {
        return std::nullopt;
      }
      const char esc = pattern[++i];
      if (esc == 'd' || esc == 'w' || esc == 's') {
        out += (esc == 'd')   ? "[0-9]"
               : (esc == 'w') ? "[0-9A-Za-z_]"
                              : R"([ \t\n\v\f\r])";
        record_aligned_atom(i + 1);
      } else if (esc == 'D' || esc == 'W' || esc == 'S') {
        out += (esc == 'D')   ? "[^0-9]"
               : (esc == 'W') ? "[^0-9A-Za-z_]"
                              : R"([^ \t\n\v\f\r])";
        record_negated_byte_atom(i + 1);
      } else if (esc == 'b' || esc == 'B') {
        if (i + 1 < n && IsRe2QuantStart(pattern[i + 1])) {
          return std::nullopt;
        }
        if (esc == 'b') {
          translated.has_word_boundary = true;
        } else if (!byte_mode) {
          // Byte-oriented std::regex treats non-ASCII UTF-8 bytes as \W, so \B
          // can succeed between continuation bytes of one code point.
          translated.require_ascii_input = true;
        }
        out.append({'\\', esc});
      } else if (esc == 'n' || esc == 't' || esc == 'r' || esc == 'f' ||
                 esc == 'v' || IsAsciiPrintablePunct(esc)) {
        out.append({'\\', esc});
        record_aligned_atom(i + 1);
      } else {
        return std::nullopt;
      }
      continue;
    }
    if (UByte(c) >= 128U) {
      if (byte_mode) {
        if (top.flags.ignore_case) {
          translated.require_ascii_input = true;
        }
        out.push_back(c);
        continue;
      }
      if (top.flags.ignore_case) {
        return std::nullopt;
      }
      const size_t seq_len = Utf8SequenceLength(UByte(c));
      if (seq_len < 2 || i + seq_len > n ||
          !IsValidUtf8Text(pattern.substr(i, seq_len)) ||
          (i + seq_len < n && IsRe2QuantStart(pattern[i + seq_len]))) {
        return std::nullopt;
      }
      out.append(pattern.substr(i, seq_len));
      top.cur_mid_utf8 = false;
      i += seq_len - 1;
      continue;
    }
    if (top.flags.ignore_case && IsAsciiAlpha(c)) {
      translated.require_ascii_input = true;
    }
    out.push_back(c);
    if (!IsRe2QuantStart(c)) {
      record_aligned_atom(i + 1);
    }
  }
  if (in_class || stack.size() != 1) {
    return std::nullopt;
  }
  return translated;
}

struct CompiledRe2 {
  std::shared_ptr<const RE2> engine;
  size_t mark_count = 0;
  bool require_ascii_input = false;
  bool require_valid_utf8_input = false;
  bool can_match_empty = false;
  bool has_multiline = false;
};

// Bounded weak-pointer intern table so worker threads share compiled RE2
// objects without keeping strong references past per-thread LRU eviction or
// holding a mutex while compiling.
std::shared_ptr<const RE2> GetOrCompileSharedRe2(std::string_view translated,
                                                 bool byte_mode) {
  struct InternEntry {
    std::string pattern;
    bool byte_mode = false;
    std::weak_ptr<const RE2> weak;
  };
  struct InternTable {
    std::mutex mu;
    std::vector<InternEntry> entries;
  };
  constexpr size_t kMaxInternEntries = 256;
  static auto* table =
      new InternTable();  // NOLINT(cppcoreguidelines-owning-memory)
  constexpr size_t kMaxInternKeyBytes = 4096;
  if (translated.size() <= kMaxInternKeyBytes) {
    std::scoped_lock lock(table->mu);
    for (const InternEntry& entry : table->entries) {
      if (entry.byte_mode == byte_mode && entry.pattern == translated) {
        if (auto shared = entry.weak.lock()) {
          return shared;
        }
      }
    }
  }
  RE2::Options opts;
  opts.set_encoding(byte_mode ? RE2::Options::EncodingLatin1
                              : RE2::Options::EncodingUTF8);
  opts.set_log_errors(false);
  opts.set_max_mem(static_cast<int64_t>(kRe2MaxMemBytes));
  auto compiled = std::make_shared<RE2>(ToAbslView(translated), opts);
  if (!compiled->ok()) {
    return nullptr;
  }
  if (translated.size() <= kMaxInternKeyBytes) {
    std::scoped_lock lock(table->mu);
    std::erase_if(table->entries,
                  [](const InternEntry& e) { return e.weak.expired(); });
    for (const InternEntry& entry : table->entries) {
      if (entry.byte_mode == byte_mode && entry.pattern == translated) {
        if (auto shared = entry.weak.lock()) {
          return shared;
        }
      }
    }
    if (table->entries.size() < kMaxInternEntries) {
      table->entries.push_back({.pattern = std::string(translated),
                                .byte_mode = byte_mode,
                                .weak = compiled});
    }
  }
  return compiled;
}

CompiledRe2 TryCompileRe2(std::string_view pattern, bool byte_mode) {
  const auto translated = TranslatePatternForRe2(pattern, byte_mode);
  if (!translated.has_value()) {
    return {};
  }
  auto engine = GetOrCompileSharedRe2(translated->pattern, byte_mode);
  if (engine == nullptr) {
    return {};
  }
  const int nc = engine->NumberOfCapturingGroups();
  if (nc < 0) {
    return {};
  }
  // Only `\b` can match an empty slice inside a non-empty string without also
  // matching "" under the allowed RE2 subset.
  const bool empty = translated->has_word_boundary ||
                     engine->Match(absl::string_view("", 0), 0, 0,
                                   RE2::ANCHOR_BOTH, nullptr, 0);
  return {.engine = std::move(engine),
          .mark_count = static_cast<size_t>(nc),
          .require_ascii_input = translated->require_ascii_input,
          .require_valid_utf8_input = translated->require_valid_utf8_input,
          .can_match_empty = empty,
          .has_multiline = translated->has_multiline};
}

bool Re2CanRunOnInput(const CompiledRe2& re2, std::string_view input,
                      bool byte_mode) {
  if (re2.has_multiline && input.find('\r') != std::string_view::npos) {
    return false;
  }
  if (!re2.require_ascii_input && !re2.require_valid_utf8_input) {
    return true;
  }
  if (IsAllAscii(input)) {
    return true;
  }
  return !re2.require_ascii_input && !byte_mode && IsValidUtf8Text(input);
}

StatusOr<std::optional<absl::string_view>> Re2FindNthMatch(
    const RE2& re, absl::string_view text, size_t startpos, int64_t occurrence,
    size_t group) {
  std::array<absl::string_view, 2> groups{};
  size_t pos = startpos;
  size_t steps = 0;
  for (int64_t rem = occurrence; rem > 0; --rem) {
    if ((steps++ & 1023U) == 0 && IsRegexEvaluationCanceled()) {
      return Status::kQueryCanceled;
    }
    groups.fill({});
    if (pos > text.size() ||
        !re.Match(text, pos, text.size(), RE2::UNANCHORED, groups.data(),
                  static_cast<int>(group + 1))) {
      return std::optional<absl::string_view>{};
    }
    if (rem == 1) {
      return std::optional<absl::string_view>{groups[group]};
    }
    pos =
        static_cast<size_t>(groups[0].data() - text.data()) + groups[0].size();
  }
  return std::optional<absl::string_view>{};
}

bool IsAnchoredSingleMatchPattern(std::string_view pat) {
  if (pat.size() < 2 || pat.front() != '^') {
    return false;
  }
  bool in_class = false, ended_with_anchor = false;
  size_t paren_depth = 0;
  for (size_t i = 1; i < pat.size(); ++i) {
    const char c = pat[i];
    if (c == '\\') {
      if (++i == pat.size()) {
        return false;
      }
    } else if (in_class) {
      if (const size_t pe =
              c == '[' ? FindPosixBracketEnd(pat, i) : std::string_view::npos;
          pe != std::string_view::npos) {
        i = pe;
      } else {
        in_class = (c != ']');
      }
    } else if (c == '[') {
      in_class = true;
    } else if (c == '(') {
      if (i + 1 < pat.size() && pat[i + 1] == '?' &&
          pat.substr(i, 3) != "(?:") {
        return false;
      }
      ++paren_depth;
    } else if (c == ')') {
      if (paren_depth-- == 0) {
        return false;
      }
    } else if ((c == '|' && paren_depth == 0) ||
               (c == '$' && (paren_depth != 0 || i + 1 != pat.size()))) {
      return false;
    } else if (c == '$') {
      ended_with_anchor = true;
    }
  }
  return !in_class && paren_depth == 0 && ended_with_anchor;
}
#endif

StatusOr<const std::regex*> LookupModeRegexRef(
    std::string_view pattern, bool byte_mode,
    std::optional<std::regex>* temporary);

struct ReplacementProgram {
  std::optional<std::regex> compiled;
  std::vector<RewritePiece> rewrite_pieces;
  std::optional<uint8_t> single_capture;
  uint8_t nsubmatch = 1;
  std::optional<LinearPrefixVM> prefix_vm;
#ifdef TINYLAMB_HAVE_RE2
  CompiledRe2 re2;
  bool anchored_both = false;
#endif
};

using Captures = std::array<std::string_view, 10>;

// Enumerate matches deterministically. Capture views always point into `input`.
template <typename Visit>
Status VisitReplacements(const ReplacementProgram& program,
                         std::string_view input, std::string_view pattern,
                         bool byte_mode, Visit visit) {
  Captures captures{};
  if (program.prefix_vm) {
    const bool no_lt = program.prefix_vm->HasNoLineTermTail();
    const bool ascii = no_lt && !byte_mode && IsAllAscii(input);
    if (!no_lt || byte_mode || ascii || IsValidUtf8Text(input)) {
      if (program.prefix_vm->Match(input, captures, byte_mode || ascii)) {
        return visit(0, input.size(), captures);
      }
      return Status::kSuccess;
    }
  }
#ifdef TINYLAMB_HAVE_RE2
  if (program.re2.engine && Re2CanRunOnInput(program.re2, input, byte_mode)) {
    std::array<absl::string_view, 10> groups{};
    const absl::string_view text = ToAbslView(input);
    const auto anchor =
        program.anchored_both ? RE2::ANCHOR_BOTH : RE2::UNANCHORED;
    size_t pos = 0;
    while (pos <= input.size()) {
      if (program.nsubmatch > 1) {
        groups.fill({});
      }
      if (!program.re2.engine->Match(text, pos, text.size(), anchor,
                                     groups.data(),
                                     static_cast<int>(program.nsubmatch))) {
        break;
      }
      const size_t begin = static_cast<size_t>(groups[0].data() - text.data());
      const size_t end = begin + groups[0].size();
      if (begin == end) {
        if (end == input.size()) break;
        pos = end + 1;
        continue;
      }
      for (size_t i = 0; i < program.nsubmatch; ++i) {
        const auto g = groups[i];
        captures[i] = g.empty() ? input.substr(begin, 0)
                                : std::string_view(g.data(), g.size());
      }
      RETURN_IF_FAIL(visit(begin, end, captures));
      if (program.anchored_both) break;
      pos = end;
    }
    return Status::kSuccess;
  }
#endif
  const std::regex* compiled = program.compiled ? &*program.compiled : nullptr;
  std::optional<std::regex> temp_re;
  if (compiled == nullptr) {
    ASSIGN_OR_RETURN(const std::regex*, re,
                     LookupModeRegexRef(pattern, byte_mode, &temp_re));
    compiled = re;
  }
  for (std::cregex_iterator
           it(input.data(), input.data() + input.size(), *compiled),
       end;
       it != end; ++it) {
    for (size_t i = 0; i < program.nsubmatch; ++i) {
      const auto& part = (*it)[i];
      captures[i] =
          std::string_view(part.first, static_cast<size_t>(part.length()));
    }
    const size_t begin = static_cast<size_t>(captures[0].data() - input.data());
    RETURN_IF_FAIL(visit(begin, begin + captures[0].size(), captures));
  }
  return Status::kSuccess;
}

StatusOr<ReplacementProgram> CompileReplacement(std::string_view pattern,
                                                std::string_view replacement,
                                                bool byte_mode) {
  if (RegexPatternHasNestedRepetition(pattern)) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "regular expression has nested repetition: " + std::string(pattern));
  }
  std::optional<std::regex> compiled;
  size_t mark_count = 0;
  bool need_std_regex = true;
#ifdef TINYLAMB_HAVE_RE2
  CompiledRe2 re2 = TryCompileRe2(pattern, byte_mode);
  bool anchored_both = false;
  if (re2.engine != nullptr && !re2.can_match_empty) {
    mark_count = re2.mark_count;
    anchored_both = IsAnchoredSingleMatchPattern(pattern);
    need_std_regex = false;
  } else {
    re2 = {};
  }
#endif
  if (need_std_regex) {
    std::optional<std::regex> temp_re;
    ASSIGN_OR_RETURN(const std::regex*, re,
                     LookupModeRegexRef(pattern, byte_mode, &temp_re));
    mark_count = re->mark_count();
    compiled.emplace(temp_re ? std::move(*temp_re) : *re);
  }

  std::vector<RewritePiece> pieces;
  uint8_t nsubmatch = 1;
  for (size_t i = 0; i < replacement.size(); ++i) {
    const char c = replacement[i];
    char lit = c;
    if (c == '\\') {
      if (++i == replacement.size()) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "trailing backslash in regular expression replacement");
      } else if (const char esc = replacement[i]; esc == '\\') {
        lit = '\\';
      } else if (esc >= '0' && esc <= '9' &&
                 std::cmp_less_equal(esc - '0', mark_count)) {
        const auto idx = static_cast<uint8_t>(esc - '0');
        nsubmatch = std::max<uint8_t>(nsubmatch, idx + 1U);
        pieces.push_back({true, idx, {}});
        continue;
      } else {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid regular expression replacement escape");
      }
    }
    if (!pieces.empty() && !pieces.back().is_capture) {
      pieces.back().literal.push_back(lit);
    } else {
      pieces.push_back({false, 0, std::string(1, lit)});
    }
  }
#ifdef TINYLAMB_HAVE_RE2
  if (re2.engine != nullptr) {
    std::string error;
    if (!re2.engine->CheckRewriteString(ToAbslView(replacement), &error)) {
      return StatusError(StatusCode::kInvalidArgument, error);
    }
  }
#endif
  std::optional<uint8_t> single_capture;
  if (pieces.size() == 1 && pieces[0].is_capture) {
    single_capture = pieces[0].capture_index;
  }
  return ReplacementProgram{
      .compiled = std::move(compiled),
      .rewrite_pieces = std::move(pieces),
      .single_capture = single_capture,
      .nsubmatch = nsubmatch,
      .prefix_vm = LinearPrefixVM::TryCompile(pattern, mark_count),
#ifdef TINYLAMB_HAVE_RE2
      .re2 = std::move(re2),
      .anchored_both = anchored_both,
#endif
  };
}

struct ReplacementCacheEntry {
  std::string pattern;
  std::string replacement;
  bool byte_mode = false;
  ReplacementProgram program;
  size_t bytes = 0;
  uint64_t stamp = 0;
};

StatusOr<ReplacementProgram*> LookupOrCompileReplacement(
    std::string_view pattern, std::string_view replacement, bool byte_mode,
    std::optional<ReplacementProgram>* temporary) {
  auto& state = TlsCache<ReplacementCacheEntry>();
  if (auto* hit = FindTlsLruEntry(state, [&](const auto& e) {
        return e.pattern == pattern && e.replacement == replacement &&
               e.byte_mode == byte_mode;
      })) {
    return &hit->program;
  }
  ASSIGN_OR_RETURN(ReplacementProgram, compiled,
                   CompileReplacement(pattern, replacement, byte_mode));
  ++g_replacement_full_compiles;
  size_t bytes = EstimateEntryBytes(
      sizeof(ReplacementCacheEntry), pattern.size() + replacement.size(),
      compiled.compiled.has_value() ? pattern.size() : 0);
  for (const RewritePiece& p : compiled.rewrite_pieces) {
    AddSat(bytes, sizeof(RewritePiece) + p.literal.size());
  }
#ifdef TINYLAMB_HAVE_RE2
  if (compiled.re2.engine != nullptr) {
    AddSat(bytes, kRe2MaxMemBytes);
  }
#endif
  if (auto* cached = InsertTlsLruEntry(state, bytes, [&] {
        return ReplacementCacheEntry{.pattern = std::string(pattern),
                                     .replacement = std::string(replacement),
                                     .byte_mode = byte_mode,
                                     .program = std::move(compiled)};
      })) {
    return &cached->program;
  }
  return &temporary->emplace(std::move(compiled));
}

// Lean proofs:
//   - lean/TinylambOpt/TextMatch/RegexMandatoryLiteral.lean
//   (mandatory_search_sound)
//   - lean/TinylambOpt/TextMatch/RegexBitsetNfa.lean +
//     lean/TinylambOpt/TextMatch/ThompsonSearch.lean (compiled_search_iff)
struct BitsetThompsonNfa {
  static constexpr size_t kMaxStates = 64;
  uint64_t start_mask{0}, accept_mask{0};
  bool start_can_accept{false};
  std::array<uint64_t, 128> byte_consume_mask{};
  std::array<uint64_t, kMaxStates> after_consume{};

  [[nodiscard]] bool ContainsAscii(std::string_view input) const noexcept {
    if (start_can_accept) {
      return true;
    }
    uint64_t active = start_mask;
    for (const char ch : input) {
      uint64_t matched = active & byte_consume_mask[UByte(ch)];
      uint64_t next = start_mask;
      while (matched != 0) {
        next |= after_consume[static_cast<unsigned>(std::countr_zero(matched))];
        matched &= (matched - 1);
      }
      if ((next & accept_mask) != 0) {
        return true;
      }
      active = next;
    }
    return false;
  }

  // Exact on arbitrary bytes (including UTF-8) when the compiled pattern can
  // only consume ASCII bytes (0..127); any byte >= 128 resets to `start_mask`.
  [[nodiscard]] bool ContainsAsciiOnlyPattern(
      std::string_view input) const noexcept {
    if (start_can_accept) {
      return true;
    }
    uint64_t active = start_mask;
    for (const char ch : input) {
      const uint8_t b = UByte(ch);
      uint64_t matched = b < 128U ? (active & byte_consume_mask[b]) : 0;
      uint64_t next = start_mask;
      while (matched != 0) {
        next |= after_consume[static_cast<unsigned>(std::countr_zero(matched))];
        matched &= (matched - 1);
      }
      if ((next & accept_mask) != 0) {
        return true;
      }
      active = next;
    }
    return false;
  }
};

struct ContainsCompiler {
  std::string_view pat;
  size_t pos = 0, depth = 0, num_states = 0, num_captures = 0;
  bool aborted = false, matches_non_ascii = false;
  std::array<uint64_t, 64> eps_adj{};
  std::array<uint8_t, 64> consume_target{};
  std::array<uint64_t, 128> byte_consume_mask{};

  struct Frag {
    uint8_t entry = 0, exit = 0;
    bool nfa_ok = true, is_anchor = false, pure_lit = false;
    std::vector<std::string> lits{};
  };

  std::optional<uint8_t> NewState() noexcept {
    return num_states < 64 ? std::optional<uint8_t>(num_states++)
                           : std::nullopt;
  }
  Frag EmptyFrag(std::vector<std::string> lits = {}) {
    const auto s = NewState();
    const uint8_t id = s.value_or(0);
    return {.entry = id,
            .exit = id,
            .nfa_ok = s.has_value(),
            .is_anchor = false,
            .pure_lit = false,
            .lits = std::move(lits)};
  }
  Frag Abort() {
    aborted = true;
    return {};
  }
  Frag EmitLitStr(std::string s) {
    if (s.empty()) {
      return EmptyFrag();
    }
    const auto first = NewState();
    auto cur = first;
    bool ok = first.has_value();
    for (size_t i = 0; ok && i < s.size(); ++i) {
      if (const auto next = NewState()) {
        byte_consume_mask[UByte(s[i])] |= uint64_t{1} << *cur;
        consume_target[*cur] = *next;
        cur = next;
      } else {
        ok = false;
      }
    }
    return {.entry = first.value_or(0),
            .exit = cur.value_or(0),
            .nfa_ok = ok,
            .is_anchor = false,
            .pure_lit = true,
            .lits = {std::move(s)}};
  }
  Frag EmitCharSet(const CharSet& cs) {
    const auto u = NewState(), v = NewState();
    if (!u || !v) {
      return {.entry = 0, .exit = 0, .nfa_ok = false};
    }
    for (size_t b = 0; b < 128; ++b) {
      if (cs.test(b)) {
        byte_consume_mask[b] |= uint64_t{1} << *u;
      }
    }
    if (!matches_non_ascii) {
      for (size_t b = 128; b < 256; ++b) {
        if (cs.test(b)) {
          matches_non_ascii = true;
          break;
        }
      }
    }
    consume_target[*u] = *v;
    return {.entry = *u, .exit = *v};
  }
  void Link(Frag& cur, const Frag& next) noexcept {
    if (!cur.nfa_ok || !next.nfa_ok) {
      cur.nfa_ok = false;
      return;
    }
    eps_adj[cur.exit] |= uint64_t{1} << next.entry;
    cur.exit = next.exit;
  }
  Frag WrapRepeat(const Frag& sub, bool skip, bool loop,
                  std::vector<std::string> lits) {
    const auto e = NewState(), x = NewState();
    if (!sub.nfa_ok || !e || !x) {
      return {.entry = 0,
              .exit = 0,
              .nfa_ok = false,
              .is_anchor = false,
              .pure_lit = false,
              .lits = std::move(lits)};
    }
    eps_adj[*e] |=
        (uint64_t{1} << sub.entry) | (skip ? (uint64_t{1} << *x) : 0);
    eps_adj[sub.exit] |=
        (uint64_t{1} << *x) | (loop ? (uint64_t{1} << sub.entry) : 0);
    return {.entry = *e,
            .exit = *x,
            .nfa_ok = true,
            .is_anchor = false,
            .pure_lit = false,
            .lits = std::move(lits)};
  }

  static bool IsQuantStart(char c) noexcept {
    return c == '*' || c == '+' || c == '?' || c == '{';
  }
  static bool IsMetaChar(char c) noexcept {
    return IsQuantStart(c) ||
           std::string_view("([.^$\\|)}]").find(c) != std::string_view::npos;
  }

  Frag ParseAlt() {
    Frag first = ParseConcat();
    if (aborted || pos >= pat.size() || pat[pos] != '|') {
      return first;
    }
    const auto e = NewState(), x = NewState();
    bool ok = e && x && first.nfa_ok;
    if (ok) {
      eps_adj[*e] |= uint64_t{1} << first.entry;
      eps_adj[first.exit] |= uint64_t{1} << *x;
    }
    std::vector<std::string> common = std::move(first.lits);
    while (!aborted && pos < pat.size() && pat[pos] == '|') {
      ++pos;
      Frag rhs = ParseConcat();
      ok = ok && rhs.nfa_ok;
      if (ok && e && x) {
        eps_adj[*e] |= uint64_t{1} << rhs.entry;
        eps_adj[rhs.exit] |= uint64_t{1} << *x;
      }
      std::erase_if(common, [&](const std::string& lit) {
        return std::ranges::find(rhs.lits, lit) == rhs.lits.end();
      });
    }
    return {.entry = e.value_or(0),
            .exit = x.value_or(0),
            .nfa_ok = ok,
            .is_anchor = false,
            .pure_lit = false,
            .lits = std::move(common)};
  }

  Frag ParseConcat() {
    Frag acc;
    bool has_acc = false;
    std::string pending_lit;
    auto flush_lit = [&] {
      if (!pending_lit.empty()) {
        acc.lits.push_back(std::move(pending_lit));
        pending_lit.clear();
      }
    };
    while (!aborted && pos < pat.size() && pat[pos] != '|' && pat[pos] != ')') {
      Frag piece = ParsePiece();
      if (aborted) {
        return {};
      }
      if (!has_acc) {
        acc = std::move(piece);
        has_acc = true;
        if (acc.pure_lit && !acc.lits.empty()) {
          pending_lit = std::move(acc.lits[0]);
          acc.lits.clear();
        }
      } else {
        Link(acc, piece);
        if (piece.pure_lit && !piece.lits.empty()) {
          pending_lit += piece.lits[0];
        } else {
          flush_lit();
          acc.pure_lit = false;
          for (std::string& l : piece.lits) {
            acc.lits.push_back(std::move(l));
          }
        }
      }
    }
    if (!has_acc) {
      return EmptyFrag();
    }
    flush_lit();
    return acc;
  }

  Frag ParsePiece() {
    const size_t atom_start = pos;
    Frag atom = ParseAtom();
    if (aborted || pos >= pat.size() || !IsQuantStart(pat[pos])) {
      return atom;
    }
    if (atom.is_anchor) {
      return Abort();
    }
    int lo = 0, hi = 0;
    bool saw_brace = false;
    if (!TryConsumeRegexQuantifier(pat, pos, 1000, lo, hi, saw_brace)) {
      return Abort();
    }
    std::vector<std::string> lits =
        (lo >= 1) ? std::move(atom.lits) : std::vector<std::string>{};
    if (!saw_brace) {
      return (pos < pat.size() && IsQuantStart(pat[pos]))
                 ? Abort()
                 : WrapRepeat(atom, lo == 0, hi < 0, std::move(lits));
    }
    if (((hi >= 0) ? hi : lo + 1) > 8 || !atom.nfa_ok) {
      return {.nfa_ok = false, .lits = std::move(lits)};
    }
    if (lo == 0 && hi == 0) {
      return EmptyFrag(std::move(lits));
    }
    const size_t saved_pos = pos;
    auto atom_or_copy = [&](bool first) {
      if (first) {
        return atom;
      }
      const size_t saved_caps = num_captures;
      pos = atom_start;
      Frag copy = ParseAtom();
      num_captures = saved_caps;
      return copy;
    };
    Frag cur = EmptyFrag();
    for (int i = 0; cur.nfa_ok && i < lo; ++i) {
      Link(cur, atom_or_copy(i == 0));
    }
    for (int i = lo; cur.nfa_ok && (hi < 0 ? i == lo : i < hi); ++i) {
      Link(cur, WrapRepeat(atom_or_copy(i == 0), true, hi < 0, {}));
    }
    pos = saved_pos;
    cur.lits = std::move(lits);
    cur.pure_lit = false;
    return cur;
  }

  Frag ParseAtom() {
    if (pos >= pat.size() || UByte(pat[pos]) >= 128U) {
      return Abort();
    }
    const char c = pat[pos];
    if (c == '(') {
      bool non_cap = false;
      if (depth >= 64 || !ConsumeSimpleGroupOpen(pat, pos, non_cap)) {
        return Abort();
      }
      if (!non_cap) {
        ++num_captures;
      }
      ++depth;
      Frag inner = ParseAlt();
      --depth;
      if (aborted || pos >= pat.size() || pat[pos] != ')') {
        return Abort();
      }
      ++pos;
      return inner;
    }
    if (c == '[') {
      CharSet cs;
      return ParseBracketCharClass(pat, pos, CharClassMode::kFastAscii, false,
                                   cs)
                 ? EmitCharSet(cs)
                 : Abort();
    }
    if (c == '.') {
      ++pos;
      CharSet cs;
      cs.set();
      cs.reset('\n');
      cs.reset('\r');
      return EmitCharSet(cs);
    }
    if (c == '^' || c == '$') {
      ++pos;
      return {.nfa_ok = false, .is_anchor = true};
    }
    if (c == '\\') {
      if (++pos >= pat.size()) {
        return Abort();
      }
      char lit = 0;
      CharSet cs;
      bool is_lit = false;
      if (!DecodeFastAsciiEscape(pat[pos++], lit, cs, is_lit)) {
        return Abort();
      }
      return is_lit ? EmitLitStr(std::string(1, lit)) : EmitCharSet(cs);
    }
    if (IsMetaChar(c)) {
      return Abort();
    }
    std::string lit(1, pat[pos++]);
    while (pos < pat.size() && !IsMetaChar(pat[pos]) &&
           UByte(pat[pos]) < 128U &&
           (pos + 1 >= pat.size() || !IsQuantStart(pat[pos + 1]))) {
      lit.push_back(pat[pos++]);
    }
    return EmitLitStr(std::move(lit));
  }

  [[nodiscard]] std::optional<BitsetThompsonNfa> Build(const Frag& frag) const {
    if (!frag.nfa_ok) {
      return std::nullopt;
    }
    std::array<uint64_t, 64> closure{};
    for (size_t s = 0; s < num_states; ++s) {
      uint64_t reached = uint64_t{1} << s, frontier = reached;
      while (frontier != 0) {
        const auto u = static_cast<unsigned>(std::countr_zero(frontier));
        frontier &= (frontier - 1);
        const uint64_t next = eps_adj[u] & ~reached;
        reached |= next;
        frontier |= next;
      }
      closure[s] = reached;
    }
    BitsetThompsonNfa nfa;
    nfa.start_mask = closure[frag.entry];
    nfa.accept_mask = uint64_t{1} << frag.exit;
    nfa.start_can_accept = (nfa.start_mask & nfa.accept_mask) != 0;
    nfa.byte_consume_mask = byte_consume_mask;
    for (size_t s = 0; s < num_states; ++s) {
      if (consume_target[s] < num_states) {
        nfa.after_consume[s] = closure[consume_target[s]];
      }
    }
    return nfa;
  }
};

struct SearchProgram {
  std::string pattern;
  bool byte_mode{false};
  bool is_plain_literal{false};
  bool has_mark_count{false};
  bool nfa_matches_non_ascii{false};
  size_t mark_count{0};
  std::string mandatory_literal{};
  std::optional<BitsetThompsonNfa> nfa{std::nullopt};
#ifdef TINYLAMB_HAVE_RE2
  CompiledRe2 re2{};
#endif
  size_t bytes{0};
  uint64_t stamp{0};

  [[nodiscard]] std::string_view RequiredLiteral() const noexcept {
    return is_plain_literal ? std::string_view(pattern)
                            : std::string_view(mandatory_literal);
  }
};

StatusOr<const SearchProgram*> LookupOrCompileSearchProgram(
    std::string_view pattern, bool byte_mode,
    std::optional<SearchProgram>* temporary) {
  auto& state = TlsCache<SearchProgram>();
  if (const auto* hit = FindTlsLruEntry(state, [&](const auto& slot) {
        return slot.byte_mode == byte_mode && slot.pattern == pattern;
      })) {
    return hit;
  }
  SearchProgram built{.pattern = std::string(pattern), .byte_mode = byte_mode};
  size_t built_bytes = 0;
  if (IsPlainLiteralPattern(pattern)) {
    built.is_plain_literal = true;
    built.has_mark_count = true;
    built.mark_count = 0;
    built_bytes = EstimateEntryBytes(sizeof(SearchProgram), pattern.size(), 0);
  } else {
    if (RegexPatternHasNestedRepetition(pattern)) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "regular expression has nested repetition: " + std::string(pattern));
    }
    ContainsCompiler cc{.pat = pattern};
    const auto root = cc.ParseAlt();
    const bool cc_ok = !cc.aborted && cc.pos == pattern.size();
    if (cc_ok) {
      for (const std::string& lit : root.lits) {
        if (lit.size() > built.mandatory_literal.size()) {
          built.mandatory_literal = lit;
        }
      }
      built.nfa = cc.Build(root);
      built.nfa_matches_non_ascii = cc.matches_non_ascii;
      built.has_mark_count = true;
      built.mark_count = cc.num_captures;
    }
    bool validated = cc_ok;
#ifdef TINYLAMB_HAVE_RE2
    built.re2 = TryCompileRe2(pattern, byte_mode);
    if (built.re2.engine != nullptr) {
      built.has_mark_count = true;
      built.mark_count = built.re2.mark_count;
      validated = true;
    }
#endif
    if (!validated) {
      std::optional<std::regex> temp_re;
      ASSIGN_OR_RETURN(const std::regex*, re,
                       LookupModeRegexRef(pattern, byte_mode, &temp_re));
      built.has_mark_count = true;
      built.mark_count = re->mark_count();
    }
    built_bytes = EstimateEntryBytes(
        sizeof(SearchProgram),
        built.pattern.size() + built.mandatory_literal.size(),
        built.pattern.size());
#ifdef TINYLAMB_HAVE_RE2
    if (built.re2.engine != nullptr) {
      AddSat(built_bytes, kRe2MaxMemBytes);
    }
#endif
  }
  if (const SearchProgram* cached = InsertTlsLruEntry(
          state, built_bytes, [&] { return std::move(built); })) {
    return cached;
  }
  return &temporary->emplace(std::move(built));
}

Status CurrentRegexExceptionToStatus(
    const char* oom_msg, const char* fallback_msg,
    StatusCode fallback_code = StatusCode::kRuntimeError) noexcept {
  try {
    throw;
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded, oom_msg);
  } catch (const std::regex_error& e) {
    return StatusError(StatusCode::kInvalidArgument, e.what());
  } catch (const std::length_error& e) {
    return StatusError(StatusCode::kInvalidArgument, e.what());
  } catch (...) {
    return StatusError(fallback_code, fallback_msg);
  }
}

}  // namespace

namespace regex_guard_detail {
namespace {

void AppendCaseInsensitiveRange(std::string* out, char lo, char hi) {
  out->append({lo, '-', hi});
  const uint8_t u_lo = UByte(lo), u_hi = UByte(hi);
  for (const auto& [r_lo, r_hi, delta] :
       std::array<std::tuple<uint8_t, uint8_t, int>, 2>{
           {{'a', 'z', 'A' - 'a'}, {'A', 'Z', 'a' - 'A'}}}) {
    const uint8_t a = std::max(u_lo, r_lo), b = std::min(u_hi, r_hi);
    if (a > b) {
      continue;
    }
    const auto alt_lo = static_cast<uint8_t>(static_cast<int>(a) + delta);
    const auto alt_hi = static_cast<uint8_t>(static_cast<int>(b) + delta);
    if (alt_lo < u_lo || alt_hi > u_hi) {
      out->push_back(static_cast<char>(alt_lo));
      if (alt_lo != alt_hi) {
        out->append({'-', static_cast<char>(alt_hi)});
      }
    }
  }
}

bool HasPotentialRe2InlineFlags(std::string_view pattern) {
  for (size_t pos = 0;
       (pos = pattern.find("(?", pos)) != std::string_view::npos; pos += 2) {
    if (pos + 2 < pattern.size() &&
        (IsRe2FlagChar(pattern[pos + 2]) || pattern[pos + 2] == '-')) {
      return true;
    }
  }
  return false;
}

std::mutex& RegexCompileMutex() {
  static auto* m = new std::mutex();  // NOLINT(cppcoreguidelines-owning-memory)
  return *m;
}

}  // namespace

std::string BytePatternTransform(const std::string& original,
                                 SyntaxFlags* out_flags) {
  return RewriteRe2InlineFlags(original, false, out_flags);
}

std::string Utf8PatternTransform(const std::string& original,
                                 SyntaxFlags* out_flags) {
  return RewriteRe2InlineFlags(original, true, out_flags);
}

StatusOr<const std::regex*> LookupOrCompileCheckedPatternRef(
    PatternCacheStateBase& state, std::string_view pattern,
    PatternTransformFn transform, std::optional<std::regex>* temporary) {
  try {
    if (auto* hit = FindTlsLruEntry(
            state, [&](const auto& e) { return e.pattern == pattern; })) {
      return &hit->compiled;
    }
    if (RegexPatternHasNestedRepetition(pattern)) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "regular expression has nested repetition: " + std::string(pattern));
    }
    auto flags = std::regex_constants::ECMAScript;
    std::string owned_pattern(pattern);
    const std::string compiled_pattern = transform(owned_pattern, &flags);
    std::regex compiled;
    {
      std::scoped_lock lock(RegexCompileMutex());
      // Warm up classic ctype narrow/widen tables to avoid libstdc++ races.
      static const bool warmed = [] {
        const auto& ct =
            std::use_facet<std::ctype<char>>(std::locale::classic());
        for (int ch = 0; ch < 256; ++ch) {
          (void)ct.narrow(static_cast<char>(ch), '\0');
          (void)ct.widen(static_cast<char>(ch));
        }
        return true;
      }();
      (void)warmed;
      compiled.assign(compiled_pattern, flags);
    }
    const size_t bytes =
        EstimateEntryBytes(sizeof(PatternCacheEntry),
                           owned_pattern.size() + compiled_pattern.size(),
                           compiled_pattern.size());
    if (auto* cached = InsertTlsLruEntry(state, bytes, [&] {
          return PatternCacheEntry{.pattern = std::move(owned_pattern),
                                   .compiled = std::move(compiled)};
        })) {
      return &cached->compiled;
    }
    return &temporary->emplace(std::move(compiled));
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "regular expression compilation ran out of memory");
  } catch (const std::length_error&) {
    return StatusError(StatusCode::kTooBigData,
                       "regular expression is too large to compile");
  } catch (const std::regex_error& error) {
    if (error.code() == std::regex_constants::error_complexity ||
        error.code() == std::regex_constants::error_stack) {
      return StatusError(
          StatusCode::kRuntimeError,
          "regular expression compilation exceeded engine limits");
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid regular expression: " + std::string(pattern));
  } catch (...) {
    return StatusError(StatusCode::kRuntimeError,
                       "regular expression compilation failed unexpectedly");
  }
}

StatusOr<std::regex> CompileCheckedPatternImpl(PatternCacheStateBase& state,
                                               const std::string& pattern,
                                               PatternTransformFn transform) {
  std::optional<std::regex> temporary;
  ASSIGN_OR_RETURN(
      const std::regex*, compiled,
      LookupOrCompileCheckedPatternRef(state, pattern, transform, &temporary));
  return temporary.has_value() ? std::move(*temporary) : *compiled;
}

std::string RewriteRe2InlineFlags(std::string_view pattern, bool utf8_dot,
                                  SyntaxFlags* out_flags) {
  if (out_flags != nullptr) {
    *out_flags = std::regex_constants::ECMAScript;
  }
  const bool has_flags = HasPotentialRe2InlineFlags(pattern);
  if (!has_flags &&
      (!utf8_dot || pattern.find('.') == std::string_view::npos)) {
    return std::string(pattern);
  }
  constexpr std::string_view kUtf8DotAll =
      R"((?:[\x00-\x7F]|[\xC2-\xDF][\x80-\xBF]|[\xE0-\xEF][\x80-\xBF]{2}|[\xF0-\xF4][\x80-\xBF]{3}))";
  std::string out;
  out.reserve(has_flags ? pattern.size() * 2 : pattern.size());
  std::vector<Re2FlagState> stack(1);
  bool any_multiline = false, in_class = false, class_start = false;
  auto emit_ungreedy_q = [&](size_t& idx) {
    (idx + 1 < pattern.size() && pattern[idx + 1] == '?') ? (void)(++idx)
                                                          : out.push_back('?');
  };

  for (size_t i = 0; i < pattern.size(); ++i) {
    const Re2FlagState& cur = stack.back();
    const char ch = pattern[i];
    if (ch == '\\' && i + 1 < pattern.size()) {
      const char nx = pattern[i + 1];
      const size_t len = (nx == 'x' && i + 3 < pattern.size())   ? 4
                         : (nx == 'u' && i + 5 < pattern.size()) ? 6
                                                                 : 2;
      out.append(pattern.substr(i, len));
      i += len - 1;
      class_start = false;
      continue;
    }
    if (in_class) {
      if ((class_start && ch == '^') || (ch == ']' && !class_start)) {
        out.push_back(ch);
        in_class = !(ch == ']');
        class_start = false;
      } else {
        class_start = false;
        if (const size_t pe = ch == '[' ? FindPosixBracketEnd(pattern, i)
                                        : std::string_view::npos;
            pe != std::string_view::npos) {
          out.append(pattern.substr(i, pe - i + 1));
          i = pe;
        } else if (cur.ignore_case && i + 2 < pattern.size() &&
                   pattern[i + 1] == '-' && pattern[i + 2] != ']' &&
                   pattern[i + 2] != '\\' &&
                   UByte(ch) <= UByte(pattern[i + 2])) {
          AppendCaseInsensitiveRange(&out, ch, pattern[i + 2]);
          i += 2;
        } else {
          out.push_back(ch);
          if (cur.ignore_case && IsAsciiAlpha(ch)) {
            out.push_back(ToggleAsciiCase(ch));
          }
        }
      }
      continue;
    }
    if (ch == '[') {
      in_class = class_start = true;
      out.push_back(ch);
    } else if (has_flags && ch == '(') {
      Re2FlagState next = cur;
      bool scoped = false;
      size_t end_pos = 0;
      if (i + 1 < pattern.size() && pattern[i + 1] == '?' &&
          TryParseRe2FlagHeader(pattern, i + 2, &next, &scoped, &end_pos)) {
        any_multiline |= next.multiline;
        scoped ? (void)(stack.push_back(next), out.append("(?:"))
               : (void)(stack.back() = next);
        i = end_pos;
      } else {
        stack.push_back(cur);
        out.push_back(ch);
      }
    } else if (has_flags && ch == ')') {
      if (stack.size() > 1) {
        stack.pop_back();
      }
      out.push_back(ch);
    } else if (ch == '.') {
      const std::string_view rep =
          cur.dotall ? (utf8_dot ? kUtf8DotAll : std::string_view(R"([\s\S])"))
                     : (utf8_dot ? kUtf8DotNoNl : std::string_view("."));
      if (rep.size() > out.max_size() - out.size()) {
        throw std::length_error("expanded regex is too large");
      }
      out.append(rep);
    } else if (cur.ungreedy && (ch == '*' || ch == '+' || ch == '?')) {
      out.push_back(ch);
      emit_ungreedy_q(i);
    } else if (cur.ungreedy && ch == '{') {
      if (const size_t close = pattern.find('}', i + 1);
          close != std::string_view::npos) {
        out.append(pattern.substr(i, close - i + 1));
        i = close;
        emit_ungreedy_q(i);
      } else {
        out.push_back(ch);
      }
    } else if (cur.ignore_case && IsAsciiAlpha(ch)) {
      out.append({'[', ch, ToggleAsciiCase(ch), ']'});
    } else {
      out.push_back(ch);
    }
  }
  if (out_flags != nullptr && any_multiline) {
    *out_flags |= std::regex_constants::multiline;
  }
  return out;
}

}  // namespace regex_guard_detail

namespace {

StatusOr<const std::regex*> LookupModeRegexRef(
    std::string_view pattern, bool byte_mode,
    std::optional<std::regex>* temporary) {
  if (byte_mode || pattern.find('.') == std::string_view::npos) {
    return regex_guard_detail::LookupOrCompileCheckedPatternRef(
        regex_guard_detail::PatternCacheState<
            &regex_guard_detail::BytePatternTransform>::ThreadLocal(),
        pattern, &regex_guard_detail::BytePatternTransform, temporary);
  }
  return regex_guard_detail::LookupOrCompileCheckedPatternRef(
      regex_guard_detail::PatternCacheState<
          &regex_guard_detail::Utf8PatternTransform>::ThreadLocal(),
      pattern, &regex_guard_detail::Utf8PatternTransform, temporary);
}

}  // namespace

bool RegexPatternHasNestedRepetition(std::string_view pattern) {
  constexpr int64_t kVar = -1;
  struct Branch {
    int64_t len = 0;
    CharSet first;
    bool nullable = true, ambiguous = false;
  };
  struct Frame {
    std::vector<Branch> branches;
    Branch cur;
    bool first_done = false;
  };
  std::vector<Frame> groups;
  Branch pending;
  bool pending_var = false, elem_quantified = false;

  const auto reset_pending = [&](int64_t len = 0, CharSet first = CharSet{},
                                 bool nullable = true, bool var = false,
                                 bool ambiguous = false) {
    pending = {.len = len,
               .first = first,
               .nullable = nullable,
               .ambiguous = ambiguous};
    pending_var = var;
    elem_quantified = false;
  };
  const auto flush = [&] {
    if (!groups.empty()) {
      Frame& f = groups.back();
      int64_t combined = 0;
      f.cur.len = (f.cur.len == kVar || pending.len == kVar ||
                   __builtin_add_overflow(f.cur.len, pending.len, &combined))
                      ? kVar
                      : combined;
      if (!f.first_done) {
        f.cur.first |= pending.first;
        f.first_done = !pending.nullable;
      }
      f.cur.nullable = f.cur.nullable && pending.nullable;
      f.cur.ambiguous = f.cur.ambiguous || pending.ambiguous;
    }
    reset_pending();
  };
  const auto note_atom = [&](int64_t len, CharSet first, bool nullable) {
    flush();
    reset_pending(len, first, nullable);
  };

  const size_t n = pattern.size();
  for (size_t i = 0; i < n;) {
    const char c = pattern[i];
    if (c == '\\') {
      // \1..\9 are ECMAScript backreferences (variable, nullable, NP-hard).
      if (i + 1 < n && pattern[i + 1] >= '1' && pattern[i + 1] <= '9') {
        flush();
        reset_pending(kVar, CharSet().set(), true, true, true);
        i += 2;
      } else if (i + 1 < n &&
                 (pattern[i + 1] == 'b' || pattern[i + 1] == 'B')) {
        i += 2;
        note_atom(0, CharSet{}, true);
      } else {
        note_atom(1, ConsumeEscapeCharSet(pattern, i, false), false);
      }
      continue;
    }
    if (c == '[') {
      CharSet first;
      ParseBracketCharClass(pattern, i, CharClassMode::kFull, false, first);
      note_atom(1, first, false);
      continue;
    }
    if (c == '(') {
      flush();
      groups.emplace_back();
      ++i;
      if (i < n && pattern[i] == '?') {
        ++i;
        if (i < n &&
            (pattern[i] == ':' || pattern[i] == '=' || pattern[i] == '!')) {
          ++i;
        } else if (i < n && pattern[i] == '<') {
          ++i;
          if (i < n && (pattern[i] == '=' || pattern[i] == '!')) {
            ++i;
          } else {
            const size_t gt = pattern.find('>', i);
            i = gt == std::string_view::npos ? n : gt + 1;
          }
        }
      }
      continue;
    }
    if (c == ')') {
      int64_t len = 0;
      CharSet first;
      bool nullable = true, var_elem = false, ambiguous = false;
      if (!groups.empty()) {
        nullable = false;
        flush();
        Frame f = std::move(groups.back());
        groups.pop_back();
        f.branches.push_back(f.cur);
        bool var = false;
        for (const Branch& br : f.branches) {
          if (br.len == kVar) {
            var = var_elem = true;
          } else if (br.len != f.branches[0].len) {
            var = true;
          }
          nullable = nullable || br.nullable;
          ambiguous = ambiguous || br.ambiguous || (first & br.first).any();
          first |= br.first;
        }
        len = var ? kVar : f.branches[0].len;
      }
      ++i;
      reset_pending(len, first, nullable, var_elem, ambiguous);
      continue;
    }
    if (c == '|') {
      flush();
      if (!groups.empty()) {
        groups.back().branches.push_back(groups.back().cur);
        groups.back().cur = Branch{};
        groups.back().first_done = false;
      }
      elem_quantified = false;
      ++i;
      continue;
    }
    if (c == '^' || c == '$') {
      ++i;
      note_atom(0, CharSet{}, true);
      continue;
    }

    bool unbounded = false, exact = false, can_be_empty = false;
    int64_t repeat = 0;
    size_t next_i = i;
    if (c == '*' || c == '+') {
      unbounded = true;
      can_be_empty = (c == '*');
      next_i = i + 1;
    } else if (c == '?') {
      if (elem_quantified) {
        ++i;
        continue;
      }
      can_be_empty = true;
      next_i = i + 1;
    } else if (c == '{') {
      int lo = 0, hi = 0;
      bool has_comma = false;
      if (TryParseBrace(pattern, next_i, lo, hi, 1 << 20, false, &has_comma)) {
        exact = !has_comma;
        repeat = lo;
        unbounded = (hi < 0);
        can_be_empty = (lo == 0);
      }
    }
    if (next_i == i) {
      ++i;
      CharSet first;
      c == '.' ? (void)first.set() : (void)first.set(UByte(c));
      note_atom(1, first, false);
      continue;
    }
    if (unbounded && (pending_var || pending.ambiguous ||
                      (pending.nullable && pending.first.any()))) {
      return true;
    }
    int64_t repeated_len = 0;
    pending.len = (!exact || pending.len == kVar ||
                   __builtin_mul_overflow(pending.len, repeat, &repeated_len))
                      ? kVar
                      : repeated_len;
    pending_var = (pending.len == kVar);
    pending.nullable = can_be_empty || pending.nullable;
    elem_quantified = true;
    i = next_i;
  }
  return false;
}

StatusOr<std::regex> CompileCheckedRegex(const std::string& pattern) {
  return regex_guard_detail::CompileCheckedPattern<
      &regex_guard_detail::BytePatternTransform>(pattern);
}

StatusOr<std::regex> CompileCheckedUtf8Regex(const std::string& pattern) {
  return pattern.find('.') == std::string::npos
             ? CompileCheckedRegex(pattern)
             : regex_guard_detail::CompileCheckedPattern<
                   &regex_guard_detail::Utf8PatternTransform>(pattern);
}

StatusOr<bool> CheckedRegexContains(std::string_view input,
                                    std::string_view pattern) try {
  if (input.empty()) {
    input = "";
  }
  if (!FastRegexDisabledFlag().load(std::memory_order_relaxed)) {
    std::optional<SearchProgram> temp_prog;
    ASSIGN_OR_RETURN(const SearchProgram*, prog,
                     LookupOrCompileSearchProgram(pattern, false, &temp_prog));
    const std::string_view req = prog->RequiredLiteral();
    if (!req.empty() && input.find(req) == std::string_view::npos) {
      return false;
    }
    if (prog->is_plain_literal) {
      return true;
    }
    if (prog->nfa.has_value()) {
      if (!prog->nfa_matches_non_ascii) {
        return prog->nfa->ContainsAsciiOnlyPattern(input);
      }
      if (IsAllAscii(input)) {
        return prog->nfa->ContainsAscii(input);
      }
    }
#ifdef TINYLAMB_HAVE_RE2
    if (prog->re2.engine && Re2CanRunOnInput(prog->re2, input, false)) {
      const absl::string_view text = ToAbslView(input);
      return prog->re2.engine->Match(text, 0, text.size(), RE2::UNANCHORED,
                                     nullptr, 0);
    }
#endif
  }
  std::optional<std::regex> temp_re;
  ASSIGN_OR_RETURN(const std::regex*, re,
                   LookupModeRegexRef(pattern, false, &temp_re));
  return std::regex_search(input.data(), input.data() + input.size(), *re);
} catch (...) {
  return CurrentRegexExceptionToStatus(
      "REGEXP_CONTAINS ran out of memory",
      "regular expression evaluation failed unexpectedly");
}

StatusOr<bool> CheckedRegexMatch(std::string_view input,
                                 std::string_view pattern, bool byte_mode) try {
  if (input.empty()) {
    input = "";
  }
  if (!FastRegexDisabledFlag().load(std::memory_order_relaxed)) {
    std::optional<SearchProgram> temp_prog;
    ASSIGN_OR_RETURN(
        const SearchProgram*, prog,
        LookupOrCompileSearchProgram(pattern, byte_mode, &temp_prog));
    if (prog->is_plain_literal) {
      return input == prog->pattern;
    }
    const std::string_view req = prog->RequiredLiteral();
    if (!req.empty() && input.find(req) == std::string_view::npos) {
      return false;
    }
#ifdef TINYLAMB_HAVE_RE2
    if (prog->re2.engine && Re2CanRunOnInput(prog->re2, input, byte_mode)) {
      const absl::string_view text = ToAbslView(input);
      return prog->re2.engine->Match(text, 0, text.size(), RE2::ANCHOR_BOTH,
                                     nullptr, 0);
    }
#endif
  }
  std::optional<std::regex> temp_re;
  ASSIGN_OR_RETURN(const std::regex*, re,
                   LookupModeRegexRef(pattern, byte_mode, &temp_re));
  return std::regex_match(input.data(), input.data() + input.size(), *re);
} catch (...) {
  return CurrentRegexExceptionToStatus(
      "REGEXP_MATCH ran out of memory",
      "regular expression evaluation failed unexpectedly");
}

StatusOr<int64_t> CheckedRegexPosition(std::string_view input,
                                       std::string_view pattern,
                                       int64_t position, int64_t occurrence,
                                       int64_t return_position,
                                       bool byte_mode) try {
  if (position <= 0 || occurrence <= 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "REGEXP_INSTR position and occurrence must be positive");
  }
  if (return_position != 0 && return_position != 1) {
    return StatusError(StatusCode::kInvalidArgument,
                       "REGEXP_INSTR occurrence_position must be 0 or 1");
  }
  if (pattern.empty() || std::cmp_greater(position, input.size())) {
    return int64_t{0};
  }
  auto to_result_pos = [&](size_t boundary) -> int64_t {
    return byte_mode ? static_cast<int64_t>(boundary) + 1
                     : Utf8CodePointCountSwar(input.substr(0, boundary)) + 1;
  };
  const SearchProgram* prog = nullptr;
  std::optional<SearchProgram> temp_prog;
  std::optional<size_t> start_opt;
  auto resolve_start = [&]() -> std::optional<size_t> {
    if (!start_opt.has_value()) {
      start_opt = ByteStart1BasedExclusive(input, position, byte_mode);
    }
    return start_opt;
  };
  if (!FastRegexDisabledFlag().load(std::memory_order_relaxed)) {
    ASSIGN_OR_RETURN(
        const SearchProgram*, looked_up,
        LookupOrCompileSearchProgram(pattern, byte_mode, &temp_prog));
    prog = looked_up;
    if (prog->has_mark_count && prog->mark_count > 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "REGEXP_INSTR supports at most one capturing group");
    }
    const auto start = resolve_start();
    if (!start.has_value()) {
      return int64_t{0};
    }
    if (prog->is_plain_literal) {
      const auto found =
          FindNthLiteral(input, prog->pattern, *start, occurrence);
      if (!found.has_value()) {
        return int64_t{0};
      }
      return to_result_pos(*found +
                           (return_position == 0 ? 0 : prog->pattern.size()));
    }
    if (prog->has_mark_count) {
      const std::string_view req = prog->RequiredLiteral();
      if (!req.empty() && input.find(req, *start) == std::string_view::npos) {
        return int64_t{0};
      }
    }
#ifdef TINYLAMB_HAVE_RE2
    if (prog->re2.engine && (occurrence == 1 || !prog->re2.can_match_empty) &&
        Re2CanRunOnInput(prog->re2, input, byte_mode)) {
      const absl::string_view text = ToAbslView(input);
      ASSIGN_OR_RETURN(std::optional<absl::string_view>, matched,
                       Re2FindNthMatch(*prog->re2.engine, text, *start,
                                       occurrence, prog->re2.mark_count));
      if (!matched.has_value() || matched->data() == nullptr) {
        return int64_t{0};
      }
      const size_t boundary =
          static_cast<size_t>(matched->data() - text.data()) +
          (return_position == 0 ? 0 : matched->size());
      return to_result_pos(boundary);
    }
#endif
  }
  std::optional<std::regex> temp_re;
  ASSIGN_OR_RETURN(const std::regex*, compiled,
                   LookupModeRegexRef(pattern, byte_mode, &temp_re));
  const size_t group = compiled->mark_count();
  if (group > 1) {
    return StatusError(StatusCode::kInvalidArgument,
                       "REGEXP_INSTR supports at most one capturing group");
  }
  const auto start = resolve_start();
  if (!start.has_value()) {
    return int64_t{0};
  }
  if (prog != nullptr) {
    const std::string_view req = prog->RequiredLiteral();
    if (!req.empty() && input.find(req, *start) == std::string_view::npos) {
      return int64_t{0};
    }
  }
  const char* const begin = input.data();
  const auto flags = *start > 0 ? (std::regex_constants::match_prev_avail |
                                   std::regex_constants::match_not_bol)
                                : std::regex_constants::match_default;
  std::cregex_iterator cur(begin + *start, begin + input.size(), *compiled,
                           flags);
  const std::cregex_iterator end;
  for (; cur != end && occurrence > 1; --occurrence) {
    ++cur;
  }
  if (cur == end || !(*cur)[group].matched) {
    return int64_t{0};
  }
  const char* const boundary =
      return_position == 0 ? (*cur)[group].first : (*cur)[group].second;
  return to_result_pos(static_cast<size_t>(boundary - begin));
} catch (...) {
  return CurrentRegexExceptionToStatus("REGEXP_INSTR ran out of memory",
                                       "REGEXP_INSTR failed");
}

StatusOr<std::optional<std::string_view>> CheckedRegexExtract(
    std::string_view input, std::string_view pattern, int64_t position,
    int64_t occurrence, bool byte_mode) try {
  if (position <= 0 || occurrence <= 0) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "REGEXP_EXTRACT position and occurrence must be positive");
  }
  const auto start = ByteStart1BasedInclusive(input, position, byte_mode);
  if (!start.has_value()) {
    return std::optional<std::string_view>{};
  }
  if (input.empty()) {
    input = "";
  }
  const std::string_view slice = input.substr(*start);
  const SearchProgram* prog = nullptr;
  std::optional<SearchProgram> temp_prog;
  if (!FastRegexDisabledFlag().load(std::memory_order_relaxed)) {
    ASSIGN_OR_RETURN(
        const SearchProgram*, looked_up,
        LookupOrCompileSearchProgram(pattern, byte_mode, &temp_prog));
    prog = looked_up;
    if (prog->has_mark_count && prog->mark_count > 1) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "REGEXP_EXTRACT: regular expression contains more than 1 capturing "
          "group");
    }
    if (prog->is_plain_literal) {
      if (prog->pattern.empty()) {
        if (std::cmp_greater(occurrence - 1, slice.size())) {
          return std::optional<std::string_view>{};
        }
        return std::optional<std::string_view>{
            slice.substr(static_cast<size_t>(occurrence - 1), 0)};
      }
      const auto found = FindNthLiteral(slice, prog->pattern, 0, occurrence);
      if (!found.has_value()) {
        return std::optional<std::string_view>{};
      }
      return std::optional<std::string_view>{
          slice.substr(*found, prog->pattern.size())};
    }
    if (prog->has_mark_count) {
      const std::string_view req = prog->RequiredLiteral();
      if (!req.empty() && slice.find(req) == std::string_view::npos) {
        return std::optional<std::string_view>{};
      }
    }
#ifdef TINYLAMB_HAVE_RE2
    if (prog->re2.engine && (occurrence == 1 || !prog->re2.can_match_empty) &&
        Re2CanRunOnInput(prog->re2, slice, byte_mode)) {
      const absl::string_view text = ToAbslView(slice);
      ASSIGN_OR_RETURN(std::optional<absl::string_view>, matched,
                       Re2FindNthMatch(*prog->re2.engine, text, 0, occurrence,
                                       prog->re2.mark_count));
      if (!matched.has_value() || matched->data() == nullptr) {
        return std::optional<std::string_view>{};
      }
      return std::optional<std::string_view>{slice.substr(
          static_cast<size_t>(matched->data() - text.data()), matched->size())};
    }
#endif
  }
  std::optional<std::regex> temp_re;
  ASSIGN_OR_RETURN(const std::regex*, compiled,
                   LookupModeRegexRef(pattern, byte_mode, &temp_re));
  if (compiled->mark_count() > 1) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "REGEXP_EXTRACT: regular expression contains more than 1 capturing "
        "group");
  }
  if (prog != nullptr) {
    const std::string_view req = prog->RequiredLiteral();
    if (!req.empty() && slice.find(req) == std::string_view::npos) {
      return std::optional<std::string_view>{};
    }
  }
  std::cregex_iterator it(slice.data(), slice.data() + slice.size(), *compiled),
      end;
  while (it != end && occurrence > 1) {
    ++it;
    --occurrence;
  }
  if (it == end) {
    return std::optional<std::string_view>{};
  }
  const auto& group = (*it)[it->size() > 1 ? 1 : 0];
  if (!group.matched) {
    return std::optional<std::string_view>{};
  }
  return std::optional<std::string_view>{
      std::string_view(group.first, static_cast<size_t>(group.length()))};
} catch (...) {
  return CurrentRegexExceptionToStatus("REGEXP_EXTRACT ran out of memory",
                                       "REGEXP_EXTRACT failed");
}

StatusOr<std::string_view> ReplaceCheckedRegexInto(std::string_view input,
                                                   std::string_view pattern,
                                                   std::string_view replacement,
                                                   bool byte_mode,
                                                   RegexOutput output) try {
  if (!output.allocate) return Status::kInvalidArgument;
  if (input.empty()) input = "";
  std::optional<ReplacementProgram> temporary;
  ASSIGN_OR_RETURN(
      ReplacementProgram*, program,
      LookupOrCompileReplacement(pattern, replacement, byte_mode, &temporary));
  struct RecordedSlice {
    const char* data;
    size_t size;
  };
  constexpr size_t kInlineReplacementSlices = 128;
  std::array<RecordedSlice, kInlineReplacementSlices> slices{};
  size_t slice_count = 0;
  bool overflowed_slices = false;
  size_t written = 0, matches = 0;
  std::optional<std::string_view> borrowed;
  auto visit_pass = [&](auto&& emit) -> Status {
    size_t previous = 0;
    matches = 0;
    borrowed.reset();
    auto on_match = [&](size_t begin, size_t end,
                        const Captures& groups) -> Status {
      if ((matches++ & 1023U) == 0 && IsRegexEvaluationCanceled()) {
        return Status::kQueryCanceled;
      }
      RETURN_IF_FAIL(emit(input.substr(previous, begin - previous)));
      if (begin == 0 && end == input.size() && program->single_capture) {
        borrowed = groups[*program->single_capture];
      }
      for (const auto& piece : program->rewrite_pieces) {
        RETURN_IF_FAIL(emit(piece.is_capture
                                ? groups[piece.capture_index]
                                : std::string_view(piece.literal)));
      }
      previous = end;
      return Status::kSuccess;
    };
    RETURN_IF_FAIL(
        VisitReplacements(*program, input, pattern, byte_mode, on_match));
    if (!matches || (matches == 1 && borrowed)) {
      return Status::kSuccess;
    }
    return emit(input.substr(previous));
  };
  auto record = [&](std::string_view part) -> Status {
    if (part.size() > UINT32_MAX - written) return Status::kTooBigData;
    written += part.size();
    if (!part.empty() && !overflowed_slices) {
      if (slice_count < slices.size()) {
        slices[slice_count++] = {part.data(), part.size()};
      } else {
        overflowed_slices = true;
      }
    }
    return Status::kSuccess;
  };
  RETURN_IF_FAIL(visit_pass(record));
  if (!matches) return input;
  if (matches == 1 && borrowed) return *borrowed;
  if (!written) return input.substr(0, 0);
  const size_t size = written;
  ASSIGN_OR_RETURN(char*, buffer, output.allocate(output.context, size));
  if (!buffer) return Status::kMemoryLimitExceeded;
  if (!overflowed_slices) {
    size_t offset = 0;
    for (size_t i = 0; i < slice_count; ++i) {
      if (slices[i].size > size - offset) return Status::kCorrupt;
      std::memcpy(buffer + offset, slices[i].data, slices[i].size);
      offset += slices[i].size;
    }
    if (offset != size) return Status::kCorrupt;
    return std::string_view(buffer, size);
  }
  size_t copied = 0;
  auto write = [&](std::string_view part) -> Status {
    if (part.size() > size - copied) return Status::kCorrupt;
    if (!part.empty()) {
      std::memcpy(buffer + copied, part.data(), part.size());
      copied += part.size();
    }
    return Status::kSuccess;
  };
  RETURN_IF_FAIL(visit_pass(write));
  if (copied != size) return Status::kCorrupt;
  return std::string_view(buffer, size);
} catch (...) {
  return CurrentRegexExceptionToStatus(
      "regular expression replacement ran out of memory",
      "regular expression replacement failed unexpectedly");
}

StatusOr<std::string_view> ReplaceCheckedRegexView(std::string_view input,
                                                   std::string_view pattern,
                                                   std::string_view replacement,
                                                   std::string* scratch,
                                                   bool byte_mode) {
  if (!scratch)
    return StatusError(StatusCode::kInvalidArgument,
                       "null scratch buffer in regular expression replacement");
  return ReplaceCheckedRegexInto(
      input, pattern, replacement, byte_mode,
      {scratch, [](void* ctx, size_t n) -> StatusOr<char*> {
         auto& out = *static_cast<std::string*>(ctx);
         out.resize(n);
         return out.data();
       }});
}

StatusOr<std::string> ReplaceCheckedRegex(std::string_view input,
                                          std::string_view pattern,
                                          std::string_view replacement,
                                          bool byte_mode) try {
  std::string scratch;
  ASSIGN_OR_RETURN(std::string_view, view,
                   ReplaceCheckedRegexView(input, pattern, replacement,
                                           &scratch, byte_mode));
  if (!scratch.empty() && view.data() == scratch.data() &&
      view.size() == scratch.size()) {
    return scratch;
  }
  return std::string(view);
} catch (...) {
  return CurrentRegexExceptionToStatus(
      "regular expression replacement ran out of memory",
      "regular expression replacement failed unexpectedly");
}

bool RegexEngineHasRe2ForTest() noexcept {
#ifdef TINYLAMB_HAVE_RE2
  return true;
#else
  return false;
#endif
}

size_t ReplacementProgramFullCompilesForTest() {
  return g_replacement_full_compiles;
}

RegexTlsCacheSnapshot CurrentThreadRegexCacheStatsForTest() noexcept {
  const auto& byte_st = regex_guard_detail::PatternCacheState<
      &regex_guard_detail::BytePatternTransform>::ThreadLocal();
  const auto& utf8_st = regex_guard_detail::PatternCacheState<
      &regex_guard_detail::Utf8PatternTransform>::ThreadLocal();
  const auto& rep_st = TlsCache<ReplacementCacheEntry>();
  const auto& con_st = TlsCache<SearchProgram>();
  return {
      .byte_pattern = {.entries = byte_st.entries.size(),
                       .bytes = byte_st.used_bytes},
      .utf8_pattern = {.entries = utf8_st.entries.size(),
                       .bytes = utf8_st.used_bytes},
      .replacement = {.entries = rep_st.entries.size(),
                      .bytes = rep_st.used_bytes},
      .contains = {.entries = con_st.entries.size(),
                   .bytes = con_st.used_bytes},
  };
}

}  // namespace tinylamb
