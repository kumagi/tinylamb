/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/regex_guard.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <bitset>
#include <charconv>
#include <cstring>
#include <iterator>
#include <limits>
#include <locale>
#include <memory>
#include <mutex>
#include <new>
#include <stdexcept>
#include <utility>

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

size_t EstimateEntryBytes(size_t base_size, size_t str_bytes,
                          size_t nfa_len) noexcept {
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  size_t bytes = base_size + (size_t{1} << 10);
  AddSat(bytes, str_bytes);
  AddSat(bytes, nfa_len > kMax / 16 ? kMax : nfa_len * 16);
  return bytes;
}

template <typename Entry, typename Pred>
Entry* FindTlsLruEntry(regex_guard_detail::TlsLruCacheState<Entry>& state,
                       Pred&& pred) {
  for (Entry& entry : state.entries) {
    if (pred(entry)) {
      entry.stamp = ++state.clock;
      return &entry;
    }
  }
  return nullptr;
}

template <typename Entry, typename EntryFactory>
Entry* InsertTlsLruEntry(regex_guard_detail::TlsLruCacheState<Entry>& state,
                         size_t bytes, EntryFactory&& make_entry) {
  if (bytes > kRegexTlsCacheMaxBytes || kRegexTlsCacheMaxEntries == 0) {
    return nullptr;
  }
  while (!state.entries.empty() &&
         (state.entries.size() >= kRegexTlsCacheMaxEntries ||
          state.used_bytes + bytes > kRegexTlsCacheMaxBytes)) {
    auto it = std::min_element(
        state.entries.begin(), state.entries.end(),
        [](const auto& a, const auto& b) { return a.stamp < b.stamp; });
    state.used_bytes -= it->bytes;
    *it = std::move(state.entries.back());
    state.entries.pop_back();
  }
  Entry entry = make_entry();
  entry.bytes = bytes;
  entry.stamp = ++state.clock;
  state.entries.push_back(std::move(entry));
  state.used_bytes += bytes;
  return &state.entries.back();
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

char ControlEscapeChar(char e) noexcept {
  const size_t i = std::string_view("ntrfv").find(e);
  return i == std::string_view::npos ? '\0' : "\n\t\r\f\v"[i];
}

CharSet EscapeCharSet(char e) noexcept {
  CharSet set;
  const bool neg = (e == 'D' || e == 'W' || e == 'S');
  const char k = neg ? static_cast<char>(e + 32) : e;
  if (k == 'd' || k == 'w' || k == 's') {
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
    return neg ? ~set : set;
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
  bool ignore_case = false;
  bool dotall = false;
  bool multiline = false;
  bool ungreedy = false;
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

bool TryParseBraceQuantifier(std::string_view pat, size_t& pos, int& min_rep,
                             int& max_rep, int max_value) noexcept {
  if (pos >= pat.size() || pat[pos] != '{') {
    return false;
  }
  const char* const end = pat.data() + pat.size();
  auto parse_num = [&](const char*& p, int& out) -> bool {
    uint64_t val = 0;
    const auto [ptr, ec] = std::from_chars(p, end, val);
    if (ec != std::errc() || val > static_cast<uint64_t>(max_value)) {
      return false;
    }
    p = ptr;
    out = static_cast<int>(val);
    return true;
  };
  const char* p = pat.data() + pos + 1;
  int lo = 0;
  if (!parse_num(p, lo)) {
    return false;
  }
  int hi = lo;
  if (p < end && *p == ',') {
    ++p;
    if (p < end && *p == '}') {
      hi = -1;
    } else if (!parse_num(p, hi)) {
      return false;
    }
  }
  if (p >= end || *p != '}' || (hi != -1 && hi < lo)) {
    return false;
  }
  pos = static_cast<size_t>(p - pat.data()) + 1;
  min_rep = lo;
  max_rep = hi;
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
  } else if (!saw_brace ||
             !TryParseBraceQuantifier(pat, pos, lo, hi, max_brace)) {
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
    uint8_t min_rep = 1;
    uint8_t max_rep = 1;  // 255 = unbounded
    int excluded_byte = -1;
    uint8_t capture_id = 0;
    std::string literal{};
    CharSet charset{};
  };

  static void AppendLitStep(std::vector<Step>& out, std::string lit, bool opt,
                            size_t merge_floor = 0) {
    if (!opt && out.size() > merge_floor && out.back().kind == Kind::kLit &&
        out.back().min_rep == 1) {
      out.back().literal += lit;
      return;
    }
    out.push_back({Kind::kLit,
                   static_cast<uint8_t>(opt ? 0 : 1),
                   1,
                   -1,
                   0,
                   std::move(lit),
                   {}});
  }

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
    vm.accept_prefix_ = p.accept_prefix;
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
    return vm.Match("", empty_caps) ? std::nullopt
                                    : std::optional<LinearPrefixVM>(vm);
  }

  bool Match(std::string_view input,
             std::array<std::string_view, 10>& captures) const noexcept {
    captures.fill("");
    std::array<size_t, 10> cap_starts{};
    if (!ExecuteFrom(0, 0, input, cap_starts, captures)) {
      return false;
    }
    captures[0] = input;
    return true;
  }

 private:
  struct Parser {
    std::string_view pat;
    size_t pos = 0;
    uint8_t next_capture = 1;
    size_t opt_count = 0;
    bool saw_end_anchor = false;
    bool accept_prefix = false;
    size_t depth = 0;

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
      steps.push_back({Kind::kClass,
                       static_cast<uint8_t>((q == '?' || q == '*') ? 0 : 1),
                       static_cast<uint8_t>((q == '+' || q == '*') ? 255 : 1),
                       excluded,
                       0,
                       {},
                       cs});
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
        if (c == '$' || (!end_on_rparen && pos + 8 == n &&
                         pat.substr(pos, 8) == R"([\s\S]*$)")) {
          if (end_on_rparen || (c == '$' && pos + 1 != n)) {
            return false;
          }
          accept_prefix = (c != '$');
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
          } else if (base > merge_floor && steps.size() > base &&
                     steps[base - 1].kind == Kind::kLit &&
                     steps[base - 1].min_rep == 1 &&
                     steps[base].kind == Kind::kLit &&
                     steps[base].min_rep == 1) {
            steps[base - 1].literal += steps[base].literal;
            steps.erase(steps.begin() + static_cast<ptrdiff_t>(base));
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
        if (q == '+' || q == '*') {
          cs.set(UByte(lit));
          PushClass(steps, cs, q);
        } else {
          AppendLitStep(steps, std::string(1, lit), q == '?', merge_floor);
          opt_count += (q == '?') ? 1 : 0;
        }
      }
      return !end_on_rparen;
    }
  };

  bool ExecuteFrom(size_t step_idx, size_t pos, std::string_view input,
                   std::array<size_t, 10>& cap_starts,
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
          if (ExecuteFrom(step_idx + 1, pos + m, input, cap_starts, captures)) {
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
    return accept_prefix_ || pos == n;
  }

  std::vector<Step> steps_;
  bool accept_prefix_ = false;
};

#ifdef TINYLAMB_HAVE_RE2
constexpr size_t kRe2MaxMemBytes = size_t{64} << 10;

std::optional<std::string> LinearPattern(std::string_view pattern) {
  std::string result;
  result.reserve(pattern.size());
  bool in_class = false;
  for (size_t i = 0; i < pattern.size(); ++i) {
    const char c = pattern[i];
    if (UByte(c) >= 128 || pattern.substr(i, 2) == "[:") {
      return std::nullopt;
    }
    if (!in_class && pattern.substr(i, 6) == R"([\s\S])") {
      result += "(?s:.)";
      i += 5;
      continue;
    }
    if (c == '\\') {
      if (++i == pattern.size() || IsAsciiAlnum(pattern[i])) {
        return std::nullopt;
      }
      result.append({'\\', pattern[i]});
      continue;
    }
    if (!in_class && c == '[') {
      const size_t first =
          (i + 1 < pattern.size() && pattern[i + 1] == '^') ? i + 2 : i + 1;
      if (first < pattern.size() && pattern[first] == ']') {
        return std::nullopt;
      }
      in_class = true;
    } else if (in_class && c == ']') {
      in_class = false;
    } else if (c == '.' && !in_class) {
      return std::nullopt;
    }
    result.push_back(c);
  }
  return result;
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
      in_class = (c != ']');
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

StatusOr<std::regex> CompileModeRegex(std::string_view pattern,
                                      bool byte_mode) {
  return byte_mode ? CompileCheckedRegex(std::string(pattern))
                   : CompileCheckedUtf8Regex(std::string(pattern));
}

struct ReplacementProgram {
  std::optional<std::regex> compiled;
  std::string format;
  std::vector<RewritePiece> rewrite_pieces;
  std::optional<uint8_t> single_capture;
  uint8_t nsubmatch = 0;
  std::optional<LinearPrefixVM> prefix_vm;
  bool has_dot = false;
#ifdef TINYLAMB_HAVE_RE2
  std::unique_ptr<RE2> linear;
  bool anchored_both = false;
#endif
};

StatusOr<std::string_view> ApplyRewriteOrCapture(
    const ReplacementProgram& prog,
    const std::array<std::string_view, 10>& captures, std::string* out) {
  if (prog.single_capture.has_value()) {
    return captures[*prog.single_capture];
  }
  out->clear();
  size_t total = 0;
  for (const RewritePiece& p : prog.rewrite_pieces) {
    const size_t bytes =
        p.is_capture ? captures[p.capture_index].size() : p.literal.size();
    if (bytes > out->max_size() - total) {
      return StatusError(StatusCode::kTooBigData,
                         "regular expression replacement is too large");
    }
    total += bytes;
  }
  out->reserve(total);
  for (const RewritePiece& p : prog.rewrite_pieces) {
    out->append(p.is_capture ? captures[p.capture_index] : p.literal);
  }
  return std::string_view(*out);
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
  std::unique_ptr<RE2> linear;
  bool anchored_both = false;
  if (const auto lp = LinearPattern(pattern)) {
    RE2::Options opts;
    opts.set_encoding(RE2::Options::EncodingLatin1);
    opts.set_log_errors(false);
    opts.set_max_mem(static_cast<int64_t>(kRe2MaxMemBytes));
    auto cand = std::make_unique<RE2>(*lp, opts);
    if (cand->ok() && !RE2::FullMatch("", *cand)) {
      if (const int nc = cand->NumberOfCapturingGroups(); nc >= 0) {
        mark_count = static_cast<size_t>(nc);
        anchored_both = IsAnchoredSingleMatchPattern(pattern);
        linear = std::move(cand);
        need_std_regex = false;
      }
    }
  }
#endif
  if (need_std_regex) {
    ASSIGN_OR_RETURN(std::regex, re, CompileModeRegex(pattern, byte_mode));
    mark_count = re.mark_count();
    compiled.emplace(std::move(re));
  }

  std::string format;
  format.reserve(replacement.size() * 2);
  std::vector<RewritePiece> pieces;
  pieces.reserve(replacement.size());
  uint8_t nsubmatch = 0;
  for (size_t i = 0; i < replacement.size(); ++i) {
    const char c = replacement[i];
    char lit = c;
    if (c == '$') {
      format += "$$";
    } else if (c != '\\') {
      format.push_back(c);
    } else if (++i == replacement.size()) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "trailing backslash in regular expression replacement");
    } else if (const char esc = replacement[i]; esc == '\\') {
      format.push_back('\\');
      lit = '\\';
    } else if (esc >= '0' && esc <= '9' &&
               std::cmp_less_equal(esc - '0', mark_count)) {
      const auto idx = static_cast<uint8_t>(esc - '0');
      nsubmatch = std::max<uint8_t>(nsubmatch, idx + 1U);
      pieces.push_back({true, idx, {}});
      format += (esc == '0') ? "$&" : (std::string("$0") + esc);
      continue;
    } else {
      return StatusError(StatusCode::kInvalidArgument,
                         "invalid regular expression replacement escape");
    }
    if (!pieces.empty() && !pieces.back().is_capture) {
      pieces.back().literal.push_back(lit);
    } else {
      pieces.push_back({false, 0, std::string(1, lit)});
    }
  }
#ifdef TINYLAMB_HAVE_RE2
  if (linear != nullptr) {
    std::string error;
    if (!linear->CheckRewriteString(replacement, &error)) {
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
      .format = std::move(format),
      .rewrite_pieces = std::move(pieces),
      .single_capture = single_capture,
      .nsubmatch = nsubmatch,
      .prefix_vm = LinearPrefixVM::TryCompile(pattern, mark_count),
      .has_dot = pattern.find('.') != std::string_view::npos,
#ifdef TINYLAMB_HAVE_RE2
      .linear = std::move(linear),
      .anchored_both = anchored_both,
#endif
  };
}

struct ReplacementCacheState {
  struct Entry {
    std::string pattern;
    std::string replacement;
    bool byte_mode = false;
    ReplacementProgram program;
    size_t bytes = 0;
    uint64_t stamp = 0;
  };
  using State = regex_guard_detail::TlsLruCacheState<Entry>;
  static State& ThreadLocal() {
    static thread_local State state;
    return state;
  }
};

StatusOr<ReplacementProgram*> LookupOrCompileReplacement(
    std::string_view pattern, std::string_view replacement, bool byte_mode,
    std::optional<ReplacementProgram>* temporary) {
  auto& state = ReplacementCacheState::ThreadLocal();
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
      sizeof(ReplacementCacheState::Entry),
      pattern.size() + replacement.size() + compiled.format.size(),
      compiled.compiled.has_value() ? pattern.size() : 0);
  for (const RewritePiece& p : compiled.rewrite_pieces) {
    AddSat(bytes, sizeof(RewritePiece) + p.literal.size());
  }
#ifdef TINYLAMB_HAVE_RE2
  if (compiled.linear != nullptr) {
    AddSat(bytes, kRe2MaxMemBytes);
  }
#endif
  if (auto* cached = InsertTlsLruEntry(state, bytes, [&] {
        return ReplacementCacheState::Entry{
            .pattern = std::string(pattern),
            .replacement = std::string(replacement),
            .byte_mode = byte_mode,
            .program = std::move(compiled),
            .bytes = 0,
            .stamp = 0};
      })) {
    return &cached->program;
  }
  return &temporary->emplace(std::move(compiled));
}

// Lean proofs:
//   - lean/TinylambOpt/RegexMandatoryLiteral.lean (mandatory_search_sound)
//   - lean/TinylambOpt/RegexBitsetNfa.lean +
//     lean/TinylambOpt/ThompsonSearch.lean (compiled_search_iff)
struct BitsetThompsonNfa {
  static constexpr size_t kMaxStates = 64;
  uint64_t start_mask{0};
  uint64_t accept_mask{0};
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
};

struct ContainsCompiler {
  std::string_view pat;
  size_t pos = 0;
  size_t depth = 0;
  bool aborted = false;
  size_t num_states = 0;
  std::array<uint64_t, 64> eps_adj{};
  std::array<uint8_t, 64> consume_target{};
  std::array<uint64_t, 128> byte_consume_mask{};

  struct Frag {
    Frag() = default;
    Frag(uint8_t en, uint8_t ex, bool ok = true, bool anchor = false,
         bool pure = false, std::vector<std::string> l = {})
        : entry(en),
          exit(ex),
          nfa_ok(ok),
          is_anchor(anchor),
          pure_lit(pure),
          lits(std::move(l)) {}
    uint8_t entry = 0;
    uint8_t exit = 0;
    bool nfa_ok = true;
    bool is_anchor = false;
    bool pure_lit = false;
    std::vector<std::string> lits{};
  };

  std::optional<uint8_t> NewState() noexcept {
    return num_states < 64 ? std::optional<uint8_t>(num_states++)
                           : std::nullopt;
  }
  Frag EmptyFrag(std::vector<std::string> lits = {}) {
    const auto s = NewState();
    return s ? Frag{*s, *s, true, false, false, std::move(lits)}
             : Frag{0, 0, false, false, false, std::move(lits)};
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
    uint8_t cur = first.value_or(0);
    bool ok = first.has_value();
    for (size_t i = 0; ok && i < s.size(); ++i) {
      const auto next = NewState();
      if (!next) {
        ok = false;
      } else {
        byte_consume_mask[UByte(s[i])] |= uint64_t{1} << cur;
        consume_target[cur] = *next;
        cur = *next;
      }
    }
    return {first.value_or(0), cur, ok, false, true, {std::move(s)}};
  }
  Frag EmitCharSet(const CharSet& cs) {
    const auto u = NewState(), v = NewState();
    if (!u || !v) {
      return {0, 0, false};
    }
    for (size_t b = 0; b < 128; ++b) {
      if (cs.test(b)) {
        byte_consume_mask[b] |= uint64_t{1} << *u;
      }
    }
    consume_target[*u] = *v;
    return {*u, *v, true};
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
      return {0, 0, false, false, false, std::move(lits)};
    }
    eps_adj[*e] |=
        (uint64_t{1} << sub.entry) | (skip ? (uint64_t{1} << *x) : 0);
    eps_adj[sub.exit] |=
        (uint64_t{1} << *x) | (loop ? (uint64_t{1} << sub.entry) : 0);
    return {*e, *x, true, false, false, std::move(lits)};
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
    return {e.value_or(0), x.value_or(0), ok, false, false, std::move(common)};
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
    const size_t atom_end = pos;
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
      if (pos < pat.size() && IsQuantStart(pat[pos])) {
        return Abort();
      }
      return WrapRepeat(atom, lo == 0, hi < 0, std::move(lits));
    }
    if (((hi >= 0) ? hi : lo + 1) > 8 || !atom.nfa_ok) {
      return {0, 0, false, false, false, std::move(lits)};
    }
    if (lo == 0 && hi == 0) {
      return EmptyFrag(std::move(lits));
    }
    const size_t saved_pos = pos;
    auto copy = [&](bool first) {
      if (first) {
        return atom;
      }
      const auto full = pat;
      pat = full.substr(0, atom_end);
      pos = atom_start;
      Frag sub = ParseAtom();
      pat = full;
      return sub;
    };
    Frag cur = EmptyFrag();
    for (int i = 0; cur.nfa_ok && i < lo; ++i) {
      Link(cur, copy(i == 0));
    }
    if (cur.nfa_ok && hi < 0) {
      Link(cur, WrapRepeat(copy(lo == 0), true, true, {}));
    } else {
      for (int i = lo; cur.nfa_ok && i < hi; ++i) {
        Link(cur, WrapRepeat(copy(i == 0), true, false, {}));
      }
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
      return {0, 0, false, true};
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

struct ContainsProgram {
  std::string pattern;
  std::regex regex;
  std::string mandatory_literal{};
  std::optional<BitsetThompsonNfa> nfa{std::nullopt};
  size_t bytes{0};
  uint64_t stamp{0};
};

struct ContainsCacheState {
  using State = regex_guard_detail::TlsLruCacheState<ContainsProgram>;
  static State& ThreadLocal() {
    static thread_local State state;
    return state;
  }
};

ContainsProgram BuildContainsProgram(std::string_view pattern,
                                     std::regex compiled_regex) {
  ContainsProgram prog{.pattern = std::string(pattern),
                       .regex = std::move(compiled_regex),
                       .mandatory_literal = {},
                       .nfa = std::nullopt,
                       .bytes = 0,
                       .stamp = 0};
  ContainsCompiler cc{.pat = pattern};
  const auto root = cc.ParseAlt();
  if (!cc.aborted && cc.pos == pattern.size()) {
    for (const std::string& lit : root.lits) {
      if (lit.size() > prog.mandatory_literal.size()) {
        prog.mandatory_literal = lit;
      }
    }
    prog.nfa = cc.Build(root);
  }
  return prog;
}

bool ExecuteContainsProgram(const ContainsProgram& prog,
                            std::string_view input) {
  if (!prog.mandatory_literal.empty() &&
      input.find(prog.mandatory_literal) == std::string_view::npos) {
    return false;
  }
  if (prog.nfa.has_value() && IsAllAscii(input)) {
    return prog.nfa->ContainsAscii(input);
  }
  return std::regex_search(input.begin(), input.end(), prog.regex);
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

StatusOr<std::regex> CompileCheckedPatternImpl(PatternCacheStateBase& state,
                                               const std::string& pattern,
                                               PatternTransformFn transform) {
  try {
    if (auto* hit = FindTlsLruEntry(
            state, [&](const auto& e) { return e.pattern == pattern; })) {
      return hit->compiled;
    }
    if (RegexPatternHasNestedRepetition(pattern)) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "regular expression has nested repetition: " + pattern);
    }
    auto flags = std::regex_constants::ECMAScript;
    const std::string compiled_pattern = transform(pattern, &flags);
    std::regex compiled;
    {
      std::lock_guard<std::mutex> lock(RegexCompileMutex());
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
    InsertTlsLruEntry(
        state,
        EstimateEntryBytes(sizeof(PatternCacheEntry),
                           pattern.size() + compiled_pattern.size(),
                           compiled_pattern.size()),
        [&] {
          return PatternCacheEntry{
              .pattern = pattern, .compiled = compiled, .bytes = 0, .stamp = 0};
        });
    return compiled;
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
                       "invalid regular expression: " + pattern);
  } catch (...) {
    return StatusError(StatusCode::kRuntimeError,
                       "regular expression compilation failed unexpectedly");
  }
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

bool RegexPatternHasNestedRepetition(std::string_view pattern) {
  constexpr int64_t kVar = -1;
  struct Branch {
    int64_t len = 0;
    CharSet first;
    bool nullable = true;
    bool ambiguous = false;
  };
  struct Frame {
    std::vector<Branch> branches;
    Branch cur;
    bool first_done = false;
  };
  std::vector<Frame> groups;
  Branch pending;
  bool pending_var = false;
  bool elem_quantified = false;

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
      if (f.cur.len == kVar || pending.len == kVar ||
          __builtin_add_overflow(f.cur.len, pending.len, &combined)) {
        f.cur.len = kVar;
      } else {
        f.cur.len = combined;
      }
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
        continue;
      }
      const bool wb =
          i + 1 < n && (pattern[i + 1] == 'b' || pattern[i + 1] == 'B');
      CharSet first;
      if (wb) {
        i += 2;
      } else {
        first = ConsumeEscapeCharSet(pattern, i, false);
      }
      note_atom(wb ? 0 : 1, first, wb);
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
            while (i < n && pattern[i] != '>') {
              ++i;
            }
            if (i < n) {
              ++i;
            }
          }
        }
      }
      continue;
    }
    if (c == ')') {
      int64_t len = 0;
      CharSet first;
      bool nullable = true;
      bool var_elem = false;
      bool ambiguous = false;
      if (!groups.empty()) {
        nullable = false;
        flush();
        Frame f = std::move(groups.back());
        groups.pop_back();
        f.branches.push_back(f.cur);
        bool var = false;
        for (const Branch& br : f.branches) {
          if (br.len == kVar) {
            var = true;
            var_elem = true;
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
        Frame& f = groups.back();
        f.branches.push_back(f.cur);
        f.cur = Branch{};
        f.first_done = false;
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

    bool unbounded = false;
    bool exact = false;
    bool can_be_empty = false;
    int64_t repeat = 0;
    size_t qlen = 0;
    if (c == '*' || c == '+') {
      unbounded = true;
      can_be_empty = (c == '*');
      qlen = 1;
    } else if (c == '?') {
      if (elem_quantified) {
        ++i;
        continue;
      }
      can_be_empty = true;
      qlen = 1;
    } else if (c == '{') {
      size_t j = i + 1;
      while (j < n && pattern[j] >= '0' && pattern[j] <= '9') {
        ++j;
      }
      if (j > i + 1) {
        int64_t lo = 0;
        for (size_t d = i + 1; d < j && lo <= (1 << 20); ++d) {
          lo = (lo * 10) + (pattern[d] - '0');
        }
        if (j < n && pattern[j] == '}') {
          exact = true;
          repeat = lo;
          can_be_empty = (lo == 0);
          qlen = j - i + 1;
        } else if (j < n && pattern[j] == ',') {
          size_t k = j + 1;
          while (k < n && pattern[k] >= '0' && pattern[k] <= '9') {
            ++k;
          }
          if (k < n && pattern[k] == '}') {
            unbounded = (k == j + 1);
            can_be_empty = (lo == 0);
            qlen = k - i + 1;
          }
        }
      }
    }
    if (qlen == 0) {
      ++i;
      CharSet first;
      if (c == '.') {
        first.set();
      } else {
        first.set(UByte(c));
      }
      note_atom(1, first, false);
      continue;
    }
    if (unbounded && (pending_var || pending.ambiguous ||
                      (pending.nullable && pending.first.any()))) {
      return true;
    }
    int64_t repeated_len = 0;
    if (!exact || pending.len == kVar ||
        __builtin_mul_overflow(pending.len, repeat, &repeated_len)) {
      pending.len = kVar;
    } else {
      pending.len = repeated_len;
    }
    pending_var = (pending.len == kVar);
    pending.nullable = can_be_empty || pending.nullable;
    elem_quantified = true;
    i += qlen;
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
  if (FastRegexDisabledFlag().load(std::memory_order_relaxed)) {
    ASSIGN_OR_RETURN(std::regex, re,
                     CompileCheckedUtf8Regex(std::string(pattern)));
    return std::regex_search(input.begin(), input.end(), re);
  }
  auto& state = ContainsCacheState::ThreadLocal();
  if (const auto* hit = FindTlsLruEntry(
          state, [&](const auto& slot) { return slot.pattern == pattern; })) {
    return ExecuteContainsProgram(*hit, input);
  }
  ASSIGN_OR_RETURN(std::regex, re,
                   CompileCheckedUtf8Regex(std::string(pattern)));
  ContainsProgram built = BuildContainsProgram(pattern, std::move(re));
  const size_t built_bytes =
      EstimateEntryBytes(sizeof(ContainsProgram),
                         built.pattern.size() + built.mandatory_literal.size(),
                         built.pattern.size());
  if (ContainsProgram* cached = InsertTlsLruEntry(
          state, built_bytes, [&] { return std::move(built); })) {
    return ExecuteContainsProgram(*cached, input);
  }
  return ExecuteContainsProgram(built, input);
} catch (...) {
  return CurrentRegexExceptionToStatus(
      "REGEXP_CONTAINS ran out of memory",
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
  ASSIGN_OR_RETURN(std::regex, compiled, CompileModeRegex(pattern, byte_mode));
  const size_t group = compiled.mark_count();
  if (group > 1) {
    return StatusError(StatusCode::kInvalidArgument,
                       "REGEXP_INSTR supports at most one capturing group");
  }
  auto start = static_cast<size_t>(position - 1);
  if (!byte_mode) {
    start = 0;
    for (int64_t i = 1; i < position && start < input.size(); ++i) {
      start += Utf8SequenceLength(UByte(input[start]));
    }
    if (start >= input.size()) {
      return int64_t{0};
    }
  }
  const char* const begin = input.data();
  const auto flags = start > 0 ? (std::regex_constants::match_prev_avail |
                                  std::regex_constants::match_not_bol)
                               : std::regex_constants::match_default;
  std::cregex_iterator cur(begin + start, begin + input.size(), compiled,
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
  if (byte_mode) {
    return static_cast<int64_t>(boundary - begin) + 1;
  }
  return static_cast<int64_t>(std::count_if(
             begin, boundary,
             [](char ch) { return (UByte(ch) & 0xC0U) != 0x80U; })) +
         1;
} catch (...) {
  return CurrentRegexExceptionToStatus("REGEXP_INSTR ran out of memory",
                                       "REGEXP_INSTR failed");
}

StatusOr<std::string_view> ReplaceCheckedRegexView(std::string_view input,
                                                   std::string_view pattern,
                                                   std::string_view replacement,
                                                   std::string* scratch,
                                                   bool byte_mode) try {
  if (scratch == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null scratch buffer in regular expression replacement");
  }
  if (input.empty()) {
    input = "";
  }
  std::optional<ReplacementProgram> temporary;
  ASSIGN_OR_RETURN(
      ReplacementProgram*, program,
      LookupOrCompileReplacement(pattern, replacement, byte_mode, &temporary));
  if (program->prefix_vm.has_value() &&
      (byte_mode || !program->has_dot || IsAllAscii(input))) {
    std::array<std::string_view, 10> captures{};
    if (!program->prefix_vm->Match(input, captures)) {
      return input;
    }
    return ApplyRewriteOrCapture(*program, captures, scratch);
  }
#ifdef TINYLAMB_HAVE_RE2
  if (program->linear &&
      (byte_mode || !program->has_dot || IsAllAscii(input))) {
    const absl::string_view input_sp(input.data(), input.size());
    if (program->anchored_both) {
      std::array<absl::string_view, 10> submatches{};
      if (!program->linear->Match(input_sp, 0, input_sp.size(),
                                  RE2::ANCHOR_BOTH, submatches.data(),
                                  program->nsubmatch)) {
        return input;
      }
      std::array<std::string_view, 10> captures{};
      for (size_t i = 0; i < program->nsubmatch; ++i) {
        const absl::string_view sub = submatches[i];
        captures[i] = sub.empty() ? std::string_view("")
                                  : std::string_view(sub.data(), sub.size());
      }
      return ApplyRewriteOrCapture(*program, captures, scratch);
    }
    scratch->assign(input.data(), input.size());
    if (RE2::GlobalReplace(
            scratch, *program->linear,
            absl::string_view(replacement.data(), replacement.size())) == 0) {
      return input;
    }
    return std::string_view(*scratch);
  }
#endif
  if (!program->compiled.has_value()) {
    ASSIGN_OR_RETURN(std::regex, re, CompileModeRegex(pattern, byte_mode));
    program->compiled.emplace(std::move(re));
  }
  scratch->clear();
  std::regex_replace(std::back_inserter(*scratch), input.begin(), input.end(),
                     *program->compiled, program->format);
  return std::string_view(*scratch);
} catch (...) {
  return CurrentRegexExceptionToStatus(
      "regular expression replacement ran out of memory",
      "regular expression replacement failed unexpectedly");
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

size_t ReplacementProgramFullCompilesForTest() {
  return g_replacement_full_compiles;
}

RegexTlsCacheSnapshot CurrentThreadRegexCacheStatsForTest() noexcept {
  const auto& byte_st = regex_guard_detail::PatternCacheState<
      &regex_guard_detail::BytePatternTransform>::ThreadLocal();
  const auto& utf8_st = regex_guard_detail::PatternCacheState<
      &regex_guard_detail::Utf8PatternTransform>::ThreadLocal();
  const auto& rep_st = ReplacementCacheState::ThreadLocal();
  const auto& con_st = ContainsCacheState::ThreadLocal();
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
