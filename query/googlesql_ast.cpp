/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/googlesql_ast.hpp"

#include <charconv>
#include <cstddef>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"

namespace tinylamb {
namespace {

constexpr size_t kNpos = std::string_view::npos;

bool ParseLocation(std::string& label, size_t* start, size_t* end) {
  // Minimum " [n-m]" is 6 bytes; guards label.size() - 2 against underflow.
  if (label.size() < 6 || label.back() != ']') {
    return false;
  }
  const size_t open = label.rfind(" [");
  const size_t dash = label.rfind('-', label.size() - 2);
  if (open == kNpos || dash == kNpos || dash < open + 2) {
    return false;
  }
  const char* first = label.data() + open + 2;
  const char* mid = label.data() + dash;
  const char* last = label.data() + label.size() - 1;
  size_t s = 0, e = 0;
  const auto sr = std::from_chars(first, mid, s);
  const auto er = std::from_chars(mid + 1, last, e);
  if (sr.ec != std::errc() || sr.ptr != mid || er.ec != std::errc() ||
      er.ptr != last || e < s) {
    return false;
  }
  *start = s;
  *end = e;
  label.resize(open);
  return true;
}

std::unique_ptr<GoogleSqlAstNode> ParseNode(std::string label) {
  auto node = std::make_unique<GoogleSqlAstNode>();
  ParseLocation(label, &node->start, &node->end);
  const size_t open = label.find('(');
  if (open != kNpos && label.back() == ')') {
    node->kind = label.substr(0, open);
    while (!node->kind.empty() &&
           (node->kind.back() == ' ' || node->kind.back() == '\t')) {
      node->kind.pop_back();
    }
    node->detail = label.substr(open + 1, label.size() - open - 2);
  } else {
    node->kind = std::move(label);
  }
  return node;
}

// True when a dump line is split mid-literal or has unbalanced structural
// parentheses (skipping quoted spans such as backticked `a(`).
bool LabelContinues(std::string_view label) {
  const size_t first = label.find_first_not_of(' ');
  if (first == kNpos) {
    return false;
  }
  label.remove_prefix(first);
  if (label.starts_with("StringLiteral(") ||
      label.starts_with("StringLiteralComponent(") ||
      label.starts_with("BytesLiteral(") ||
      label.starts_with("BytesLiteralComponent(")) {
    size_t i = label.find('(') + 1;
    bool raw = false;  // Only r/R is raw; b/B still interprets escapes.
    while (i < label.size() && (label[i] == 'r' || label[i] == 'R' ||
                                label[i] == 'b' || label[i] == 'B')) {
      raw = raw || label[i] == 'r' || label[i] == 'R';
      ++i;
    }
    if (i >= label.size()) {
      return true;
    }
    const char q = label[i];
    if (q != '\'' && q != '"') {
      return false;
    }
    const bool triple =
        i + 2 < label.size() && label[i + 1] == q && label[i + 2] == q;
    for (i += triple ? 3 : 1; i < label.size(); ++i) {
      if (!raw && label[i] == '\\') {
        ++i;
      } else if (label[i] == q &&
                 (!triple || (i + 2 < label.size() && label[i + 1] == q &&
                              label[i + 2] == q))) {
        return false;
      }
    }
    return true;
  }
  size_t open = 0, close = 0;
  for (size_t i = 0; i < label.size(); ++i) {
    const char c = label[i];
    if (c == '\'' || c == '"' || c == '`') {
      for (++i; i < label.size() && label[i] != c; ++i) {
        if (label[i] == '\\') {
          ++i;
        }
      }
    } else if (c == '(') {
      ++open;
    } else if (c == ')') {
      ++close;
    }
  }
  return open > close;
}

std::string_view NextLine(std::string_view dump, size_t* cursor) {
  size_t end = dump.find('\n', *cursor);
  if (end == kNpos) {
    end = dump.size();
  }
  std::string_view line = dump.substr(*cursor, end - *cursor);
  if (!line.empty() && line.back() == '\r') {
    line.remove_suffix(1);
  }
  *cursor = end + 1;
  return line;
}

}  // namespace

const GoogleSqlAstNode* GoogleSqlAstNode::Child(std::string_view child_kind,
                                                size_t occurrence) const {
  for (const auto& child : children) {
    if (child->kind == child_kind && occurrence-- == 0) {
      return child.get();
    }
  }
  return nullptr;
}

std::vector<const GoogleSqlAstNode*> GoogleSqlAstNode::Children(
    std::string_view child_kind) const {
  std::vector<const GoogleSqlAstNode*> result;
  result.reserve(children.size());
  for (const auto& child : children) {
    if (child->kind == child_kind) {
      result.push_back(child.get());
    }
  }
  return result;
}

StatusOr<std::unique_ptr<GoogleSqlAstNode>> GoogleSqlAstParser::Parse(
    std::string_view dump) {
  std::unique_ptr<GoogleSqlAstNode> root;
  std::vector<GoogleSqlAstNode*> parents;
  size_t prev_depth = 0, cursor = 0;
  while (cursor < dump.size()) {
    std::string line(NextLine(dump, &cursor));
    if (line.empty()) {
      continue;
    }
    while (LabelContinues(line) && cursor < dump.size()) {
      line.push_back('\n');
      line.append(NextLine(dump, &cursor));
    }
    if (LabelContinues(line)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "malformed AST dump: unterminated continued line");
    }
    const size_t spaces = line.find_first_not_of(' ');
    if (spaces == kNpos || spaces % 2 != 0) {
      return StatusError(StatusCode::kInvalidArgument,
                         "malformed AST dump indentation");
    }
    const size_t depth = spaces / 2;
    if (depth >= kMaxGoogleSqlAstDepth) {
      return StatusError(StatusCode::kInvalidArgument,
                         "GoogleSQL AST depth limit exceeded");
    }
    auto node = ParseNode(line.substr(spaces));
    GoogleSqlAstNode* raw = node.get();
    if (depth == 0) {
      if (root) {
        return StatusError(StatusCode::kInvalidArgument,
                           "malformed AST dump: multiple root nodes");
      }
      root = std::move(node);
    } else {
      if (depth > parents.size() || depth > prev_depth + 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "malformed AST dump: depth jump");
      }
      parents[depth - 1]->children.push_back(std::move(node));
    }
    if (parents.size() <= depth) {
      parents.resize(depth + 1);
    }
    parents[depth] = raw;
    prev_depth = depth;
  }
  if (!root) {
    return StatusError(StatusCode::kInvalidArgument,
                       "malformed AST dump: no root node");
  }
  return root;
}

}  // namespace tinylamb
