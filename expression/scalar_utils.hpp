/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_SCALAR_UTILS_HPP
#define TINYLAMB_EXPRESSION_SCALAR_UTILS_HPP

#include <optional>
#include <string>
#include <vector>

#include "expression/expression.hpp"
#include "type/schema.hpp"

namespace tinylamb {

// Exact schema/operator/current-literal identity for bounded, context-free
// scalar caches. Unsupported/context-bearing trees decline. A retained AST
// must snapshot its literals with FreezeScalarBindings first.
[[nodiscard]] std::optional<std::string> ScalarExpressionCacheKey(
    const std::vector<Expression>& expressions, const Schema& schema);

[[nodiscard]] Expression FreezeScalarBindings(const Expression& expression);

// Conservative static check used by filter-order / join-reduction passes to
// decide whether reordering `expr` ahead of a short-circuiting conjunct can
// surface a new runtime evaluation error.
[[nodiscard]] bool AuditIsErrorFreePredicateForOrdering(const Expression& expr,
                                                        const Schema& schema);

// Returns false when compiled stage/JIT evaluation is disabled so differential
// fuzzers and tests can force AST-only reference execution. Controlled either
// via the thread-safe in-process override SetStageEvalDisabledForProcess() or
// via TINYLAMB_JIT_TIER=ast (case-insensitive).
[[nodiscard]] bool StageEvalEnabled() noexcept;

// Thread-safe runtime toggle; prefer over setenv/unsetenv while parallel
// workers are active.
void SetStageEvalDisabledForProcess(bool disabled) noexcept;

}  // namespace tinylamb

#endif
