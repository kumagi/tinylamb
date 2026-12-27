/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_LAMB_SSA_CODEGEN_HPP
#define TINYLAMB_EXPRESSION_LAMB_SSA_CODEGEN_HPP

#include <memory>
#include <string_view>

#include "expression/jit_runtime.hpp"
#include "expression/lamb_ssa.hpp"

namespace tinylamb {

// Opaque LLVM-header-free handle to a compiled `LambSsaProgram` module.
class CompiledLambSsaModule {
 public:
  CompiledLambSsaModule() = default;
  explicit CompiledLambSsaModule(std::shared_ptr<const void> impl) noexcept
      : impl_(std::move(impl)) {}

  [[nodiscard]] bool Valid() const noexcept { return impl_ != nullptr; }
  [[nodiscard]] explicit operator bool() const noexcept { return Valid(); }
  [[nodiscard]] void* Address(std::string_view symbol) const noexcept;

 private:
  std::shared_ptr<const void> impl_;
};

[[nodiscard]] bool LambSsaJitEnabled() noexcept;
[[nodiscard]] bool LambSsaHasRuntimeBitcode() noexcept;

#ifdef TINYLAMB_HAS_LLVM
// Single generic LLVM-IR emitter for any verified `LambSsaProgram` (U4d).
// Lowers all structured regions (`Block`, `LoopTile`, `LoopWord64`, `LoopVec`,
// `LoopWhile`, `LoopStateMachine` [AMAC], `LoopRun`, `If`) and automatically
// derives `!alias.scope` / `!noalias`, `MD_prof`, `estimated_trip_count`,
// `nsw`/`nuw`, `align`/`dereferenceable`, and `.bc` runtime calls.
[[nodiscard]] bool EmitLambSsaToLlvm(jit_detail::IrUnit& u,
                                     const LambSsaProgram& prog,
                                     jit_detail::JitCompileTier tier);

[[nodiscard]] std::shared_ptr<const jit_detail::CompiledModuleHandle>
CompileLambSsaProgram(
    const LambSsaProgram& prog,
    jit_detail::JitCompileTier tier = jit_detail::JitCompileTier::kTierA,
    std::string_view dump_tag = {}, const LambSsaOptOptions& opt = {});
#endif

// Optimizes (via `OptimizeLambSsa`) and compiles `prog` through the shared ORC
// JIT engine using `Tier A-Vec` (explicit SIMD) or `Tier A-Scalar` (scalar/AMAC
// loops), returning an empty handle when LLVM is disabled.
[[nodiscard]] CompiledLambSsaModule CompileLambSsaModule(
    const LambSsaProgram& prog,
    jit_detail::JitCompileTier tier = jit_detail::JitCompileTier::kTierA,
    std::string_view dump_tag = {}, const LambSsaOptOptions& opt = {});

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_LAMB_SSA_CODEGEN_HPP
