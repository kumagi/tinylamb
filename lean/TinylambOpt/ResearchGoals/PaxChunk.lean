import TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics
import TinylambOpt.ResearchGoals.PaxChunk.FixedWidthBranchless
import TinylambOpt.ResearchGoals.PaxChunk.DictionaryAndLutLowering
import TinylambOpt.ResearchGoals.PaxChunk.ExceptionPatchTwoPass
import TinylambOpt.ResearchGoals.PaxChunk.FloatBitOrderAndJoinProbe
import TinylambOpt.ResearchGoals.PaxChunk.Schemes
import TinylambOpt.ResearchGoals.PaxChunk.JitExecutionBridge
import TinylambOpt.ResearchGoals.PaxChunk.CompressedJit

/-!
# PaxChunk / LSTable Compression & Branchless Execution Goals

Umbrella module importing:
- the 5 foundational specification files (`NullAndMaskSemantics` .. `FloatBitOrderAndJoinProbe`),
- the 7 per-scheme specification files (`Schemes.*`, covering all 68 `PaxChunk::Scheme`
  encodings `0 = kPlain` through `67 = kDeltaFastPfor`),
- `JitExecutionBridge` (verifying Tinylamb's current LLVM ORC JIT execution layer over
  decoded `PaxChunk` / `LSTable` columns), and
- `CompressedJit` (compressed-run JIT propositions for all 68 schemes across Tiers T1–T4).
-/
