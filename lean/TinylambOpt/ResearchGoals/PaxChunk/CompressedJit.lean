import TinylambOpt.ResearchGoals.PaxChunk.CompressedJit.Tier1DirectSimd
import TinylambOpt.ResearchGoals.PaxChunk.CompressedJit.Tier2StructuralFusion
import TinylambOpt.ResearchGoals.PaxChunk.CompressedJit.Tier3PipelinedDecode
import TinylambOpt.ResearchGoals.PaxChunk.CompressedJit.Tier4SequentialBoundary

/-!
# PaxChunk Compressed-Run JIT Research Goals (T1–T4)

Umbrella module aggregating compressed-run JIT propositions for all 68
`PaxChunk::Scheme` encodings (`0..67`), organized by JIT-ability tier:
- `Tier1DirectSimd` (20 schemes): direct SIMD/arithmetic on compressed representation
- `Tier2StructuralFusion` (16 schemes): structural fusion (RLE / exception overlay / inverted index / PLA)
- `Tier3PipelinedDecode` (18 schemes + barrier): fused register-pipelined decode + eval
- `Tier4SequentialBoundary` (14 schemes + barrier): sequential boundary, impossibilities & salvageable sub-ops
-/

-- C++ references to this model or its proof.
-- - src/table/pax_chunk/pax_chunk_scheme.h (`PaxChunk::Scheme` enum, 68 encodings `0..67`)
-- - src/table/pax_chunk/pax_chunk_aggregate.cpp (`TryFastPredicateMask`, `FastColumnSum`)
-- - src/table/pax_chunk/pax_chunk_scan.cpp (compressed scan fast paths)
-- - src/table/fragment/fragment.cpp (`ExecuteLSTableFragment`, `Runtime::kNative` / `kWasm`)
-- - src/expression/jit.cpp (current post-decode LLVM ORC JIT execution)
