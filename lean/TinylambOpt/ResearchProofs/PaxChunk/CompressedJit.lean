import TinylambOpt.ResearchProofs.PaxChunk.CompressedJit.Tier1DirectSimd
import TinylambOpt.ResearchProofs.PaxChunk.CompressedJit.Tier2StructuralFusion
import TinylambOpt.ResearchProofs.PaxChunk.CompressedJit.Tier3PipelinedDecode
import TinylambOpt.ResearchProofs.PaxChunk.CompressedJit.Tier4SequentialBoundary

/-!
# Proofs for `PaxChunk.CompressedJit` (All 68 Schemes + 2 Impossibility Barriers = 70 Theorems)

Umbrella module aggregating machine-checked proofs (zero `sorry`) of all 70
compressed-run JIT propositions across Tiers T1–T4:
- `Tier1DirectSimd`: 20 theorems
- `Tier2StructuralFusion`: 16 theorems
- `Tier3PipelinedDecode`: 19 theorems (18 schemes + `T3_DeltaLaneLocalPredicateImpossible`)
- `Tier4SequentialBoundary`: 15 theorems (14 schemes + `T4_VariableBitOffsetBlocksFixedStrideSimd`)
-/

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- table/pax_chunk/pax_chunk_scan.cpp
-- expression/jit.hpp
-- expression/jit.cpp
