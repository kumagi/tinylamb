import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_f8f3a837fb
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.IntervalCover

namespace V1
theorem mem_expand_iff_cover (rs : List (Nat × Nat)) (k : Nat) :
    k ∈ bag.expand rs ↔ ∃ r ∈ rs, r.1 ≤ k ∧ k < r.1 + r.2 := by
  change k ∈ rs.flatMap (fun (r : Nat × Nat) => (List.range r.2).map (r.1 + ·)) ↔
    ∃ r ∈ rs, r.1 ≤ k ∧ k < r.1 + r.2
  rw [List.mem_flatMap]
  constructor
  · rintro ⟨⟨s, n⟩, hrs, hmem⟩
    rw [List.mem_map] at hmem
    obtain ⟨i, hi, hi_eq⟩ := hmem
    rw [List.mem_range] at hi
    refine ⟨(s, n), hrs, ?_, ?_⟩ <;> omega
  · rintro ⟨⟨s, n⟩, hrs, hsk, hksn⟩
    refine ⟨(s, n), hrs, ?_⟩
    rw [List.mem_map]
    refine ⟨k - s, ?_, ?_⟩
    · rw [List.mem_range]
      omega
    · omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_f8f3a837fb
