import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_8c2ed63b0f
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup

namespace V1
theorem count_filter_eq (b : List Nat) (x k : Nat) :
    (b.filter (fun y => y == x)).count k = if x == k then b.count k else 0 := by
  by_cases h : x == k
  · have hxk : x = k := beq_iff_eq.mp h
    subst x
    simp
  · have hz : (b.filter (fun y => y == x)).count k = 0 := by
      rw [List.count_eq_zero]
      intro hm
      have hmem := (List.mem_filter.mp hm).2
      have hxk : x = k := (beq_iff_eq.mp hmem).symm
      exact h (beq_iff_eq.mpr hxk)
    rw [hz]
    simp [h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_8c2ed63b0f
