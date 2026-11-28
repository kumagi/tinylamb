import TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_5a12979b87
open TinylambOpt.ResearchGoals.ResourcePolicies.CheckpointRetention

namespace V1
theorem sweep_contains_eq (disk : List Nat) (roots : List Generation)
    {g : Generation} (hg : g ∈ roots) {f : Nat} (hf : f ∈ g.files) :
    (sweep disk roots).contains f = disk.contains f := by
  have hprop : (f ∈ sweep disk roots) ↔ f ∈ disk := by
    constructor
    · intro hmem
      exact (List.mem_filter.mp hmem).1
    · intro hmem
      exact List.mem_filter.mpr ⟨hmem, List.any_eq_true.mpr ⟨g, hg, by
        change List.elem f g.files = true
        rw [List.elem_eq_mem]
        simp [hf]⟩⟩
  change List.elem f (sweep disk roots) = List.elem f disk
  apply Bool.eq_iff_iff.mpr
  constructor
  · intro h
    rw [List.elem_eq_mem] at h
    have hm : f ∈ disk := hprop.mp (of_decide_eq_true h)
    rw [List.elem_eq_mem]
    simp [hm]
  · intro h
    rw [List.elem_eq_mem] at h
    have hm : f ∈ sweep disk roots := hprop.mpr (of_decide_eq_true h)
    rw [List.elem_eq_mem]
    simp [hm]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_5a12979b87
