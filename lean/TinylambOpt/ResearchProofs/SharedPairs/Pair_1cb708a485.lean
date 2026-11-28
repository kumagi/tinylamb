import TinylambOpt.ResearchGoals.ResourcePolicies.ClusteredPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_1cb708a485
open TinylambOpt.ResearchGoals.ResourcePolicies.ClusteredPages

namespace V1
theorem candidate_of_range {lo hi k : Nat} {p : Page}
    (hk : k ∈ p.keys) (hlo : lo ≤ k) (hhi : k ≤ hi) : candidate lo hi p = true := by
  unfold candidate
  simp only [Bool.and_eq_true, Option.any_eq_true]
  have hne : p.keys ≠ [] := List.ne_nil_of_mem hk
  have hmin_some : p.keys.min?.isSome = true := (List.isSome_min?_iff).mpr hne
  have hmax_some : p.keys.max?.isSome = true := (List.isSome_max?_iff).mpr hne
  obtain ⟨mn, hmn⟩ := Option.isSome_iff_exists.mp hmin_some
  obtain ⟨mx, hmx⟩ := Option.isSome_iff_exists.mp hmax_some
  refine ⟨⟨mn, hmn, ?_⟩, ⟨mx, hmx, ?_⟩⟩
  · have hle : mn ≤ k := (List.min?_eq_some_iff.mp hmn).2 k hk
    exact decide_eq_true_iff.mpr (by omega)
  · have hle : k ≤ mx := (List.max?_eq_some_iff.mp hmx).2 k hk
    exact decide_eq_true_iff.mpr (by omega)

theorem rangeRows_append (lo hi : Nat) (xs ys : List Nat) :
    rangeRows lo hi (xs ++ ys) = rangeRows lo hi xs ++ rangeRows lo hi ys := by
  unfold rangeRows
  rw [List.filter_append]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_1cb708a485
