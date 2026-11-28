import TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_b89e726586
open TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

namespace V1
theorem readyIds_eq_takeWhile_range' (rs : List Report) (start count : Nat) :
    readyIds rs start count = (List.range' start count).takeWhile (fun i => (lookup rs i).isSome) := by
  unfold readyIds
  rw [List.range'_eq_map_range]

theorem readyIds_append_of_complete (rs : List Report) (start a b : Nat)
    (h : (readyIds rs start a).length = a) :
    readyIds rs start (a + b) = readyIds rs start a ++ readyIds rs (start + a) b := by
  rw [readyIds_eq_takeWhile_range' rs start (a + b), readyIds_eq_takeWhile_range' rs start a,
      readyIds_eq_takeWhile_range' rs (start + a) b]
  rw [readyIds_eq_takeWhile_range' rs start a] at h
  have heq : (List.range' start a).takeWhile (fun i => (lookup rs i).isSome) = List.range' start a :=
    List.IsPrefix.eq_of_length (List.takeWhile_prefix (p := fun i => (lookup rs i).isSome)
      (l := List.range' start a)) (by simpa using h)
  rw [← List.range'_append_1, List.takeWhile_append]
  simp [heq]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_b89e726586
