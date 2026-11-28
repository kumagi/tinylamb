import TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_11164415f0
open TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

namespace V1
theorem readyIds_cons (rs : List Report) (start count : Nat) (h : (lookup rs start).isSome = true) :
    readyIds rs start (count + 1) = start :: readyIds rs (start + 1) count := by
  unfold readyIds
  rw [← List.range'_eq_map_range (s := start) (n := count + 1)]
  rw [← List.range'_eq_map_range (s := start + 1) (n := count)]
  rw [List.range'_succ]
  simp [h]

theorem readyIds_nil_of_none (rs : List Report) (start count : Nat)
    (h : (lookup rs start).isSome = false) : readyIds rs start count = [] := by
  unfold readyIds
  cases count with
  | zero => simp
  | succ n =>
      rw [List.range_succ_eq_map]
      simp [h]

theorem readyIds_length_le (rs : List Report) (start count : Nat) :
    (readyIds rs start count).length ≤ count := by
  have h := (List.takeWhile_prefix (p := fun i => (lookup rs i).isSome)
      (l := (List.range count).map (start + ·))).length_le
  simpa [readyIds] using h

theorem lookup_append_of_isSome (a b : List Report) (i : Nat) (h : (lookup a i).isSome = true) :
    lookup (a ++ b) i = lookup a i := by
  unfold lookup at *
  rw [List.find?_append]
  cases hfa : a.find? (fun q => q.1 == i) with
  | none => simp [hfa] at h
  | some r => simp [hfa]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_11164415f0
