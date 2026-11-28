import TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_8897337930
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

theorem lookup_append_of_isSome (a b : List Report) (i : Nat) (h : (lookup a i).isSome = true) :
    lookup (a ++ b) i = lookup a i := by
  unfold lookup at *
  rw [List.find?_append]
  cases hfa : a.find? (fun q => q.1 == i) with
  | none => simp [hfa] at h
  | some r => simp [hfa]

theorem readyIds_prefix_append (old new : List Report) (start count : Nat) :
    readyIds old start count <+: readyIds (old ++ new) start count := by
  induction count generalizing start with
  | zero => simp [readyIds]
  | succ count ih =>
      by_cases h : (lookup old start).isSome = true
      · have happ := lookup_append_of_isSome old new start h
        have h' : (lookup (old ++ new) start).isSome = true := by simpa [happ] using h
        rw [readyIds_cons old start count h, readyIds_cons (old ++ new) start count h']
        rcases ih (start + 1) with ⟨t, ht⟩
        exact ⟨t, by simp [ht]⟩
      · have hnil : readyIds old start (count + 1) = [] := readyIds_nil_of_none old start (count + 1) (by simpa [h])
        rw [hnil]
        exact List.nil_prefix

theorem lookup_isSome_of_readyIds_mem (rs : List Report) (start count i : Nat)
    (hi : i ∈ readyIds rs start count) : (lookup rs i).isSome = true := by
  unfold readyIds at hi
  let P := fun i => (lookup rs i).isSome
  have hall : (((List.range count).map (start + ·)).takeWhile P).all P = true := List.all_takeWhile
  exact (List.all_eq_true.mp hall) i hi

theorem flatMap_lookup_eq_on (L : List Nat) (f g : Nat → Option (List Nat))
    (h : ∀ i ∈ L, f i = g i) :
    L.flatMap (fun i => (f i).getD []) = L.flatMap (fun i => (g i).getD []) := by
  induction L with
  | nil => simp
  | cons i is ih =>
      simp [h i (by simp), ih (fun j hj => h j (by simp [hj]))]

theorem emit_prefix (rs future : List Report) (start count : Nat) :
    emit rs start count <+: emit (rs ++ future) start count := by
  unfold emit
  rcases readyIds_prefix_append rs future start count with ⟨t, ht⟩
  refine ⟨t.flatMap (fun i => (lookup (rs ++ future) i).getD []), ?_⟩
  rw [← ht, List.flatMap_append]
  congr 1
  apply flatMap_lookup_eq_on
  intro i hi
  apply Eq.symm
  apply lookup_append_of_isSome
  apply lookup_isSome_of_readyIds_mem
  exact hi

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_8897337930
