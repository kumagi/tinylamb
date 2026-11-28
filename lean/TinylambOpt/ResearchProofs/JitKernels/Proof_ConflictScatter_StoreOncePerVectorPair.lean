import TinylambOpt.ResearchProofs.SharedPairs.Pair_ba95ea6547
import TinylambOpt.ResearchProofs.SharedPairs.Pair_108a0a2842
import TinylambOpt.ResearchGoals.JitKernels.ConflictScatter

/-!
Reducing each vector batch separately, then reducing the concatenated reduced
updates once more, computes the same per-slot signed delta as one pass over the
concatenation: `delta (combine (combine a ++ combine b)) k = delta (a ++ b) k`.
Two compiled batches may therefore be coalesced across their boundary before
the final read-modify-write.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.JitKernels.ConflictScatter_StoreOncePerVectorPair
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ba95ea6547.V1 (delta_append)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_108a0a2842.V1 (filtered_map_single)
open TinylambOpt.ResearchGoals.JitKernels.ConflictScatter


private theorem eraseDups_nodup (l : List Nat) : l.eraseDups.Nodup := by
  match l with
  | [] => simp
  | a :: as =>
      rw [List.eraseDups_cons, List.nodup_cons]
      exact ⟨by simp, eraseDups_nodup (as.filter fun b => !b == a)⟩
termination_by l.length
decreasing_by
  simp only [List.length_cons]
  exact Nat.lt_of_lt_of_le (Nat.lt_succ_self _) (Nat.succ_le_succ (List.length_filter_le _ _))


private theorem delta_combine (us : Updates) (k : Nat) : delta (combine us) k = delta us k := by
  have hsum : List.map Prod.snd (List.filter (fun u : Nat × Int => u.1 == k) (combine us))
      = if k ∈ leaders us then [delta us k] else [] := by
    show List.map Prod.snd
          (List.filter (fun u : Nat × Int => u.1 == k)
            (List.map (fun x => (x, delta us x)) ((us.map Prod.fst).eraseDups)))
        = if k ∈ (us.map Prod.fst).eraseDups then [delta us k] else []
    exact filtered_map_single _ (eraseDups_nodup _) _ _
  unfold delta
  rw [hsum]
  by_cases hk : k ∈ leaders us
  · rw [if_pos hk, List.sum_cons, List.sum_nil, Int.add_zero]
    exact rfl
  · rw [if_neg hk, List.sum_nil]
    refine Eq.symm ?_
    have hf : us.filter (fun u => u.1 == k) = [] := by
      rw [List.filter_eq_nil_iff]
      intro u hu h
      have h1 : u.1 = k := by simpa using h
      exact hk (List.mem_eraseDups.mpr (h1 ▸ List.mem_map_of_mem (f := Prod.fst) hu))
    rw [hf, List.map_nil, List.sum_nil]

theorem sound : StoreOncePerVectorPair.Goal := by
  intro a b k
  rw [delta_combine, delta_append, delta_combine, delta_combine, ← delta_append]

end TinylambOpt.ResearchProofs.JitKernels.ConflictScatter_StoreOncePerVectorPair
