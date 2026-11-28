import TinylambOpt.ResearchProofs.SharedPairs.Pair_05d98defa5
import TinylambOpt.ResearchProofs.SharedPairs.Pair_4d7b5330db
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `MultiplicityRuns.ZeroRuns` — `∀ rs, live bag (rs.filter (fun r => 0<r.2)) |>.Perm
  (live bag rs)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_MultiplicityRuns_ZeroRuns
open TinylambOpt.ResearchProofs.SharedPairs.Pair_05d98defa5.V1 (count_eq_one_of_mem_nodup filter_const_true nodup_eraseDups nodup_filter_eraseDups)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4d7b5330db.V1 (mem_keys_of_mass_pos)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.MultiplicityRuns

#eval live bag ([] : List (Nat × Nat))
#eval live bag ([(1,0),(2,3),(1,2)] : List (Nat × Nat))
#eval live bag ([(1,0),(2,3),(1,2)].filter (fun r => 0 < r.2))
#eval live bag ([(5,0),(5,0),(7,1),(5,4),(9,0)] : List (Nat × Nat))
#eval live bag ([(5,0),(5,0),(7,1),(5,4),(9,0)].filter (fun r => 0 < r.2))

example : (live bag ([(1,0),(2,3),(1,2)].filter (fun r => 0 < r.2))).Perm
    (live bag [(1,0),(2,3),(1,2)]) := by decide
example : (live bag ([(5,0),(5,0),(7,1),(5,4),(9,0)].filter (fun r => 0 < r.2))).Perm
    (live bag [(5,0),(5,0),(7,1),(5,4),(9,0)]) := by decide






private theorem mem_live_iff_mass_pos (rs : List (Nat × Nat)) (k : Nat) :
    k ∈ live bag rs ↔ 0 < bag.mass rs k := by
  unfold live
  simp only [List.mem_filter, List.mem_eraseDups]
  constructor
  · intro h
    exact by simpa using h.2
  · intro h
    exact ⟨mem_keys_of_mass_pos rs k h, by simpa using h⟩

private theorem nodup_live (rs : List (Nat × Nat)) : (live bag rs).Nodup := by
  unfold live
  exact List.Pairwise.filter _ (nodup_eraseDups (bag.keys rs))

private theorem mass_cons (x n k : Nat) (rs : List (Nat × Nat)) :
    bag.mass ((x,n)::rs) k = (if x == k then n else 0) + bag.mass rs k := by
  by_cases h : x == k <;> simp [bag, h]

private theorem mass_filter_pos (rs : List (Nat × Nat)) (k : Nat) :
    bag.mass (rs.filter (fun r => 0 < r.2)) k = bag.mass rs k := by
  induction rs with
  | nil => simp [bag]
  | cons r rs ih =>
      obtain ⟨x, n⟩ := r
      by_cases hn : 0 < n
      · simp [hn, mass_cons, ih]
      · have hn0 : n = 0 := by omega
        subst n
        simp [mass_cons, ih]

theorem sound_ZeroRuns : ZeroRuns.Goal := by
  intro rs
  rw [List.perm_iff_count]
  intro k
  by_cases h : 0 < bag.mass rs k
  · have h' : 0 < bag.mass (rs.filter (fun r => 0 < r.2)) k := by
      simpa [mass_filter_pos] using h
    have hl : (live bag (rs.filter (fun r => 0 < r.2))).count k = 1 :=
      count_eq_one_of_mem_nodup (nodup_live (rs.filter (fun r => 0 < r.2)))
        ((mem_live_iff_mass_pos (rs.filter (fun r => 0 < r.2)) k).2 h')
    have hr : (live bag rs).count k = 1 :=
      count_eq_one_of_mem_nodup (nodup_live rs) ((mem_live_iff_mass_pos rs k).2 h)
    rw [hl, hr]
  · have h' : ¬ 0 < bag.mass (rs.filter (fun r => 0 < r.2)) k := by
      intro hk
      exact h (by simpa [mass_filter_pos] using hk)
    have hl : (live bag (rs.filter (fun r => 0 < r.2))).count k = 0 :=
      List.count_eq_zero_of_not_mem (by
        intro hk
        exact h' ((mem_live_iff_mass_pos (rs.filter (fun r => 0 < r.2)) k).1 hk))
    have hr : (live bag rs).count k = 0 :=
      List.count_eq_zero_of_not_mem (by
        intro hk
        exact h ((mem_live_iff_mass_pos rs k).1 hk))
    rw [hl, hr]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_MultiplicityRuns_ZeroRuns
