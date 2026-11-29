import TinylambOpt.ResearchProofs.SharedPairs.Pair_706bf5634f
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8d6dc1190b
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_9c39aaffb3

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Following.LeftMultiplicity` — Charge one left placeholder when zero right keys
  match, including a NULL left key.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Following_LeftMultiplicity
open TinylambOpt.ResearchProofs.SharedPairs.Sig_9c39aaffb3.V1 (optional_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_706bf5634f.V1 (lower_cut lower_eq_filter_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono lower_sub_eq_filter width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8d6dc1190b.V1 (Cut array_mono cut_unique filter_count_cut filter_lt_prefix_filter_lt searchBound_cut)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following
open TinylambOpt.ResearchGoals.Compression.Wire

/-! ## Lower bound on a sorted key column -/










/-! ## The cut at the filter length -/






/-! ## Fan of a forward interval -/


private theorem fan_following {u t v : Nat} {ys : List Nat} (hv : valid u ys) :
    fan search u t v ys = (ys.filter (fun y => decide (v < y && y ≤ v + t))).length := by
  have hs := hv.1
  unfold fan search
  by_cases h : v + 1 < min u (v + t + 1)
  · simp [optional_eq, h]
    rw [lower_sub_eq_filter hs (v + 1) (min u (v + t + 1))]
    apply congrArg List.length
    apply List.filter_congr
    intro y hy
    have hyu : y < u := hv.2 y hy
    have hmin : y < min u (v + t + 1) ↔ y < v + t + 1 := by
      constructor
      · intro hy'
        exact Nat.lt_of_lt_of_le hy' (Nat.min_le_right _ _)
      · intro hy'
        exact Nat.lt_min.mpr ⟨hyu, hy'⟩
    apply Bool.eq_iff_iff.mpr
    constructor
    · intro hh
      have hh' : v + 1 ≤ y ∧ y < min u (v + t + 1) := by simpa using hh
      have hyw : y < v + t + 1 :=
        Nat.lt_of_lt_of_le hh'.2 (Nat.min_le_right _ _)
      simpa [Bool.and_eq_true] using (show v < y ∧ y ≤ v + t by omega)
    · intro hh
      have hh' : v < y ∧ y ≤ v + t := by simpa [Bool.and_eq_true] using hh
      have hyw : y < v + t + 1 := by omega
      simpa using (show v + 1 ≤ y ∧ y < min u (v + t + 1) from
        ⟨by omega, Nat.lt_min.mpr ⟨hyu, hyw⟩⟩)
  · simp [optional_eq, h]
    have hnil : ys.filter (fun y => decide (v < y) && decide (y ≤ v + t)) = [] := by
      apply List.filter_eq_nil_iff.mpr
      intro y hy
      have hyu : y < u := hv.2 y hy
      simp only [Bool.and_eq_true]
      intro hvy
      have hvylt : v < y := by simpa using hvy.1
      have hyvle : y ≤ v + t := by simpa using hvy.2
      have hcontra : v + 1 < min u (v + t + 1) := by
        apply Nat.lt_min.mpr
        constructor <;> omega
      exact h hcontra
    rw [hnil]
    rfl

/-! ## Left outer multiplicity -/

theorem sound_LeftMultiplicity : Following.LeftMultiplicity.Goal := by
  intro u t xs ys hv
  let zs := ys.filterMap id
  have hfan : ∀ v : Nat,
      fan search u t v zs = (zs.filter (fun y => decide (v < y && y ≤ v + t))).length := by
    intro v
    exact fan_following hv
  unfold zipOuter
  rw [List.length_flatMap]
  congr 1
  apply List.map_congr_left
  intro x hx
  cases x with
  | none =>
      simp [Option.any]
  | some v =>
      have hfilter : zs.filter (fun y => decide (v < y && y ≤ v + t)) =
          zs.filter (search.test t v) := by
        apply List.filter_congr
        intro y hy
        by_cases h1 : v < y <;> by_cases h2 : y ≤ v + t <;> simp [search, h1, h2]
      have hcount : (zs.filter (search.test t v)).length = fan search u t v zs := by
        rw [← hfilter, ← hfan v]
      let L := zs.filter (search.test t v)
      have houter :
          (let hits := zs.filter (search.test t v);
             if hits.isEmpty then [(some v, none)] else hits.map (fun y => (some v, some y))).length =
            (if L.isEmpty then 1 else L.length) := by
        dsimp [L]
        by_cases he : (zs.filter (search.test t v)).isEmpty <;> simp [he]
      simp only [Option.any, Option.map_some, Option.getD_some]
      rw [houter, ← hcount]
      change (if L.isEmpty then 1 else L.length) = max 1 L.length
      by_cases he : L.isEmpty
      · have hz : L.length = 0 := by simpa using he
        simp [he, hz]
      · have hp : 0 < L.length := by
          apply Nat.pos_of_ne_zero
          intro hz
          apply he
          simpa using hz
        rw [if_neg he, Nat.max_eq_right (by omega)]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Following_LeftMultiplicity
