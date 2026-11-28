import TinylambOpt.ResearchProofs.SharedPairs.Pair_0cbcc3b22e
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `TripleRise.Concatenate` — `∀ x y, measure (x++y) = measure x + measure y + ((pairs
  x).filter rising |>.map (fun t => y.countP (t.2 < ·))).sum + ((pairs y).filter
  rising |>.map (fun t => x.countP (· < t.1))).sum`
- `TripleRise.DisjointRanges` — `∀ x y, (∀ a ∈ x, ∀ b ∈ y, a < b) → measure (x++y) =
  measure x + measure y + RisePairs.measure x*size y + size x*RisePairs.measure y`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_TripleRise_DisjointRanges
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0cbcc3b22e.V1 (belowPairs belowPairs_append belowPairs_cons cntLt cntLt_append countP_filter_rising_eq_below crossAbove crossAbove_cons crossBelow crossBelow_as_filtered_map crossBelow_cons flatMap_map leftSum leftSum_cons map_pair_count measure_cons pairs_cons rightSum rightSum_cons strict3_cons_pred sum_countP_cons sum_map_zero triples_cons zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.TripleRise

























private theorem concatenate : TripleRise.Concatenate.Goal := by
  intro x y
  change TripleRise.measure (x ++ y) =
    TripleRise.measure x + TripleRise.measure y + leftSum x y + rightSum x y
  induction x with
  | nil =>
      simp [TripleRise.measure, triples, pairs, leftSum, rightSum, sum_map_zero]
  | cons a xs ih =>
      rw [List.cons_append, measure_cons, ih, belowPairs_append,
        measure_cons, leftSum_cons, rightSum_cons]
      omega

private theorem pairs_fst_mem (xs : Series) {p : Int × Int} (h : p ∈ pairs xs) : p.1 ∈ xs := by
  induction xs with
  | nil => simp [pairs] at h
  | cons a ys ih =>
      rw [pairs_cons] at h
      rcases List.mem_append.mp h with h | h
      · rcases List.mem_map.mp h with ⟨b, hb, hp⟩
        rw [← hp]
        simp
      · exact List.mem_cons_of_mem a (ih h)

private theorem pairs_snd_mem (xs : Series) {p : Int × Int} (h : p ∈ pairs xs) : p.2 ∈ xs := by
  induction xs with
  | nil => simp [pairs] at h
  | cons a ys ih =>
      rw [pairs_cons] at h
      rcases List.mem_append.mp h with h | h
      · rcases List.mem_map.mp h with ⟨b, hb, hp⟩
        rw [← hp]
        exact List.mem_cons_of_mem a hb
      · exact List.mem_cons_of_mem a (ih h)

private theorem sum_map_eq_length_mul {α : Type} (l : List α) (f : α → Nat) (n : Nat)
    (h : ∀ a ∈ l, f a = n) : (l.map f).sum = l.length * n := by
  induction l with
  | nil => simp
  | cons a as ih =>
      simp only [List.map_cons, List.sum_cons, List.length_cons]
      rw [h a (by simp)]
      rw [ih (by intro b hb; exact h b (by simp [hb]))]
      simpa [Nat.succ_eq_add_one, Nat.add_comm] using (Nat.succ_mul as.length n).symm

theorem sound_TripleRise_DisjointRanges : TripleRise.DisjointRanges.Goal := by
  intro x y hxy
  rw [concatenate]
  have hleft :
      (((pairs x).filter rising).map (fun t => y.countP (t.2 < ·))).sum =
        ((pairs x).filter rising).length * y.length := by
    apply sum_map_eq_length_mul
    intro t ht
    have htmem : t ∈ pairs x := (List.mem_filter.mp ht).1
    rw [List.countP_eq_length_filter]
    exact congrArg List.length (List.filter_eq_self.mpr (by
      intro c hc
      exact decide_eq_true (hxy t.2 (pairs_snd_mem x htmem) c hc)))
  have hright :
      (((pairs y).filter rising).map (fun t => x.countP (· < t.1))).sum =
        ((pairs y).filter rising).length * x.length := by
    apply sum_map_eq_length_mul
    intro t ht
    have htmem : t ∈ pairs y := (List.mem_filter.mp ht).1
    rw [List.countP_eq_length_filter]
    exact congrArg List.length (List.filter_eq_self.mpr (by
      intro a ha
      exact decide_eq_true (hxy a ha t.1 (pairs_fst_mem y htmem))))
  rw [hleft, hright]
  simp only [← List.countP_eq_length_filter]
  unfold RisePairs.measure size
  push_cast
  ac_rfl

end TinylambOpt.ResearchProofs.Atlas.Goal_TripleRise_DisjointRanges
