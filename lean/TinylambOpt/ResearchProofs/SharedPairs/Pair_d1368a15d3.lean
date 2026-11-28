import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_d1368a15d3
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.ExceptionOverlay

namespace V1
theorem count_map_eq_countP_map (l : List Nat) (f : Nat → Nat) (k : Nat) :
    (l.map f).count k = l.countP (fun i => f i == k) := by
  rw [List.count_eq_countP]
  induction l with
  | nil => simp
  | cons a as ih => simp [ih, List.countP_cons]

theorem countP_split {α : Type} (l : List α) (p q : α → Bool) :
    l.countP p = (l.filter q).countP p + (l.filter (fun x => !q x)).countP p := by
  induction l with
  | nil => simp
  | cons a as ih =>
      by_cases hq : q a = true
      · simp [List.countP_cons, hq, ih]
        omega
      · have hqfalse : q a = false := Bool.eq_false_of_ne_true hq
        simp [List.countP_cons, hqfalse, ih]
        omega

theorem lookup_isSome_iff_mem_fst (es : List (Nat × Nat)) (i : Nat) :
    (es.lookup i).isSome = true ↔ i ∈ es.map Prod.fst := by
  induction es with
  | nil => simp
  | cons q qs ih =>
      rcases q with ⟨j, v⟩
      rw [List.lookup_cons]
      by_cases hij : i == j
      · have hijEq : i = j := beq_iff_eq.mp hij
        simp [hijEq]
      · have hneq : i ≠ j := by intro h; exact hij (beq_iff_eq.mpr h)
        simp [hij, hneq, ih]

theorem nodup_filter_bool {α : Type} (l : List α) (p : α → Bool) (hn : l.Nodup) :
    (l.filter p).Nodup := by
  induction l with
  | nil => simp
  | cons a as ih =>
      rw [List.nodup_cons] at hn
      rcases hn with ⟨hanot, htnd⟩
      by_cases ha : p a = true
      · rw [List.filter_cons_of_pos ha]
        exact List.nodup_cons.mpr ⟨by
          intro h
          exact hanot (List.mem_filter.mp h).1, ih htnd⟩
      · rw [List.filter_cons_of_neg ha]
        exact ih htnd

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_d1368a15d3
