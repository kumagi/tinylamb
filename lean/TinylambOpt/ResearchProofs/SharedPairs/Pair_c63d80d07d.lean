import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_c63d80d07d
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem zipIdx_succ {α : Type} (l : List α) (n : Nat) :
    l.zipIdx (n + 1) = (l.zipIdx n).map (fun x => (x.1, x.2 + 1)) := by
  induction l generalizing n with
  | nil => simp
  | cons a l ih => simp [List.zipIdx, ih, Nat.add_assoc]

theorem pairs_cons (a : Int) (xs : Series) :
    pairs (a :: xs) = xs.map (fun b => (a, b)) ++ pairs xs := by
  unfold pairs
  simp [List.zipIdx]
  rw [zipIdx_succ]
  rw [List.flatMap_map]

theorem max0_cons (c : Int) (l : List Int) : max0 (c :: l) = max c (max0 l) := by
  unfold max0
  rw [List.max?_cons]
  cases h : l.max? with
  | none =>
      simp
      omega
  | some m =>
      simp
      omega

theorem max0_append (l₁ l₂ : List Int) :
    max0 (l₁ ++ l₂) = max (max0 l₁) (max0 l₂) := by
  induction l₁ with
  | nil => simp [max0]
  | cons a l₁ ih =>
      rw [List.cons_append, max0_cons, ih, max0_cons]
      omega

theorem measure_cons (a : Int) (xs : Series) :
    Drawdown.measure (a :: xs) =
      max (Drawdown.measure xs) (max0 (xs.map (fun b => a - b))) := by
  unfold Drawdown.measure
  rw [pairs_cons]
  rw [List.map_append]
  rw [max0_append]
  rw [List.map_map]
  change max (max0 (xs.map (fun b => a - b))) (max0 ((pairs xs).map (fun p => p.1 - p.2))) =
    max (max0 ((pairs xs).map (fun p => p.1 - p.2))) (max0 (xs.map (fun b => a - b)))
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_c63d80d07d
