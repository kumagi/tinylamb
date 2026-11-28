import TinylambOpt.ResearchGoals.Atlas.PlanSearch

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_9bb0462d77
open TinylambOpt.ResearchGoals.Atlas.PlanSearch
open TinylambOpt.ResearchGoals.Atlas.PlanSearch.ParallelCuts

namespace V1
theorem peak_cons (b : List Nat) (bs : List (List Nat)) :
    peak (b :: bs) = max b.sum (peak bs) := by
  unfold peak
  simp only [List.map_cons]
  cases h : (bs.map List.sum).max? with
  | none => simp [h, List.max?_cons]
  | some v => simp [h, List.max?_cons]

theorem sum_modify_le (xs : List Nat) (i d : Nat) :
    (xs.modify i (· + d)).sum ≤ xs.sum + d := by
  induction xs generalizing i d with
  | nil => simp
  | cons a as ih =>
      rw [List.modify_cons]
      by_cases hi : i = 0
      · simp [hi]
        omega
      · simp [hi]
        have ht := ih (i - 1) d
        omega

theorem drop_modify {α : Type} (f : α → α) (i c : Nat) (l : List α) :
    (l.modify i f).drop c =
      if i < c then l.drop c else (l.drop c).modify (i - c) f := by
  induction l generalizing i c with
  | nil => simp
  | cons a as ih =>
      cases c with
      | zero => simp
      | succ c' =>
          rw [List.modify_cons]
          by_cases hi : i = 0
          · simp [hi]
          · simp [hi]
            by_cases h : i < c' + 1
            · have h' : i - 1 < c' := by omega
              rw [ih]
              simp [h, h']
            · have h' : ¬ i - 1 < c' := by omega
              rw [ih]
              simp [h, h']
              congr 1
              omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_9bb0462d77
