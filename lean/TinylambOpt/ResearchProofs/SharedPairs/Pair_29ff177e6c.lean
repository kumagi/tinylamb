import TinylambOpt.ResearchGoals.Atlas.PlanSearch

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_29ff177e6c
open TinylambOpt.ResearchGoals.Atlas.PlanSearch
open TinylambOpt.ResearchGoals.Atlas.PlanSearch.PredicateOrder

namespace V1
def survivors (ts : List (Nat × (Nat → Bool))) (rows : List Nat) : List Nat :=
  rows.filter (fun r => ts.all (fun t => t.2 r))

theorem filter_true_rows (rows : List Nat) : rows.filter (fun _ => true) = rows := by
  induction rows with
  | nil => simp
  | cons x xs ih => simp [ih]

theorem survivors_cons (c p ts rows) :
    survivors ((c, p) :: ts) rows = survivors ts (rows.filter p) := by
  unfold survivors
  simp only [List.all_cons]
  ext r
  simp [Bool.and_comm]

theorem actual_append (ts us : List (Nat × (Nat → Bool))) (rows : List Nat) :
    actual (ts ++ us) rows = actual ts rows + actual us (survivors ts rows) := by
  induction ts generalizing rows with
  | nil =>
      simp [actual, survivors, filter_true_rows]
  | cons t ts ih =>
      rcases t with ⟨c, p⟩
      simp only [List.cons_append, actual]
      rw [ih]
      rw [survivors_cons]
      omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_29ff177e6c
