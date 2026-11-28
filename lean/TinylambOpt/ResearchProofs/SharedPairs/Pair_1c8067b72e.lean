import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_1c8067b72e
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

namespace V1
abbrev Rw := Nat × Nat

abbrev Ann := Rw × Nat

def leRow (x y : Rw) : Bool := x.1 < y.1 || (x.1 == y.1 && x.2 ≤ y.2)

theorem leRow_antisymm {a b : Rw} : leRow a b = true → leRow b a = true → a = b := by
  intro hab hba
  simp [leRow] at hab hba
  ext <;> omega

theorem cons_append_perm {α : Type} (y : α) (xs ys : List α) :
    (y :: (xs ++ ys)).Perm (xs ++ y :: ys) := by
  induction xs with
  | nil => rfl
  | cons a xs ih =>
      exact (List.Perm.swap a y (xs ++ ys)).trans (List.Perm.cons a ih)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_1c8067b72e
