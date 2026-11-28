import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_3eab59a5d5
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

namespace V1
theorem edges_append_cons (xs : List Nat) (y : Nat) (ys : List Nat) :
    ∀ x : Nat, edges ((x :: xs) ++ (y :: ys)) =
      edges (x :: xs) ++ (((x :: xs).getLast?.getD x, y) :: edges (y :: ys)) := by
  induction xs with
  | nil =>
      intro x
      simp [edges, List.getLast?_cons]
  | cons z zs ih =>
      intro x
      rw [show edges ((x :: z :: zs) ++ (y :: ys)) = (x, z) :: edges ((z :: zs) ++ (y :: ys)) by
        simp [edges]]
      rw [show edges (x :: z :: zs) = (x, z) :: edges (z :: zs) by simp [edges]]
      rw [ih z]
      simp [List.getLast?_cons]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_3eab59a5d5
