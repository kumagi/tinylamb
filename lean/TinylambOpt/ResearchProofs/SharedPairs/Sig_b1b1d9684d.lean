import TinylambOpt.ResearchProofs.SharedPairs.Pair_0f988e732f
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_b1b1d9684d
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0f988e732f.V1 (nodup_eraseDups)
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees

namespace V1
theorem count_flatMap_pairs (es : List (Nat × Nat)) (k : Nat) :
    List.count k (es.flatMap (fun (a, b) => [a, b])) =
      List.count k (es.map Prod.fst) + List.count k (es.map Prod.snd) := by
  induction es with
  | nil => simp
  | cons e es ih =>
      obtain ⟨a, b⟩ := e
      change List.count k ([a, b] ++ es.flatMap (fun (a, b) => [a, b])) =
        List.count k (a :: es.map Prod.fst) + List.count k (b :: es.map Prod.snd)
      rw [List.count_append, List.count_cons, List.count_cons, ih]
      by_cases hak : a == k <;> by_cases hbk : b == k <;>
        simp [hak, hbk, List.count_cons] <;> omega

theorem count_expand_eq_mass (es : List (Nat × Nat)) (k : Nat) :
    (bag.expand es).count k = bag.mass es k := by
  change List.count k (es.flatMap (fun (a, b) => [a, b])) = bag.mass es k
  simpa [bag] using count_flatMap_pairs es k

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_b1b1d9684d
