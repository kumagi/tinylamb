import TinylambOpt.ResearchProofs.SharedPairs.Pair_64b971049f
import TinylambOpt.ResearchProofs.SharedPairs.Pair_6cef47c894
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchProofs.SharedPairs.Sig_dd79986e9d

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `PairSubsequence.RunInput` — Consume the lengths on a run-encoded column directly.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_PairSubsequence_RunInput
open TinylambOpt.ResearchProofs.SharedPairs.Sig_dd79986e9d.V1 (repeatPower_of_stitch)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_64b971049f.V1 (cross cross_append cross_cons cross_nil stitch_agg zipIdx_shift)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6cef47c894.V1 (replicate_singleton_flatten)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.PairSubsequence

/-! ## Small-input truth checks -/

private def lhs (rs : List (Nat × Nat)) :=
  (rs.map (fun (v, n) => repeatState agg (agg.reference [v]) n)).foldl agg.join (agg.reference [])
private def rhs (rs : List (Nat × Nat)) :=
  agg.reference (rs.flatMap (fun (v, n) => List.replicate n v))

#eval lhs [(1, 2), (2, 3), (1, 1), (0, 4), (2, 2)] ==
  rhs [(1, 2), (2, 3), (1, 1), (0, 4), (2, 2)]
#eval lhs [(2, 1), (1, 3), (2, 2)] == rhs [(2, 1), (1, 3), (2, 2)]
#eval lhs [(1, 0), (2, 0)] == rhs [(1, 0), (2, 0)]

/-! ## The pair-count fold stitches -/







/-! ## Generic binary-power derivation from a stitching fold -/


/-! ## General run-input derivation -/


private theorem foldl_run_states {σ : Type} (f : Fold σ) (h : stitch f)
    (l : List Nat) (rs : List (Nat × Nat)) :
    (rs.map (fun (v, n) => f.reference (List.replicate n v))).foldl f.join (f.reference l) =
      f.reference (l ++ rs.flatMap (fun (v, n) => List.replicate n v)) := by
  induction rs generalizing l with
  | nil => simp
  | cons p rs ih =>
      rcases p with ⟨v, n⟩
      simp only [List.map_cons, List.foldl_cons, List.flatMap_cons]
      rw [h l (List.replicate n v)]
      rw [ih (l ++ List.replicate n v)]
      simp [List.append_assoc]

private theorem runInput_of_stitch_repeatPower {σ : Type} (f : Fold σ)
    (hj : stitch f) (hp : repeatPower f) : runInput f := by
  intro rs
  have hmap : rs.map (fun (v, n) => repeatState f (f.reference [v]) n) =
      rs.map (fun (v, n) => f.reference (List.replicate n v)) := by
    induction rs with
    | nil => simp
    | cons p rs ih =>
        rcases p with ⟨v, n⟩
        simp only [List.map_cons]
        rw [hp [v] n, replicate_singleton_flatten]
        rw [ih]
  rw [hmap]
  simpa using foldl_run_states f hj [] rs

theorem sound_RunInput : PairSubsequence.RunInput.Goal := by
  exact runInput_of_stitch_repeatPower agg stitch_agg (repeatPower_of_stitch agg stitch_agg)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_PairSubsequence_RunInput
