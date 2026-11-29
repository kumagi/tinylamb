import TinylambOpt.ResearchProofs.SharedPairs.Pair_ec5d06dd3f
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchProofs.SharedPairs.Sig_dd79986e9d

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `FirstLastChange.RunInput` — Consume the lengths on a run-encoded column directly.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_FirstLastChange_RunInput
open TinylambOpt.ResearchProofs.SharedPairs.Sig_dd79986e9d.V1 (repeatPower_of_stitch)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ec5d06dd3f.V1 (edges_append getLast?_append_right getLast_cons_eq_getD stitch_agg)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.FirstLastChange

/-! ## Small-input truth checks -/

private def genRuns : Nat → List (List (Nat × Nat))
  | 0 => [[]]
  | n + 1 =>
      let p := genRuns n
      p ++ p.flatMap (fun rs => [(0, 0) :: rs, (1, 0) :: rs, (2, 1) :: rs, (2, 2) :: rs, (3, 5) :: rs])

private def probe (n : Nat) : Bool :=
  (genRuns n).all (fun rs =>
    (rs.map (fun (v, k) => repeatState agg (agg.reference [v]) k)).foldl agg.join (agg.reference []) ==
      agg.reference (rs.flatMap (fun (v, k) => List.replicate k v)))

#eval probe 3
#eval probe 4

/-! ## `agg` stitches arbitrary lists -/





/-! ## Generic binary-power derivation from a stitching fold -/


/-! ## Generic run-length input consumption -/

private theorem runInput_of_stitch_repeatPower {σ : Type} (f : Fold σ)
    (hs : stitch f) (hr : repeatPower f) : runInput f := by
  intro rs
  have hgen : ∀ (rs : List (Nat × Nat)) (acc : List Nat),
      (rs.map (fun (v, n) => repeatState f (f.reference [v]) n)).foldl f.join (f.reference acc) =
        f.reference (acc ++ rs.flatMap (fun (v, n) => List.replicate n v)) := by
    intro rs
    induction rs with
    | nil =>
        intro acc
        simp
    | cons p rs ih =>
        intro acc
        rcases p with ⟨v, n⟩
        simp only [List.map_cons, List.flatMap_cons, List.foldl_cons]
        have hrep : repeatState f (f.reference [v]) n = f.reference (List.replicate n v) := by
          have h := hr [v] n
          simpa using h
        rw [hrep]
        rw [hs]
        rw [ih]
        simp [List.append_assoc]
  simpa using hgen rs []

/-! ## Goal -/

theorem sound_RunInput : FirstLastChange.RunInput.Goal :=
  runInput_of_stitch_repeatPower agg stitch_agg (repeatPower_of_stitch agg stitch_agg)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_FirstLastChange_RunInput
