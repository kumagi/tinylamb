import TinylambOpt.ResearchProofs.SharedPairs.Pair_7db31694ae
import TinylambOpt.ResearchProofs.SharedPairs.Pair_9011cf8a19
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `MonotoneBreaks.RunInput` — Consume the lengths on a run-encoded column directly.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_MonotoneBreaks_RunInput
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7db31694ae.V1 (genRuns)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9011cf8a19.V1 (repeatPower_of_stitch runInput_of_stitch)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks

/-! ## Small-input truth checks -/


private def probe (n : Nat) : Bool :=
  (genRuns n).all (fun rs =>
    (rs.map (fun (v, k) => repeatState agg (agg.reference [v]) k)).foldl agg.join
        (agg.reference []) ==
      agg.reference (rs.flatMap (fun (v, k) => List.replicate k v)))

#eval probe 2
#eval probe 3

/-! ## `agg` stitches arbitrary lists -/

private theorem getLast?_getD_cons_cons (x z : Nat) (zs : List Nat) :
    (x :: z :: zs).getLast?.getD x = (z :: zs).getLast?.getD z := by
  cases zs with
  | nil => simp
  | cons w ws => simp [List.getLast?]

private theorem getLast?_getD_append_right (a b : List Nat) (hb : b ≠ [])
    (d₁ d₂ : Nat) : (a ++ b).getLast?.getD d₁ = b.getLast?.getD d₂ := by
  rw [List.getLast?_append]
  cases b with
  | nil => contradiction
  | cons y ys => simp [List.getLast?]

private theorem edges_append_cons (x : Nat) (xs : List Nat) (y : Nat) (ys : List Nat) :
    edges ((x :: xs) ++ (y :: ys)) =
      edges (x :: xs) ++ (((x :: xs).getLast?.getD x, y) :: edges (y :: ys)) := by
  induction xs generalizing x with
  | nil => simp [edges]
  | cons z zs ih =>
      simp only [List.cons_append] at ih ⊢
      rw [show edges (x :: z :: (zs ++ y :: ys)) =
          (x, z) :: edges (z :: (zs ++ y :: ys)) by simp [edges]]
      rw [show edges (x :: z :: zs) = (x, z) :: edges (z :: zs) by simp [edges]]
      rw [ih z]
      rw [getLast?_getD_cons_cons]
      rfl

private theorem stitch_agg : stitch agg := by
  intro a b
  cases a with
  | nil => simp [agg, optionalJoin]
  | cons x xs =>
      cases b with
      | nil => simp [agg, optionalJoin]
      | cons y ys =>
          simp only [agg, List.head?_cons, Option.map_some, optionalJoin]
          have hhead : (x :: xs ++ y :: ys).head? = some x := by simp
          have hlast : ((x :: xs) ++ (y :: ys)).getLast?.getD x =
              (y :: ys).getLast?.getD y :=
            getLast?_getD_append_right (x :: xs) (y :: ys) (by simp) x y
          have hedges := edges_append_cons x xs y ys
          rw [hhead]
          simp only [Option.map_some]
          rw [hlast, hedges]
          by_cases hlt : y < (x :: xs).getLast?.getD x <;> simp [hlt] <;> omega

/-! ## Generic consequences of the stitch law -/



/-! ## The goal -/

theorem sound_RunInput : MonotoneBreaks.RunInput.Goal := by
  exact runInput_of_stitch agg stitch_agg

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_MonotoneBreaks_RunInput
