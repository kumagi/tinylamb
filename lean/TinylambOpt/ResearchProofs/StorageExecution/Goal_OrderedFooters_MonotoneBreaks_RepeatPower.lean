import TinylambOpt.ResearchProofs.SharedPairs.Pair_07c5bf8e09
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `MonotoneBreaks.RepeatPower` — Evaluate grammar repetition by binary powers of the
  summary.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_MonotoneBreaks_RepeatPower
open TinylambOpt.ResearchProofs.SharedPairs.Pair_07c5bf8e09.V1 (gen repeatPower_of_stitch)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks

/-! ## Small-input truth checks -/


private def probe (n k : Nat) : Bool :=
  (gen n).all (fun xs =>
    repeatState agg (agg.reference xs) k == agg.reference (List.replicate k xs).flatten)

#eval probe 3 5
#eval probe 4 7

/-! ## `agg` stitches arbitrary lists -/

private def cdesc (xs : List Nat) : Nat := (edges xs).countP (fun (x, y) => y < x)

private theorem cdesc_cons (x : Nat) : ∀ xs : List Nat,
    cdesc (x :: xs) = cdesc xs + (match xs with | [] => 0 | y :: _ => (decide (y < x)).toNat)
  | [] => by simp [cdesc, edges]
  | y :: ys => by
      simp [cdesc, edges, List.countP_cons, List.zip_cons_cons]
      by_cases h : y < x <;> simp [h]

private theorem cdesc_append_cons (x : Nat) : ∀ (xs : List Nat) (y : Nat) (ys : List Nat),
    cdesc ((x :: xs) ++ (y :: ys)) = cdesc (x :: xs) + cdesc (y :: ys) +
      (decide (y < (x :: xs).getLast?.getD x)).toNat
  | [], y, ys => by
      change cdesc (x :: y :: ys) = cdesc [x] + cdesc (y :: ys) + (decide (y < x)).toNat
      rw [cdesc_cons x (y :: ys)]
      simp [cdesc, edges]
  | z :: zs, y, ys => by
      have hlast : (z :: zs).getLast?.getD z = (x :: z :: zs).getLast?.getD x := by
        simp [List.getLast?_cons]
      rw [show (x :: z :: zs) ++ (y :: ys) = x :: ((z :: zs) ++ (y :: ys)) by rfl]
      rw [cdesc_cons x ((z :: zs) ++ (y :: ys))]
      rw [cdesc_cons x (z :: zs)]
      rw [cdesc_append_cons z zs y ys, hlast]
      simp
      omega

private theorem stitch_agg : stitch agg := by
  intro a b
  cases a with
  | nil => simp [agg, optionalJoin]
  | cons x xs =>
      cases b with
      | nil => simp [agg, optionalJoin]
      | cons y ys =>
          have hdesc := cdesc_append_cons x xs y ys
          have hlast : (x :: (xs ++ y :: ys)).getLast?.getD x = (y :: ys).getLast?.getD y := by
            simp [List.getLast?_cons, List.getLast?_append]
          simp [agg, optionalJoin]
          constructor
          · simpa using hlast.symm
          · simpa [cdesc] using hdesc.symm

/-! ## Generic binary-power derivation from a stitching fold -/


/-! ## Goal -/

theorem sound_RepeatPower : MonotoneBreaks.RepeatPower.Goal :=
  repeatPower_of_stitch agg stitch_agg

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_MonotoneBreaks_RepeatPower
