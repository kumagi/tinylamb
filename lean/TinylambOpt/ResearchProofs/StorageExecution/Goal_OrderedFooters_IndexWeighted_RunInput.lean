import TinylambOpt.ResearchProofs.SharedPairs.Pair_24d89a8786
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchProofs.SharedPairs.Sig_dd79986e9d

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `IndexWeighted.RunInput` — Consume the lengths on a run-encoded column directly.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_IndexWeighted_RunInput
open TinylambOpt.ResearchProofs.SharedPairs.Sig_dd79986e9d.V1 (repeatPower_of_stitch runInput_of_stitch)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_24d89a8786.V1 (wsum)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.IndexWeighted

/-! ## Generic consequences of the stitch law -/



/-! ## The stitch law for `IndexWeighted.agg` -/


/-- The same moment, but starting physical ordinals at `k`. -/
private def wsumFrom (k : Nat) (xs : List Nat) : Nat :=
  ((xs.zipIdx k).map (fun (v, i) => i * v)).sum

private theorem wsumFrom_append (k : Nat) (a b : List Nat) :
    wsumFrom k (a ++ b) = wsumFrom k a + wsumFrom (k + a.length) b := by
  simp [wsumFrom, List.zipIdx_append]

/-- Increasing the starting ordinal by `n` adds `n` times the total sum. -/
private theorem wsumFrom_add (k n : Nat) (b : List Nat) :
    wsumFrom (k + n) b = wsumFrom k b + n * b.sum := by
  induction b generalizing k with
  | nil => simp [wsumFrom]
  | cons x xs ih =>
      simp only [wsumFrom, List.zipIdx_cons, List.map_cons, List.sum_cons]
      have hih := ih (k + 1)
      have harg : k + 1 + n = k + n + 1 := by omega
      rw [harg] at hih
      unfold wsumFrom at hih
      rw [hih, Nat.add_mul, Nat.mul_add]
      ac_rfl

/-- Appending shifts every index of the right list by the left list's length. -/
private theorem wsum_append (a b : List Nat) :
    wsum (a ++ b) = wsum a + wsum b + a.length * b.sum := by
  unfold wsum
  change wsumFrom 0 (a ++ b) = wsumFrom 0 a + wsumFrom 0 b + a.length * b.sum
  rw [wsumFrom_append]
  rw [Nat.zero_add]
  have hadd := wsumFrom_add 0 a.length b
  rw [Nat.zero_add] at hadd
  rw [hadd]
  omega

private theorem stitch_agg : stitch agg := by
  intro a b
  simp only [agg, List.length_append, List.sum_append]
  refine Prod.ext rfl (Prod.ext rfl ?_)
  exact (wsum_append a b).symm

/-! ## The goal -/

theorem sound_RunInput : IndexWeighted.RunInput.Goal := by
  exact runInput_of_stitch agg stitch_agg

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_IndexWeighted_RunInput
