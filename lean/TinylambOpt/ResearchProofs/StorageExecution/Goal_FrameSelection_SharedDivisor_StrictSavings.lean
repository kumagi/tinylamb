import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_62bd42e107

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `SharedDivisor.StrictSavings` — Sum net page gains after counting the fixed-width
  alternative and each restart entry.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SharedDivisor_StrictSavings
open TinylambOpt.ResearchProofs.SharedPairs.Sig_62bd42e107.V1 (charge_add_saved)

open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.SharedDivisor

private theorem page_saving (f : Writer) (p : List Nat) :
    chosen f p + saved f p = (raw p).length := by
  unfold chosen saved
  by_cases h : (frame f p).length ≤ (raw p).length
  · rw [Nat.min_eq_left h]
    omega
  · have h' : (raw p).length ≤ (frame f p).length := Nat.le_of_lt (Nat.lt_of_not_ge h)
    rw [Nat.min_eq_right h']
    omega


theorem sound_StrictSavings : StrictSavings.Goal := by
  intro ps fee
  rw [charge_add_saved]
  have hpoint : ∀ p : List Nat,
      fee + chosen SharedDivisor.write p + saved SharedDivisor.write p = (raw p).length + fee := by
    intro p
    have hp := page_saving SharedDivisor.write p
    omega
  induction ps with
  | nil => simp
  | cons p ps ih =>
      simp only [List.map_cons, List.sum_cons, List.length_cons]
      rw [hpoint p, ih]
      simp [Nat.mul_succ, Nat.add_assoc, Nat.add_left_comm, Nat.add_comm]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_SharedDivisor_StrictSavings
