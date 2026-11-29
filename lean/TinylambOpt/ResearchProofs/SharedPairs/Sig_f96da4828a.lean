import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_f96da4828a
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
theorem uleb_len_pos (n : Nat) : 0 < (uleb n).length := by
  rw [uleb.eq_1]
  by_cases hn : n < 128
  · simp [hn]
  · simp [hn]

theorem frame_len_ge_two (f : Writer) (xs : List Nat) :
    2 ≤ (frame f xs).length := by
  simp [frame]
  have h := uleb_len_pos xs.length
  omega

theorem raw_len_ge_two (xs : List Nat) : 2 ≤ (raw xs).length := by
  simp [raw]
  have h := uleb_len_pos xs.length
  omega

theorem chosen_ge_two (f : Writer) (xs : List Nat) : 2 ≤ chosen f xs :=
  Nat.le_min.mpr ⟨frame_len_ge_two f xs, raw_len_ge_two xs⟩

theorem charge_ge (f : Writer) (fee : Nat) (ps : List (List Nat)) :
    (fee + 2) * ps.length ≤ charge f fee ps := by
  unfold charge
  induction ps with
  | nil => simp
  | cons p ps ih =>
      simp only [List.map_cons, List.sum_cons, List.length_cons, Nat.mul_succ]
      have hp := chosen_ge_two f p
      omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_f96da4828a
