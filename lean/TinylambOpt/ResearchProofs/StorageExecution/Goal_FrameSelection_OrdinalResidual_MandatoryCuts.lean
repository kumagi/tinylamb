import TinylambOpt.ResearchProofs.SharedPairs.Pair_a782d9595b
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.Compression.Wire
import TinylambOpt.ResearchProofs.SharedPairs.Sig_7c8f6be3ac
import TinylambOpt.ResearchProofs.SharedPairs.Sig_d6d8382f2a

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `OrdinalResidual.MandatoryCuts` — A page budget must cover at least the required
  number of tags and restart entries.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_OrdinalResidual_MandatoryCuts
open TinylambOpt.ResearchProofs.SharedPairs.Sig_d6d8382f2a.V1 (charge_ge_mul pageLimit_le_of_cover)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_7c8f6be3ac.V1 (parts_flatten)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a782d9595b.V1 (uleb_len_eq_ubytes)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.OrdinalResidual



private theorem parts_length_sum (xs : List Nat) (ps : List (List Nat))
    (h : ps ∈ parts xs) : (ps.map List.length).sum = xs.length := by
  have hf := parts_flatten xs ps h
  have := congrArg List.length hf
  simpa [List.length_flatten] using this

private theorem raw_len_ge_two (xs : List Nat) : 2 ≤ (raw xs).length := by
  simp [raw, uleb_len_eq_ubytes]
  have : 1 ≤ ubytes xs.length := Nat.le_max_left _ _
  omega

private theorem frame_len_ge_two (f : Writer) (xs : List Nat) :
    2 ≤ (frame f xs).length := by
  simp [frame, uleb_len_eq_ubytes]
  have : 1 ≤ ubytes xs.length := Nat.le_max_left _ _
  omega

private theorem chosen_ge_two (f : Writer) (xs : List Nat) : 2 ≤ chosen f xs := by
  exact Nat.le_min.mpr ⟨frame_len_ge_two f xs, raw_len_ge_two xs⟩



/-- The mandatory-cut bound is a property of any frame writer, since each
    frame pays for its tag/length header and each raw cell is four bytes. -/
theorem sound_MandatoryCuts : OrdinalResidual.MandatoryCuts.Goal := by
  intro xs cap fee ps hcap hps hall
  have hsum : (ps.map List.length).sum = xs.length := parts_length_sum xs ps hps
  have hle : xs.length ≤ ps.length * cap := by
    rw [← hsum]
    clear hsum hps
    induction ps with
    | nil => simp
    | cons p ps ih =>
        simp only [List.map_cons, List.sum_cons, List.length_cons]
        have hp := hall p (by simp)
        have ih' := ih (fun q hq => hall q (by simp [hq]))
        have hmul : (ps.length + 1) * cap = ps.length * cap + cap := by
          simp [Nat.add_mul, Nat.one_mul]
        omega
  have hpl : pageLimit xs.length cap ≤ ps.length :=
    pageLimit_le_of_cover xs.length cap ps.length hcap hle
  have hch : (fee + 2) * ps.length ≤ charge write fee ps :=
    charge_ge_mul write fee ps (fun p _ => chosen_ge_two write p)
  exact Nat.le_trans (Nat.mul_le_mul_left _ hpl) hch

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_OrdinalResidual_MandatoryCuts
