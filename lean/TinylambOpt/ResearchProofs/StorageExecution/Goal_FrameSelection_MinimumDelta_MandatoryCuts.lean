import TinylambOpt.ResearchProofs.SharedPairs.Pair_ba67ba669a
import TinylambOpt.ResearchProofs.SharedPairs.Pair_07334003dc
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_126b55d33f

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `MinimumDelta.MandatoryCuts` — A page budget must cover at least the required number
  of tags and restart entries.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_MinimumDelta_MandatoryCuts
open TinylambOpt.ResearchProofs.SharedPairs.Sig_126b55d33f.V1 (chosen_ge_two frame_len_ge_two pageLimit_le_of_cover parts_flatten parts_length_sum raw_len_ge_two)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ba67ba669a.V1 (uleb_pos)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_07334003dc.V1 (charge_ge_mul)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.MinimumDelta

/-! `mandatoryCuts` is codec-independent: every frame/raw pair costs at least
two header bytes, and every partition of `xs` into pages of at most `cap`
rows has at least `ceil(xs.length / cap)` pages. -/









private theorem mandatoryCuts_holds (f : Writer) : mandatoryCuts f := by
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
  have hch : (fee + 2) * ps.length ≤ charge f fee ps :=
    charge_ge_mul f fee ps (fun p _ => chosen_ge_two f p)
  exact Nat.le_trans (Nat.mul_le_mul_left _ hpl) hch

theorem sound_MandatoryCuts : MinimumDelta.MandatoryCuts.Goal := by
  exact mandatoryCuts_holds write

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_MinimumDelta_MandatoryCuts
