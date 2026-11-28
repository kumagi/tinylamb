import TinylambOpt.ResearchProofs.SharedPairs.Pair_b4b5343eaa
import TinylambOpt.ResearchProofs.SharedPairs.Pair_5d73ebdfeb
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

/-!
A compressed string scan uses grammar or chunk summaries to evaluate string predicates
without always reconstructing the full value.

Proved

- `AsciiOnly.Checkpoint` — A saved state at a prefix resumes scanning across further
  phrase boundaries.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_AsciiOnly_Checkpoint
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b4b5343eaa.V1 (Sample)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5d73ebdfeb.V1 (gc_compile_apply gc_flatten_replicate_add gc_foldl_closed gc_power_apply gc_power_apply_of gc_prefixSeek_of_closed)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b36109911c.V1 (GcClosed gc_applyT_chain gc_ascii_closed gc_checkpoint_of_prefixSeek gc_compile_length gc_length_expand gc_power_length gc_sum_replicate_nat gc_take_flatten_replicate_part)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans.AsciiOnly

/-! ## Truth check on small inputs (all with q < reader.states = 2). -/


private def samples : List Sample :=
  [ { rope := .lit [], q := 0, a := 0, b := 0 }
  , { rope := .lit [65], q := 0, a := 0, b := 1 }
  , { rope := .lit [65, 200, 66], q := 0, a := 1, b := 2 }
  , { rope := .lit [65, 200, 66], q := 1, a := 2, b := 5 }
  , { rope := .cat (.lit [65]) (.lit [200, 66]), q := 0, a := 1, b := 2 }
  , { rope := .cat (.lit [65]) (.lit [200, 66]), q := 0, a := 0, b := 4 }
  , { rope := .rep 3 (.lit [65, 66]), q := 0, a := 2, b := 3 }
  , { rope := .rep 3 (.lit [65, 66]), q := 1, a := 4, b := 1 }
  , { rope := .rep 2 (.lit [200, 65]), q := 0, a := 1, b := 2 }
  , { rope := .rep 0 (.lit []), q := 0, a := 0, b := 3 }
  , { rope := .rep 4 (.lit []), q := 1, a := 2, b := 2 }
  , { rope := .cat (.rep 2 (.lit [65])) (.lit [200]), q := 0, a := 1, b := 2 }
  ]

private def sampleOK (s : Sample) : Bool :=
  decide (partialScan reader s.rope (s.a + s.b) s.q =
    (((expand s.rope).drop s.a).take s.b).foldl reader.step
      (partialScan reader s.rope s.a s.q))

private def check : Bool := samples.all sampleOK

#eval check

example : check := by native_decide

/-! ## Shared transition-table and rope facts. -/
















/-! ## The goal. -/

theorem sound_Checkpoint : AsciiOnly.Checkpoint.Goal := by
  exact gc_checkpoint_of_prefixSeek AsciiOnly.reader
    (gc_prefixSeek_of_closed AsciiOnly.reader gc_ascii_closed)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GrammarScans_AsciiOnly_Checkpoint
